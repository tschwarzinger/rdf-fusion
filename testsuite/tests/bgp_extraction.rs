//! Tests the API for BGP extractions with a small dummy extension.
//!
//! The extension evaluates `CONTAINS` filters with a (fake) full-text index: the pattern and the
//! filter are replaced with an [`IndexScanNode`].

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::{DFSchemaRef, extensions_options};
use datafusion::config::ConfigExtension;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, Projection, UserDefinedLogicalNode,
    UserDefinedLogicalNodeCore, col,
};
use datafusion::physical_expr::expressions::col as physical_col;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use insta::assert_snapshot;
use rdf_fusion::common::DFResult;
use rdf_fusion::common::config::{OptimizationLevel, RdfFusionOptions};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion::logical::bgp::{
    BgpExtraction, BgpExtractionContext, BgpReplacement, ExtractableBgp,
};
use rdf_fusion::store::Store;
use rdf_fusion_testsuite::store_factories::{ConfigureBuilder, create_all_stores};
use std::fmt;
use std::fmt::Formatter;
use std::sync::Arc;

const DATA: &str = r#"
@prefix : <http://example.com/> .
:a :label "red apple" ; :color :red ; :next :b .
:b :label "green apple" ; :color :green ; :next :c .
:c :label "red car" ; :color :red ; :alias "red apple" .
:d :label "apple tree"@en, "tree" ; :color :green ; :next :a .
:e :label 5 .
:g { :a :label "graph apple" . :b :label "graph pear" . }
"#;

const QUERIES: &[&str] = &[
    // A single pattern is not represented by a BGP node.
    r#"SELECT ?s { ?s :label ?l FILTER(CONTAINS(?l, "apple")) }"#,
    r#"SELECT ?s ?l { ?s :label ?l FILTER(CONTAINS(?l, "apple")) }"#,
    // Joins with other patterns
    r#"SELECT ?s ?c { ?s :label ?l ; :color ?c FILTER(CONTAINS(?l, "apple")) }"#,
    r#"SELECT ?l ?c { ?s :label ?l ; :color ?c FILTER(CONTAINS(?l, "apple")) }"#,
    // The column of the filter is a join column.
    r#"SELECT ?a ?b ?l { ?a :label ?l . ?b :alias ?l FILTER(CONTAINS(?l, "apple")) }"#,
    r#"SELECT ?a ?b { ?a :label ?l . ?b :alias ?l FILTER(CONTAINS(?l, "apple")) }"#,
    // Remaining filters
    r#"SELECT ?s { ?s :label ?l ; :color ?c FILTER(CONTAINS(?l, "apple") && STRLEN(?l) < 11 && ?c != :red) }"#,
    r#"SELECT ?s { ?s :label ?l ; :color ?c FILTER(CONTAINS(?l, "apple") || ?c = :red) }"#,
    // Multiple replacements in one BGP
    r#"SELECT ?s ?o { ?s :label ?l ; :next ?o . ?o :label ?m FILTER(CONTAINS(?l, "apple") && CONTAINS(?m, "e")) }"#,
    r#"SELECT ?s { ?s :label ?l FILTER(CONTAINS(?l, "apple") && CONTAINS(?l, "red")) }"#,
    // Duplicates
    r#"SELECT ?c { ?s :label ?l ; :color ?c FILTER(CONTAINS(?l, "e")) }"#,
    r#"SELECT (COUNT(*) AS ?n) { ?s :label ?l ; :color ?c FILTER(CONTAINS(?l, "e")) }"#,
    // Nested in other operators
    r#"SELECT * { ?s :color ?c OPTIONAL { ?s :label ?l FILTER(CONTAINS(?l, "tree")) } }"#,
    r#"SELECT * { { ?s :label ?l FILTER(CONTAINS(?l, "car")) } UNION { ?s :label ?l ; :next ?n FILTER(CONTAINS(?l, "tree")) } }"#,
    r#"SELECT ?s { ?s :color ?c FILTER EXISTS { ?s :label ?l FILTER(CONTAINS(?l, "tree")) } }"#,
    r#"SELECT ?s { ?s :color ?c MINUS { ?s :label ?l FILTER(CONTAINS(?l, "tree")) } }"#,
    r#"SELECT ?g ?s ?c { GRAPH ?g { ?s :label ?l FILTER(CONTAINS(?l, "apple")) } ?s :color ?c }"#,
    // No match
    r#"SELECT ?s { ?s :label ?l ; :color ?c FILTER(?c = :red) }"#,
    r#"SELECT ?s { ?s :label ?l FILTER(CONTAINS(?l, "nothing")) }"#,
];

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn extraction_does_not_change_results() -> Result<()> {
    let expected_store = &create_all_stores(DATA, &|b| b).await?[0].1;
    let mut expected = Vec::new();
    for query in QUERIES {
        expected.push(execute(expected_store, query).await?.0);
    }

    for level in [
        OptimizationLevel::None,
        OptimizationLevel::Default,
        OptimizationLevel::Full,
    ] {
        let configure = move |builder| with_level(with_index(builder), level);
        for (name, store) in create_all_stores(DATA, &configure).await? {
            let options = store.context().options();
            assert_eq!(options.execution.optimization_level, level);
            for (query, expected) in QUERIES.iter().zip(&expected) {
                let context = || format!("{name}, level={level}, query={query}");
                let (actual, plan) =
                    execute(&store, query).await.with_context(context)?;
                assert_eq!(&actual, expected, "{}", context());
                if level == OptimizationLevel::None && query.contains("OPTIONAL") {
                    // The filter is not pushed into the BGP.
                    continue;
                }
                assert_eq!(
                    plan.contains("IndexScan"),
                    query.contains("CONTAINS") && !query.contains("||"),
                    "{}\n{plan}",
                    context()
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn replacement_becomes_input_of_the_bgp() -> Result<()> {
    let query = r#"SELECT ?s ?c { ?s :label ?l ; :color ?c FILTER(CONTAINS(?l, "apple") && ?c != :red) }"#;
    let stores = create_all_stores(DATA, &with_index).await?;

    assert_snapshot!(plan(&stores, "memory", query).await?, @"
    BasicGraphPattern: projection=[s, c], filters=[c != Struct({term_type:0,value:http://example.com/red,data_type:,language_tag:}) AS NOT c = Struct({term_type:0,value:http://example.com/red,data_type:,language_tag:})]
      Projection: s
        IndexScan: text
          Projection: s, EBV(CONTAINS(ENC_TF(l), Union 3:{value:apple,language:})) AS matches
            QuadPattern: triple_pattern=[?s <http://example.com/label> ?l]
      QuadPattern: triple_pattern=[?s <http://example.com/color> ?c]
    ");
    // Only a copy of ?l is decoded.
    let query =
        r#"SELECT ?a ?b { ?a :label ?l . ?b :alias ?l FILTER(CONTAINS(?l, "apple")) }"#;
    assert_snapshot!(plan(&stores, "delta-ObjectId", query).await?, @"
    BasicGraphPattern: projection=[a, b], columns_to_decode=[a, b, l], 
      Projection: a, l
        IndexScan: text
          Projection: a, l, EBV(CONTAINS(ENC_TF(decoded:l), Union 3:{value:apple,language:})) AS matches
            DecodeObjectIds: columns=[decoded:l]
              Projection: a, l, l AS decoded:l
                QuadPattern: triple_pattern=[?a <http://example.com/label> ?l]
      QuadPattern: triple_pattern=[?b <http://example.com/alias> ?l]
    ");
    Ok(())
}

#[tokio::test]
async fn plans_do_not_change_if_nothing_matches() -> Result<()> {
    let expected = create_all_stores(DATA, &|b| b).await?;
    let actual = create_all_stores(DATA, &with_index).await?;
    for query in QUERIES.iter().filter(|q| !q.contains("CONTAINS")) {
        for ((name, expected), (_, actual)) in expected.iter().zip(&actual) {
            assert_eq!(
                execute(actual, query).await?.1,
                execute(expected, query).await?.1,
                "{name}: {query}"
            );
        }
    }

    // The options of the extension are available in the extraction.
    let disabled = |builder: RdfFusionContextBuilder| {
        with_index(builder.with_config_extension(IndexOptions { enabled: false }))
    };
    let actual = create_all_stores(DATA, &disabled).await?;
    for query in QUERIES {
        assert_eq!(
            execute(&actual[0].1, query).await?.1,
            execute(&expected[0].1, query).await?.1,
        );
    }
    Ok(())
}

#[tokio::test]
async fn first_registered_extraction_wins() -> Result<()> {
    let query = r#"SELECT ?s { ?s :label ?l FILTER(CONTAINS(?l, "apple")) }"#;
    for names in [["first", "second"], ["second", "first"]] {
        let configure = move |builder: RdfFusionContextBuilder| {
            builder
                .with_config_extension(IndexOptions::default())
                .with_extension_planners(vec![Arc::new(IndexScanPlanner)])
                .with_bgp_extractions(
                    names
                        .map(|name| {
                            Arc::new(IndexExtraction {
                                name,
                                behavior: Behavior::Valid,
                            }) as Arc<dyn BgpExtraction>
                        })
                        .to_vec(),
                )
        };
        let store = create_memory_store(&configure).await?;
        let plan = execute(&store, query).await?.1;
        assert!(plan.contains(&format!("IndexScan: {}", names[0])), "{plan}");
        assert!(
            !plan.contains(&format!("IndexScan: {}", names[1])),
            "{plan}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn invalid_replacements_are_errors() -> Result<()> {
    for (behavior, message) in [
        (
            Behavior::MissingColumn,
            "The required column 's' is missing",
        ),
        (Behavior::WrongType, "The column 's' has the type"),
        (Behavior::InvalidIndex, "that does not exist"),
        (Behavior::Endless, "has been applied too often"),
    ] {
        let configure = move |builder: RdfFusionContextBuilder| {
            builder
                .with_config_extension(IndexOptions::default())
                .with_extension_planners(vec![Arc::new(IndexScanPlanner)])
                .with_bgp_extractions(vec![Arc::new(IndexExtraction {
                    name: "invalid",
                    behavior,
                })])
        };
        let store = create_memory_store(&configure).await?;
        let error = execute(&store, QUERIES[2]).await.unwrap_err();
        let error = format!("{error:?}");
        assert!(error.contains(message), "{error}");
    }
    Ok(())
}

/// Returns the sorted solutions and the optimized logical plan of the query.
async fn execute(store: &Store, query: &str) -> Result<(Vec<String>, String)> {
    let query = format!("PREFIX : <http://example.com/> {query}");
    let (results, explanation) = store
        .explain_query_opt(&query, QueryOptions::default())
        .await?;
    let QueryResults::Solutions(solutions) = results else {
        anyhow::bail!("Expected solutions");
    };
    let mut result = Vec::new();
    let solutions = futures::TryStreamExt::try_collect::<Vec<_>>(solutions).await?;
    for solution in solutions {
        let mut terms = solution
            .iter()
            .map(|(variable, term)| format!("{variable}={term}"))
            .collect::<Vec<_>>();
        terms.sort();
        result.push(terms.join(" "));
    }
    result.sort();
    let plan = explanation
        .optimized_logical_plan
        .display_indent()
        .to_string();
    Ok((result, plan))
}

async fn plan(stores: &[(String, Store)], name: &str, query: &str) -> Result<String> {
    let store = &stores.iter().find(|(n, _)| n == name).unwrap().1;
    Ok(execute(store, query).await?.1)
}

async fn create_memory_store(configure: &ConfigureBuilder) -> Result<Store> {
    Ok(create_all_stores(DATA, configure).await?.swap_remove(0).1)
}

fn with_level(
    builder: RdfFusionContextBuilder,
    level: OptimizationLevel,
) -> RdfFusionContextBuilder {
    let mut options = RdfFusionOptions::default();
    options.execution.optimization_level = level;
    builder.with_config_extension(options)
}

// The dummy extension

fn with_index(builder: RdfFusionContextBuilder) -> RdfFusionContextBuilder {
    builder
        .with_config_extension(IndexOptions::default())
        .with_extension_planners(vec![Arc::new(IndexScanPlanner)])
        .with_bgp_extractions(vec![Arc::new(IndexExtraction {
            name: "text",
            behavior: Behavior::Valid,
        })])
}

extensions_options! {
    /// The options of the dummy extension.
    struct IndexOptions {
        /// Whether the index is used.
        pub enabled: bool, default = true
    }
}

impl ConfigExtension for IndexOptions {
    const PREFIX: &'static str = "test_index";
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Behavior {
    Valid,
    MissingColumn,
    WrongType,
    InvalidIndex,
    Endless,
}

/// Replaces a `CONTAINS` filter and the pattern that binds its argument.
#[derive(Debug)]
struct IndexExtraction {
    name: &'static str,
    behavior: Behavior,
}

impl BgpExtraction for IndexExtraction {
    fn name(&self) -> &str {
        self.name
    }

    fn try_extract(
        &self,
        bgp: &ExtractableBgp<'_>,
        context: &BgpExtractionContext<'_>,
    ) -> DFResult<Option<BgpReplacement>> {
        let options = context.config().options();
        if !options
            .extensions
            .get::<IndexOptions>()
            .is_some_and(|options| options.enabled)
        {
            return Ok(None);
        }

        let Some((filter_idx, filter)) =
            bgp.filters().iter().enumerate().find(|(_, filter)| {
                let filter = filter.to_string();
                filter.starts_with("EBV(CONTAINS(") && filter.matches("(").count() < 6
            })
        else {
            return Ok(None);
        };
        let columns = filter.column_refs();
        let Some((pattern_idx, pattern)) =
            bgp.patterns().iter().enumerate().find(|(_, pattern)| {
                columns.iter().all(|c| pattern.schema().has_column(c))
            })
        else {
            return Ok(None);
        };

        if self.behavior == Behavior::InvalidIndex {
            return Ok(Some(bgp.claim([42], [])?.replace_with(pattern.clone())));
        }
        if self.behavior == Behavior::Endless {
            // The filter is not claimed.
            let claim = bgp.claim([pattern_idx], [])?;
            return Ok(Some(claim.replace_with(pattern.clone())));
        }

        let claim = bgp.claim([pattern_idx], [filter_idx])?;
        let plan = bgp.project_expressions(
            pattern.clone(),
            &claim.required_columns(),
            vec![(filter.clone(), "matches".to_owned())],
        )?;
        let mut plan = LogicalPlan::Extension(Extension {
            node: Arc::new(IndexScanNode {
                name: self.name,
                input: plan,
            }),
        });
        let exprs = match self.behavior {
            Behavior::MissingColumn => Some(vec![col("matches")]),
            Behavior::WrongType => Some(vec![col("matches").alias("s")]),
            _ => None,
        };
        if let Some(exprs) = exprs {
            plan = LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(plan))?);
        }
        Ok(Some(claim.replace_with(plan)))
    }
}

/// A custom logical node that returns the rows with a true `matches` column.
///
/// In contrast to the scan of a real index, this node has an input.
#[derive(Debug, PartialEq, Eq, Hash, PartialOrd)]
struct IndexScanNode {
    name: &'static str,
    input: LogicalPlan,
}

impl UserDefinedLogicalNodeCore for IndexScanNode {
    fn name(&self) -> &str {
        "IndexScan"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "IndexScan: {}", self.name)
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> DFResult<Self> {
        Ok(Self {
            name: self.name,
            input: inputs.swap_remove(0),
        })
    }
}

struct IndexScanPlanner;

#[async_trait]
impl ExtensionPlanner for IndexScanPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        if !node.as_any().is::<IndexScanNode>() {
            return Ok(None);
        }
        let input = Arc::clone(&physical_inputs[0]);
        let predicate = physical_col("matches", &input.schema())?;
        Ok(Some(Arc::new(FilterExec::try_new(predicate, input)?)))
    }
}
