//! End-to-end tests for topological relations that are used as predicates.

use anyhow::{Context, Result};
use datafusion::physical_plan::displayable;
use futures::TryStreamExt;
use rdf_fusion::common::{GraphNameRef, NamedNodeRef, Term};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion::store::Store;
use rdf_fusion_geosparql::GeoSparqlExt;
use rdf_fusion_geosparql::options::GeoSparqlOptions;
use rdf_fusion_testsuite::store_factories::create_all_stores;

const PREFIXES: &str = "
PREFIX : <http://example.com/>
PREFIX geo: <http://www.opengis.net/ont/geosparql#>
PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
";

/// The features have default geometries, except for `:other`. `:vienna` has two serializations.
const DATA: &str = r#"
@prefix : <http://example.com/> .
@prefix geo: <http://www.opengis.net/ont/geosparql#> .
:vienna a :City ; geo:hasDefaultGeometry :viennaGeom .
:viennaGeom geo:asWKT "POINT(16.37 48.21)"^^geo:wktLiteral ;
    geo:asGML "<Point><pos>16.37 48.21</pos></Point>"^^geo:gmlLiteral .
:graz a :City ; geo:hasDefaultGeometry :grazGeom .
:grazGeom geo:asGML "<Point><pos>15.44 47.07</pos></Point>"^^geo:gmlLiteral .
:other a :City ; geo:hasGeometry :otherGeom .
:otherGeom geo:asWKT "POINT(16 48)"^^geo:wktLiteral .
:austria a :Region ; geo:hasDefaultGeometry :austriaGeom .
:austriaGeom geo:asWKT "POLYGON((9 46, 17 46, 17 49, 9 49, 9 46))"^^geo:wktLiteral .
:invalid a :Region ; geo:hasDefaultGeometry [ geo:asWKT "POLYGON((9 46"^^geo:wktLiteral ] .
# Explicit triples, one of which can also be derived.
:vienna geo:sfWithin :austria .
:atlantis geo:sfWithin :nowhere .
:g {
    :north geo:hasDefaultGeometry :northGeom .
    :northGeom geo:asWKT "POLYGON((9 80, 17 80, 17 81, 9 81, 9 80))"^^geo:wktLiteral .
    :pole geo:hasDefaultGeometry :poleGeom .
    :poleGeom geo:asWKT "POINT(10 80.5)"^^geo:wktLiteral .
}
:h {
    :far geo:hasDefaultGeometry :farGeom .
    :farGeom geo:asWKT "POINT(11 80.5)"^^geo:wktLiteral .
}
"#;

/// Returns the sorted solutions and the physical plan of a query.
async fn execute(store: &Store, query: &str) -> Result<(String, String)> {
    let query = format!("{PREFIXES} {query}");
    let (results, explanation) = store
        .explain_query_opt(&query, QueryOptions::default())
        .await?;
    let result = match results {
        QueryResults::Boolean(result) => result.to_string(),
        QueryResults::Solutions(solutions) => {
            let mut result = solutions
                .try_collect::<Vec<_>>()
                .await?
                .into_iter()
                .map(|solution| {
                    solution
                        .iter()
                        .map(|(_, term)| match term {
                            Term::NamedNode(node) => node
                                .as_str()
                                .rsplit(['/', '#'])
                                .next()
                                .unwrap_or_default()
                                .to_owned(),
                            Term::Literal(literal) => literal.value().to_owned(),
                            Term::BlankNode(_) => "_".to_owned(),
                        })
                        .collect::<Vec<_>>()
                        .join("-")
                })
                .collect::<Vec<_>>();
            result.sort();
            result.join(" ")
        }
        QueryResults::Graph(_) => anyhow::bail!("Unexpected graph"),
    };
    let plan = displayable(explanation.execution_plan.as_ref())
        .indent(false)
        .to_string();
    Ok((result, plan))
}

fn create_store(
    configure: impl FnOnce(RdfFusionContextBuilder) -> RdfFusionContextBuilder,
) -> Result<Store> {
    Ok(configure(RdfFusionContextBuilder::default().in_memory()).try_into()?)
}

const QUERIES: &[(&str, &str)] = &[
    // Features and geometries in both positions
    (
        "SELECT ?a { ?a geo:sfWithin :austria }",
        "austria austriaGeom graz grazGeom otherGeom vienna viennaGeom",
    ),
    (
        "SELECT ?a { ?a geo:sfWithin :austriaGeom }",
        "austria austriaGeom graz grazGeom otherGeom vienna viennaGeom",
    ),
    (
        "SELECT ?b { :austria geo:sfContains ?b }",
        "austria austriaGeom graz grazGeom otherGeom vienna viennaGeom",
    ),
    ("SELECT ?b { :vienna geo:sfEquals ?b }", "vienna viennaGeom"),
    (
        "SELECT ?b { :vienna geo:ehInside ?b }",
        "austria austriaGeom",
    ),
    (
        "SELECT ?b { :austria geo:rcc8eq ?b }",
        "austria austriaGeom",
    ),
    (
        "SELECT ?b { :vienna geo:sfDisjoint ?b }",
        "graz grazGeom otherGeom",
    ),
    // Combined with other patterns and filters
    (
        "SELECT ?a ?b { ?a a :City . ?a geo:sfWithin ?b . ?b a :Region }",
        "graz-austria vienna-austria",
    ),
    (
        "SELECT ?a { ?a a :City . ?a geo:sfWithin ?b . ?b a :Region FILTER(?a != :graz) }",
        "vienna",
    ),
    (
        "SELECT ?a ?g { ?a geo:sfWithin :austria ; geo:hasDefaultGeometry ?g . ?g geo:sfContains :austria }",
        "austria-austriaGeom",
    ),
    (
        "SELECT ?a ?c { ?a a :City ; geo:sfWithin ?b . ?b a :Region ; geo:sfContains ?c . ?c a :City }",
        "graz-graz graz-vienna vienna-graz vienna-vienna",
    ),
    (
        "SELECT ?c ?b { ?c a :City OPTIONAL { ?c geo:sfWithin ?b . ?b a :Region } }",
        "graz-austria other vienna-austria",
    ),
    // Solutions are not duplicated, but projections retain the multiplicity.
    ("SELECT (COUNT(*) AS ?n) { :vienna geo:sfWithin ?b }", "4"),
    (
        "SELECT ?a { ?a a :City ; geo:sfWithin ?b }",
        "graz graz graz graz vienna vienna vienna vienna",
    ),
    (
        "SELECT ?a { ?a a :City ; geo:sfWithin [] }",
        "graz graz graz graz vienna vienna vienna vienna",
    ),
    (
        "SELECT ?a { ?a a :City ; geo:sfWithin [ a :Region ] }",
        "graz vienna",
    ),
    // The same variable
    ("SELECT ?a { ?a a :City ; geo:sfEquals ?a }", "graz vienna"),
    // Constants
    ("ASK { :graz geo:sfWithin :austria }", "true"),
    ("ASK { :austria geo:sfWithin :graz }", "false"),
    ("ASK { :other geo:sfWithin :austria }", "false"),
    ("SELECT (1 AS ?x) { :vienna geo:sfWithin :austria }", "1"),
    // Only explicit
    ("ASK { :atlantis geo:sfWithin :nowhere }", "true"),
    ("SELECT ?a { ?a geo:sfWithin :nowhere }", "atlantis"),
    // Both objects must be in the same graph.
    (
        "SELECT ?g ?a { GRAPH ?g { ?a geo:sfWithin :north } }",
        "g-north g-northGeom g-pole g-poleGeom",
    ),
    (
        "SELECT ?a { GRAPH :g { ?a geo:sfWithin :north } }",
        "north northGeom pole poleGeom",
    ),
    ("SELECT ?a { GRAPH :h { ?a geo:sfWithin :north } }", ""),
    ("SELECT ?a { ?a geo:sfWithin :north }", ""),
    (
        "SELECT ?a FROM :g FROM :h { ?a geo:sfWithin :north }",
        "far farGeom north northGeom pole poleGeom",
    ),
    // Property paths
    ("SELECT ?b { :vienna geo:sfWithin/a ?b }", "City Region"),
    (
        "SELECT ?b { :austria ^geo:sfWithin ?b }",
        "austria austriaGeom graz grazGeom otherGeom vienna viennaGeom",
    ),
    (
        "SELECT ?b { :vienna geo:sfWithin|:none ?b }",
        "austria austriaGeom vienna viennaGeom",
    ),
    (
        "SELECT ?b { :vienna geo:sfWithin? ?b }",
        "austria austriaGeom vienna viennaGeom",
    ),
    (
        "SELECT ?b { :vienna geo:sfWithin+ ?b }",
        "austria austriaGeom vienna viennaGeom",
    ),
    // Not a relation
    ("SELECT ?a ?b { ?a geo:sfUnknown ?b }", ""),
    ("SELECT ?p { :vienna ?p :austria }", "sfWithin"),
];

#[tokio::test]
async fn relations_are_derived_on_all_storages() -> Result<()> {
    let mut errors = Vec::new();
    for (name, store) in create_all_stores(DATA, &|b| b.with_geosparql()).await? {
        for (query, expected) in QUERIES {
            let (actual, _) = execute(&store, query)
                .await
                .with_context(|| format!("{name}: {query}"))?;
            if &actual != expected {
                errors.push(format!(
                    "{name}: {query}\n  expected: {expected}\n  actual:   {actual}\n"
                ));
            }
        }
    }
    assert!(errors.is_empty(), "{}", errors.join("\n"));
    Ok(())
}

#[tokio::test]
async fn relations_use_spatial_joins() -> Result<()> {
    let store = create_store(|b| b.with_geosparql())?;
    for query in [
        "SELECT * { ?a geo:sfWithin :austria }",
        "SELECT * { ?a geo:sfWithin ?b }",
        "SELECT * { ?a a :City ; geo:ehInside ?b . ?b a :Region }",
    ] {
        let (_, plan) = execute(&store, query).await?;
        assert_eq!(plan.matches("SpatialJoinExec").count(), 1, "{plan}");
    }

    // The restrictions are evaluated below the spatial join.
    let (_, plan) = execute(&store, "SELECT * { ?a a :City ; geo:sfWithin ?b }").await?;
    let (_, join) = plan.split_once("SpatialJoinExec").context("No join")?;
    assert!(join.contains("object=<http://example.com/City>"), "{plan}");
    Ok(())
}

#[tokio::test]
async fn rewriting_can_be_disabled() -> Result<()> {
    let mut options = GeoSparqlOptions::default();
    options.query_rewriting = false;
    let query = "SELECT ?a ?b { ?a geo:sfWithin ?b }";
    let store = &create_all_stores(DATA, &move |b| {
        b.with_config_extension(options.clone()).with_geosparql()
    })
    .await?[0]
        .1;
    let (result, plan) = execute(store, query).await?;
    assert_eq!(result, "atlantis-nowhere vienna-austria", "{plan}");
    Ok(())
}

/// Methods that access the quads of the store directly only return existing quads.
#[tokio::test]
async fn quads_of_the_store_are_not_derived() -> Result<()> {
    for (name, store) in create_all_stores(DATA, &|b| b.with_geosparql()).await? {
        let predicate =
            NamedNodeRef::new("http://www.opengis.net/ont/geosparql#sfWithin")?;
        let quads = store
            .quads_for_pattern(
                None,
                Some(predicate),
                None,
                Some(GraphNameRef::DefaultGraph),
            )
            .await?
            .try_collect_to_vec()
            .await?;
        assert_eq!(quads.len(), 2, "{name}");
    }
    Ok(())
}

/// Computed relations can be stored with an update.
#[tokio::test]
async fn relations_can_be_materialized() -> Result<()> {
    let store = create_all_stores(DATA, &|b| b.with_geosparql())
        .await?
        .swap_remove(0)
        .1;
    store
        .update(&format!(
            "{PREFIXES} INSERT {{ ?a :in ?b }} WHERE {{ ?a a :City ; geo:sfWithin ?b . ?b a :Region }}"
        ))
        .await?;
    let (result, _) = execute(&store, "SELECT ?a ?b { ?a :in ?b }").await?;
    assert_eq!(result, "graz-austria vienna-austria");
    Ok(())
}
