use crate::test::{Test, TestOutcome};
use crate::w3c::files::{W3CTestRuntime, guess_rdf_format};
use crate::w3c::proto::check_proto_round_trip;
use crate::w3c::utils::{W3CTestUtils, are_query_results_isomorphic, results_diff};
use crate::w3c::{StoreConfig, StoreFactory, default_registry};
use anyhow::{Context, bail, ensure};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_plan::displayable;
use futures::StreamExt;
use rdf_fusion::common::{GraphName, NamedOrBlankNode};
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion::options::query_options_to_parser;
use rdf_fusion::storage::rdf_files::RdfFileSourceConfig;
use rdf_fusion_sparql_parser::ast::pretty_printable;
use rdf_fusion_sparql_parser::parser::SparqlParser;
use rdf_fusion_sparql_parser::rewriter::query_dataset;
use std::collections::HashSet;
use std::sync::Arc;

pub struct W3CSparqlEvaluationTest {
    pub id: String,
    pub name: Option<String>,
    pub test_data: crate::w3c::manifest::Test,
    pub optimize_after_load: bool,
    pub store_factory: StoreFactory,
    pub runtime: W3CTestRuntime,
}

#[async_trait::async_trait]
impl Test for W3CSparqlEvaluationTest {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    async fn run(&self) -> anyhow::Result<TestOutcome> {
        let result = self.execute().await;
        Ok(match result {
            Ok(_) => TestOutcome::Success,
            Err(e) => TestOutcome::Failed(e),
        })
    }
}

/// Builds the [`StoreConfig`] for a W3C SPARQL test, including any `FROM` and `FROM NAMED` graphs
/// referenced by `query_str`.
pub fn store_config_for_test<'a>(
    test_data: &crate::w3c::manifest::Test,
    query_str: &'a str,
    options: &QueryOptions,
    runtime_env: Arc<RuntimeEnv>,
) -> anyhow::Result<(rdf_fusion_sparql_parser::ast::Query<'a>, StoreConfig)> {
    let parser_config = query_options_to_parser(options).build();
    let ast_query = SparqlParser::new(query_str, default_registry())
        .parse_query()
        .context("Failure to parse query")?;
    let dataset = query_dataset(&ast_query, &parser_config)?;

    let mut default_graphs = Vec::new();
    if let Some(data) = &test_data.data {
        default_graphs.push((
            GraphName::DefaultGraph,
            RdfFileSourceConfig {
                url: url::Url::parse(data)?,
                format: guess_rdf_format(data)?,
            },
        ));
    }

    let mut named_graphs = Vec::new();
    let mut seen_named_graphs = HashSet::new();
    for (name, value) in &test_data.graph_data {
        named_graphs.push((
            name.clone(),
            RdfFileSourceConfig {
                url: url::Url::parse(value)?,
                format: guess_rdf_format(value)?,
            },
        ));
        seen_named_graphs.insert((name.clone(), value.clone()));
    }

    // FROM and FROM NAMED support.
    if !dataset.is_default_dataset() {
        for graph_name in dataset.default_graph_graphs().unwrap_or(&[]) {
            let GraphName::NamedNode(graph_node) = graph_name else {
                bail!("Invalid FROM in query {}", pretty_printable(&ast_query));
            };
            let url = graph_node.as_str().to_string();
            // IRIs without a known RDF file extension are graph names that are provided by
            // the test data (e.g., a TriG file) and not files that should be loaded.
            let Ok(format) = guess_rdf_format(&url) else {
                continue;
            };
            // FROM graphs are loaded as named graphs. The query's dataset then merges them
            // into its default graph.
            if !seen_named_graphs.contains(&(graph_node.clone(), url.clone())) {
                named_graphs.push((
                    graph_node.clone(),
                    RdfFileSourceConfig {
                        url: url::Url::parse(&url)?,
                        format,
                    },
                ));
                seen_named_graphs.insert((graph_node.clone(), url));
            }
        }
        for graph_name in dataset.available_named_graphs().unwrap_or(&[]) {
            let NamedOrBlankNode::NamedNode(graph_node) = graph_name else {
                bail!(
                    "Invalid FROM NAMED in query {}",
                    pretty_printable(&ast_query)
                );
            };
            let url = graph_node.as_str().to_string();
            // See FROM above.
            let Ok(format) = guess_rdf_format(&url) else {
                continue;
            };
            if !seen_named_graphs.contains(&(graph_node.clone(), url.clone())) {
                named_graphs.push((
                    graph_node.clone(),
                    RdfFileSourceConfig {
                        url: url::Url::parse(&url)?,
                        format,
                    },
                ));
                seen_named_graphs.insert((graph_node.clone(), url));
            }
        }
    }

    Ok((
        ast_query,
        StoreConfig {
            builder: None,
            runtime_env,
            default_graphs,
            named_graphs,
        },
    ))
}

impl W3CSparqlEvaluationTest {
    async fn execute(&self) -> anyhow::Result<()> {
        let query_file = self.test_data.query.as_deref().context("No action found")?;
        let options = QueryOptions {
            base_iri: query_file.parse().ok(),
            ..QueryOptions::default()
        };
        let query_str = self.runtime.read_file_to_string(query_file).await?;
        let (ast_query, store_config) = store_config_for_test(
            &self.test_data,
            &query_str,
            &options,
            self.runtime.fresh_env(),
        )?;

        let store = (self.store_factory)(store_config).await?;

        if self.optimize_after_load {
            store.optimize().await?;
        }
        store.validate().await?;

        let utils = W3CTestUtils::new(W3CTestRuntime::new(Arc::clone(&self.runtime.env)));
        let expected_results = utils
            .load_sparql_query_result(self.test_data.result.as_ref().unwrap())
            .await
            .context("Error constructing expected graph")?;

        let (actual_results, explanation) = store
            .explain_query_opt(&query_str, options)
            .await
            .context("Failure to execute query")?;

        ensure!(
            are_query_results_isomorphic(&expected_results, actual_results).await,
            "Not isomorphic results.\n{}\nParsed query:\n{}\nData:\n{:?}\n\nOptimized Logical Plan:\n{}\n\nExecution Plan:\n{}\n",
            results_diff(expected_results, store.query(&query_str).await?).await,
            pretty_printable(&ast_query),
            {
                let mut data = Vec::new();
                let mut stream = store.stream().await?;
                while let Some(q) = stream.next().await {
                    data.push(q?);
                }
                data
            },
            explanation.optimized_logical_plan,
            displayable(explanation.execution_plan.as_ref()).indent(false),
        );

        check_proto_round_trip(&store, &explanation)
            .await
            .context("Protobuf round trip failed")
    }
}
