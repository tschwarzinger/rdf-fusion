use crate::plans::run_plan_assertions;
use datafusion::physical_plan::displayable;
use insta::assert_snapshot;
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion::execution::sparql::{QueryExplanation, QueryOptions};
use rdf_fusion_bench::benchmarks::ontology::OntologyExplorationBenchmark;
use rdf_fusion_bench::benchmarks::{Benchmark, BenchmarkName};
use rdf_fusion_bench::environment::RdfFusionBenchContext;
use std::path::PathBuf;

#[tokio::test]
pub async fn ontology_exploration_initial_logical_plan() {
    for_all_explanations(QuadStorageEncodingName::ObjectId, |name, explanation| {
        assert_snapshot!(
            format!("{name} (Initial)"),
            &explanation.initial_logical_plan.to_string()
        )
    })
    .await;
}

#[tokio::test]
pub async fn ontology_exploration_optimized_logical_plan() {
    for_all_explanations(QuadStorageEncodingName::ObjectId, |name, explanation| {
        assert_snapshot!(
            format!("{name} (Optimized)"),
            &explanation.optimized_logical_plan.to_string()
        )
    })
    .await;
}

#[tokio::test]
pub async fn ontology_exploration_execution_plan() {
    for_all_explanations(QuadStorageEncodingName::ObjectId, |name, explanation| {
        let string = displayable(explanation.execution_plan.as_ref())
            .indent(false)
            .to_string();
        assert_snapshot!(format!("{name} (Execution Plan)"), &string)
    })
    .await;
}

async fn for_all_explanations(
    encoding: QuadStorageEncodingName,
    assertion: impl Fn(String, QueryExplanation),
) {
    let benchmarking_context =
        RdfFusionBenchContext::new_for_criterion(PathBuf::from("./data"), encoding, 1)
            .build();
    let benchmark_context = benchmarking_context
        .create_benchmark_context(BenchmarkName::OntologyExploration)
        .unwrap();
    let benchmark = OntologyExplorationBenchmark::new(&benchmark_context);

    let store = benchmark
        .prepare_store(&benchmark_context, false)
        .await
        .unwrap();
    for (query_name, query_text) in OntologyExplorationBenchmark::queries() {
        let benchmark_name = format!("Ontology Exploration - {query_name}");
        let (_, explanation) = store
            .explain_query_opt(query_text, QueryOptions::default())
            .await
            .unwrap();

        run_plan_assertions("ontology-exploration", || {
            assertion(benchmark_name, explanation)
        });
    }
}
