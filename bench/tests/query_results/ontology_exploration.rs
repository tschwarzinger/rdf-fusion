//! This file contains tests for the number of results of the ontology exploration benchmark.
//!
//! Only the number of results is asserted, as the results are too large for a snapshot and their
//! order is not fully determined by the queries.

use crate::query_results::{count_select_query_results, snapshot_settings};
use insta::assert_snapshot;
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion_bench::benchmarks::ontology::OntologyExplorationBenchmark;
use rdf_fusion_bench::benchmarks::{Benchmark, BenchmarkName};
use rdf_fusion_bench::environment::RdfFusionBenchContext;
use std::path::PathBuf;

#[tokio::test(flavor = "multi_thread")]
pub async fn ontology_exploration_result_count_plain_term() {
    run_ontology_exploration_result_count(QuadStorageEncodingName::PlainTerm).await;
}

#[tokio::test(flavor = "multi_thread")]
pub async fn ontology_exploration_result_count_object_id() {
    run_ontology_exploration_result_count(QuadStorageEncodingName::ObjectId).await;
}

#[tokio::test(flavor = "multi_thread")]
pub async fn ontology_exploration_result_count_string() {
    run_ontology_exploration_result_count(QuadStorageEncodingName::String).await;
}

async fn run_ontology_exploration_result_count(encoding: QuadStorageEncodingName) {
    let encoding_name = encoding.to_string();
    let benchmarking_context =
        RdfFusionBenchContext::new_for_criterion(PathBuf::from("./data"), encoding, 1)
            .build();
    let ctx = benchmarking_context
        .create_benchmark_context(BenchmarkName::OntologyExploration)
        .unwrap();
    let benchmark = OntologyExplorationBenchmark::new(&ctx);

    let store = benchmark.prepare_store(&ctx, false).await.unwrap();

    let _settings = snapshot_settings("ontology-exploration").bind_to_scope();
    for (query_name, query_text) in OntologyExplorationBenchmark::queries() {
        assert_snapshot!(
            format!("{query_name} Result Count ({encoding_name})"),
            count_select_query_results(&store, query_text).await
        );
    }
}
