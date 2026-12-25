//! Runs the queries on skewed and correlated data as part of the regular benchmark suite (see
//! [`SkewedBenchmark`]). The data is generated.

mod utils;

use crate::utils::verbose::{is_verbose, print_query_details};
use crate::utils::{consume_results, setup_benchmark_env};
use criterion::{Criterion, criterion_group, criterion_main};
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion_bench::benchmarks::BenchmarkName;
use rdf_fusion_bench::benchmarks::skewed::SkewedBenchmark;
use rdf_fusion_bench::environment::RdfFusionBenchContext;
use std::path::PathBuf;

fn bench_planning(c: &mut Criterion) {
    let encoding = QuadStorageEncodingName::String;
    let benchmarking_context =
        RdfFusionBenchContext::new_for_criterion(PathBuf::from("./data"), encoding, 1)
            .build();
    let context = benchmarking_context
        .create_benchmark_context(BenchmarkName::Skewed)
        .unwrap();
    let benchmark = SkewedBenchmark::new(&context);

    let (runtime, _, store) = setup_benchmark_env(&benchmarking_context, &benchmark);
    let verbose = is_verbose();

    for (query_name, query_text) in SkewedBenchmark::queries() {
        let benchmark_name = format!("Plan Skewed - {query_name}");
        if verbose {
            runtime
                .block_on(print_query_details(
                    &store,
                    QueryOptions::default(),
                    &benchmark_name,
                    query_text,
                ))
                .unwrap();
        }
        c.bench_function(&benchmark_name, |b| {
            b.to_async(&runtime).iter(|| async {
                let result = store.query_opt(query_text, QueryOptions::default()).await;
                assert!(result.is_ok());
            });
        });
    }
}

fn bench_full_execution(c: &mut Criterion) {
    for storage_config in utils::benchmark_configs() {
        let benchmarking_context = storage_config.bench_context();
        let context = benchmarking_context
            .create_benchmark_context(BenchmarkName::Skewed)
            .unwrap();
        let benchmark = SkewedBenchmark::new(&context);

        let (runtime, _, store) = setup_benchmark_env(&benchmarking_context, &benchmark);

        for (query_name, query_text) in SkewedBenchmark::queries() {
            let benchmark_name = format!("Skewed - {storage_config} - {query_name}");
            c.bench_function(&benchmark_name, |b| {
                b.to_async(&runtime).iter(|| async {
                    let result = store
                        .query_opt(query_text, QueryOptions::default())
                        .await
                        .unwrap();
                    consume_results(result).await.unwrap();
                });
            });
        }
    }
}

criterion_group!(
    name = skewed;
    config = Criterion::default().sample_size(10);
    targets = bench_planning, bench_full_execution
);
criterion_main!(skewed);
