//! Benchmarks `CONSTRUCT` queries that create many triples.
//!
//! The queries of the BSBM and ontology benchmarks only construct a few triples. The queries in this
//! benchmark cover the characteristics that determine the cost of creating the resulting graph:
//! the number of solutions, the number of triples per solution, the share of duplicates, and blank
//! nodes in the template.
//!
//! The tests assume the presence of the benchmark data (`just bench prepare-bsbm 1000`).

mod utils;

use crate::utils::verbose::{is_verbose, print_query_details};
use crate::utils::{bench_num_products, consume_results, setup_benchmark_env};
use criterion::{Criterion, criterion_group, criterion_main};
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion_bench::benchmarks::BenchmarkName;
use rdf_fusion_bench::benchmarks::bsbm::{BsbmBenchmark, ExploreUseCase};

const QUERIES: [(&str, &str); 7] = [
    // Returns the entire graph. No duplicates.
    ("Copy", "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }"),
    // Multiple triples per solution. Most of the triples about the product are duplicates.
    (
        "Multiple Triples",
        "PREFIX bsbm: <http://www4.wiwiss.fu-berlin.de/bizer/bsbm/v01/vocabulary/>
         PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
         PREFIX ex: <http://example.org/>
         CONSTRUCT {
             ?product a ex:Product ; rdfs:label ?label ; ex:offeredBy ?vendor .
             ?offer a ex:Offer ; ex:price ?price .
         } WHERE {
             ?offer bsbm:product ?product ; bsbm:vendor ?vendor ; bsbm:price ?price .
             ?product rdfs:label ?label .
         }",
    ),
    // One triple per solution. The predicate is constant.
    (
        "Many Duplicates",
        "CONSTRUCT { ?s a <http://example.org/Subject> } WHERE { ?s ?p ?o }",
    ),
    // All solutions result in the same triple.
    (
        "Single Triple",
        "PREFIX ex: <http://example.org/> CONSTRUCT { ex:s ex:p ex:o } WHERE { ?s ?p ?o }",
    ),
    // Creates a new blank node for each solution.
    (
        "Blank Nodes",
        "PREFIX bsbm: <http://www4.wiwiss.fu-berlin.de/bizer/bsbm/v01/vocabulary/>
         PREFIX ex: <http://example.org/>
         CONSTRUCT { [] ex:product ?product ; ex:vendor ?vendor }
         WHERE { ?offer bsbm:product ?product ; bsbm:vendor ?vendor }",
    ),
    // Only variables in the template. The triples have duplicates.
    (
        "Only Variables",
        "PREFIX bsbm: <http://www4.wiwiss.fu-berlin.de/bizer/bsbm/v01/vocabulary/>
         CONSTRUCT { ?product ?p ?vendor }
         WHERE { ?offer bsbm:product ?product ; bsbm:vendor ?vendor ; ?p ?product }",
    ),
    // Measures the constant overhead.
    (
        "Small",
        "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o } LIMIT 10",
    ),
];

fn bench_construct(c: &mut Criterion) {
    let num_products = bench_num_products();
    let verbose = is_verbose();
    for storage_config in utils::benchmark_configs() {
        let benchmarking_context = storage_config.bench_context();
        let name = BenchmarkName::BsbmExplore {
            num_products,
            max_query_count: None,
        };
        let context = benchmarking_context.create_benchmark_context(name).unwrap();
        let benchmark =
            BsbmBenchmark::<ExploreUseCase>::try_new(&context, num_products, None)
                .unwrap();
        let (runtime, _, store) = setup_benchmark_env(&benchmarking_context, &benchmark);

        for (query_name, query_text) in QUERIES {
            let benchmark_name =
                format!("Construct {num_products} - {storage_config} - {query_name}");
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
                    let result = store
                        .query_opt(query_text, QueryOptions::default())
                        .await
                        .unwrap();
                    consume_results(result).await.unwrap()
                });
            });
        }

        // The time until the first triple is available.
        let (_, query_text) = QUERIES[0];
        let benchmark_name =
            format!("Construct {num_products} - {storage_config} - Copy (First Triple)");
        c.bench_function(&benchmark_name, |b| {
            b.to_async(&runtime).iter(|| async {
                let result = store
                    .query_opt(query_text, QueryOptions::default())
                    .await
                    .unwrap();
                let QueryResults::Graph(mut triples) = result else {
                    panic!("Expected a graph");
                };
                std::hint::black_box(triples.next_ref().await.unwrap().unwrap());
            });
        });
    }
}

criterion_group!(
    name = construct;
    config = Criterion::default().sample_size(10);
    targets = bench_construct
);
criterion_main!(construct);
