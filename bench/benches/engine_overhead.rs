//! Measures the query-engine overhead of RDF Fusion (and optionally [`spareval`], Oxigraph's query
//! engine) **on the same storage layer** for small queries (BSBM Explore) using CPU simulation via
//! [`gungraun`] (Valgrind Callgrind).
//!
//! # Running
//!
//! By default, only RDF Fusion benchmarks are executed:
//!
//! ```bash
//! cargo bench --bench engine_overhead -- --parallel=auto
//! ```
//!
//! Set `RDF_FUSION_BENCH_ENGINE_OVERHEAD_RUN_SPAREVAL=1` to also run [`spareval`] with 1-on-1
//! comparisons (`compare_by_id = true`):
//!
//! ```bash
//! RDF_FUSION_BENCH_ENGINE_OVERHEAD_RUN_SPAREVAL=1 cargo bench --bench engine_overhead -- --parallel=auto
//! ```
//!
//! Individual phases or queries can be filtered via gungraun's wildcard filter, e.g.:
//!
//! ```bash
//! cargo bench --bench engine_overhead -- '*::parse::*'
//! cargo bench --bench engine_overhead -- '*::plan::*'
//! cargo bench --bench engine_overhead -- '*::q1'
//! ```
//!
//! # Setup
//!
//! [`MemoryQuadStorage`] keeps its quads in an [`oxrdf::Dataset`] and [`spareval`] can evaluate
//! queries directly on a `&Dataset`. For `full` benchmarks, the BSBM `dataset.nt` is loaded into
//! a [`Dataset`] on which [`spareval`] runs directly, while RDF Fusion runs on a
//! [`MemoryQuadStorage`] constructed from the same quads. Differences in the measurements are
//! therefore caused by the query engines and not by the storage layer. The `parse` and `plan`
//! benchmarks use an empty storage/dataset because neither parser nor planner currently depends on
//! dataset contents, avoiding loading the full dataset under Valgrind for every query.
//!
//! # Queries
//!
//! - One instance with a non-empty result of each BSBM Explore query (see
//!   [`BsbmUseCase::queries`]).
//! - Instances of BSBM Explore queries with an empty result, either because a triple pattern has
//!   no match or because the join of the triple patterns is empty (see
//!   [`BsbmUseCase::empty_queries`]).
//! - Synthetic "floor" queries:
//!   - `ASK {}` measures the fixed per-query cost.
//!   - `SELECT ?p ?o { <s> ?p ?o }` is a point lookup for the first subject of the data file.
//!   - `SELECT (COUNT(*) AS ?c) { ?s ?p ?o }` measures the per-row cost.
//!
//! # Zero Copy
//!
//! Currently, the setup favors spareval as it can do zero-copy pointers into the storage. For the
//! in-memory storage we currently have to allocate new Arrow arrays during scanning.
//!
//! [`BsbmUseCase::queries`]: rdf_fusion_bench::benchmarks::bsbm::BsbmUseCase::queries
//! [`BsbmUseCase::empty_queries`]: rdf_fusion_bench::benchmarks::bsbm::BsbmUseCase::empty_queries

#[cfg(unix)]
mod utils;

#[cfg(unix)]
mod bench {
    use crate::utils::load_bsbm_queries;
    use futures::StreamExt;
    use gungraun::library_benchmark;
    use oxrdf::{Dataset, NamedOrBlankNode, Quad};
    use oxrdfio::{RdfFormat, RdfParser};
    use rdf_fusion::encoding::QuadStorageEncodingName;
    use rdf_fusion::execution::RdfFusionContextBuilder;
    use rdf_fusion::execution::results::QueryResults;
    use rdf_fusion::execution::sparql::QueryOptions;
    use rdf_fusion::options::query_options_to_parser;
    use rdf_fusion::sparql_parser::{ParserOptions, parse_query};
    use rdf_fusion::storage::memory::MemoryQuadStorage;
    use rdf_fusion::store::Store;
    use rdf_fusion_bench::benchmarks::BenchmarkName;
    use rdf_fusion_bench::benchmarks::bsbm::{
        BsbmBenchmark, ExploreUseCase, NumProducts,
    };
    use rdf_fusion_bench::environment::RdfFusionBenchContext;
    use spareval::QueryEvaluator;
    use spargebra::{Query, SparqlParser};
    use std::fs::File;
    use std::hint::black_box;
    use std::io::BufReader;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use tokio::runtime::{Builder, Runtime};

    /// Environment variable that enables running the [`spareval`] comparison benchmarks alongside
    /// RDF Fusion.
    const RUN_SPAREVAL_ENV: &str = "RDF_FUSION_BENCH_ENGINE_OVERHEAD_RUN_SPAREVAL";

    /// Returns whether the [`spareval`] comparison benchmarks are enabled via [`RUN_SPAREVAL_ENV`].
    fn run_spareval_enabled() -> bool {
        std::env::var(RUN_SPAREVAL_ENV).is_ok_and(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
    }

    /// Identifies a query benchmarked by `engine_overhead`.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum QueryId {
        Q1,
        Q2,
        Q3,
        Q4,
        Q5,
        Q7,
        Q8,
        Q9,
        Q10,
        Q11,
        Q12,
        Q1EmptyPattern,
        Q1EmptyJoin,
        Q3EmptyPattern,
        Q3EmptyJoin,
        Q4EmptyPattern,
        Q4EmptyJoin,
        Q5EmptyJoin,
        Q10EmptyJoin,
        Ask,
        PointLookup,
        CountAll,
    }

    impl QueryId {
        fn is_empty_query(self) -> bool {
            matches!(
                self,
                Self::Q1EmptyPattern
                    | Self::Q1EmptyJoin
                    | Self::Q3EmptyPattern
                    | Self::Q3EmptyJoin
                    | Self::Q4EmptyPattern
                    | Self::Q4EmptyJoin
                    | Self::Q5EmptyJoin
                    | Self::Q10EmptyJoin
            )
        }

        fn bsbm_name(self) -> Option<&'static str> {
            match self {
                Self::Q1 => Some("Q1"),
                Self::Q2 => Some("Q2"),
                Self::Q3 => Some("Q3"),
                Self::Q4 => Some("Q4"),
                Self::Q5 => Some("Q5"),
                Self::Q7 => Some("Q7"),
                Self::Q8 => Some("Q8"),
                Self::Q9 => Some("Q9"),
                Self::Q10 => Some("Q10"),
                Self::Q11 => Some("Q11"),
                Self::Q12 => Some("Q12"),
                Self::Q1EmptyPattern => Some("Q1 (empty pattern)"),
                Self::Q1EmptyJoin => Some("Q1 (empty join)"),
                Self::Q3EmptyPattern => Some("Q3 (empty pattern)"),
                Self::Q3EmptyJoin => Some("Q3 (empty join)"),
                Self::Q4EmptyPattern => Some("Q4 (empty pattern)"),
                Self::Q4EmptyJoin => Some("Q4 (empty join)"),
                Self::Q5EmptyJoin => Some("Q5 (empty join)"),
                Self::Q10EmptyJoin => Some("Q10 (empty join)"),
                Self::Ask | Self::PointLookup | Self::CountAll => None,
            }
        }
    }

    /// The outcome of a query, used for verifying results in teardown.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Outcome {
        Boolean(bool),
        Solutions(usize),
        Graph(usize),
    }

    struct RdfFusionParseInput {
        store: Store,
        parser_options: ParserOptions,
        query_text: String,
    }

    struct RdfFusionQueryInput {
        query_id: QueryId,
        runtime: Runtime,
        store: Store,
        query_text: String,
    }

    struct SparevalQueryInput {
        query_id: QueryId,
        evaluator: QueryEvaluator,
        dataset: Dataset,
        query_text: String,
    }

    fn data_dir() -> PathBuf {
        let bench_context = RdfFusionBenchContext::new_for_criterion(
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data"),
            QuadStorageEncodingName::PlainTerm,
            1,
        )
        .build();
        let name = BenchmarkName::BsbmExplore {
            num_products: NumProducts::N1_000,
            max_query_count: None,
        };
        bench_context
            .create_benchmark_context(name)
            .unwrap()
            .data_dir()
    }

    fn load_query_text(query_id: QueryId) -> String {
        match query_id {
            QueryId::Ask => "ASK {}".to_owned(),
            QueryId::PointLookup => {
                let first_subject = load_first_subject(&data_dir());
                format!("SELECT ?p ?o {{ {first_subject} ?p ?o }}")
            }
            QueryId::CountAll => "SELECT (COUNT(*) AS ?c) { ?s ?p ?o }".to_owned(),
            _ => {
                let expected_name = query_id.bsbm_name().expect("BSBM query has a name");
                let bench_context = RdfFusionBenchContext::new_for_criterion(
                    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data"),
                    QuadStorageEncodingName::PlainTerm,
                    1,
                )
                .build();
                let name = BenchmarkName::BsbmExplore {
                    num_products: NumProducts::N1_000,
                    max_query_count: None,
                };
                let context = bench_context.create_benchmark_context(name).unwrap();
                let benchmark = BsbmBenchmark::<ExploreUseCase>::try_new(
                    &context,
                    NumProducts::N1_000,
                    None,
                )
                .unwrap();
                let queries = load_bsbm_queries(&benchmark, &context, true).unwrap();
                queries
                    .into_iter()
                    .find_map(|(name, text)| (name == expected_name).then_some(text))
                    .unwrap_or_else(|| panic!("BSBM query {expected_name} not found"))
            }
        }
    }

    /// Reads the subject of the first triple in `dataset.nt`.
    fn load_first_subject(data_dir: &Path) -> NamedOrBlankNode {
        let path = data_dir.join("dataset.nt");
        let file = File::open(&path).unwrap_or_else(|err| {
            panic!(
                "Failed to open {}: {err}. Have you prepared the data (`just bench \
             prepare-benches-tests`)?",
                path.display()
            )
        });
        let first_quad: Quad = RdfParser::from_format(RdfFormat::NTriples)
            .for_reader(BufReader::new(file))
            .next()
            .expect("Dataset must not be empty")
            .unwrap();
        first_quad.subject
    }

    /// Loads `dataset.nt` into a [`Dataset`].
    fn load_dataset(data_dir: &Path) -> Dataset {
        let path = data_dir.join("dataset.nt");
        let file = File::open(&path).unwrap_or_else(|err| {
            panic!(
                "Failed to open {}: {err}. Have you prepared the data (`just bench \
             prepare-benches-tests`)?",
                path.display()
            )
        });

        let mut dataset = Dataset::new();
        for quad in RdfParser::from_format(RdfFormat::NTriples)
            .lenient()
            .for_reader(BufReader::with_capacity(1 << 20, file))
        {
            let quad: Quad = quad.unwrap();
            dataset.insert(&quad);
        }
        assert!(!dataset.is_empty(), "Dataset must not be empty");
        dataset
    }

    fn setup_rdf_fusion_parse(query_id: QueryId) -> RdfFusionParseInput {
        let store = Store::new_in_memory();
        let parser_options = query_options_to_parser(&QueryOptions::default()).build();
        let query_text = load_query_text(query_id);
        RdfFusionParseInput {
            store,
            parser_options,
            query_text,
        }
    }

    fn setup_rdf_fusion_plan(query_id: QueryId) -> RdfFusionQueryInput {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let store = Store::new_in_memory();
        let query_text = load_query_text(query_id);
        RdfFusionQueryInput {
            query_id,
            runtime,
            store,
            query_text,
        }
    }

    fn setup_rdf_fusion_full(query_id: QueryId) -> RdfFusionQueryInput {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let dataset = load_dataset(&data_dir());
        let store = RdfFusionContextBuilder::new()
            .with_storage(Arc::new(MemoryQuadStorage::from_dataset(dataset)))
            .try_into()
            .unwrap();
        let query_text = load_query_text(query_id);
        RdfFusionQueryInput {
            query_id,
            runtime,
            store,
            query_text,
        }
    }

    fn setup_spareval_parse(query_id: QueryId) -> String {
        load_query_text(query_id)
    }

    fn setup_spareval_plan(query_id: QueryId) -> SparevalQueryInput {
        SparevalQueryInput {
            query_id,
            evaluator: QueryEvaluator::new(),
            dataset: Dataset::new(),
            query_text: load_query_text(query_id),
        }
    }

    fn setup_spareval_full(query_id: QueryId) -> SparevalQueryInput {
        SparevalQueryInput {
            query_id,
            evaluator: QueryEvaluator::new(),
            dataset: load_dataset(&data_dir()),
            query_text: load_query_text(query_id),
        }
    }

    fn teardown_rdf_fusion_full((input, outcome): (RdfFusionQueryInput, Outcome)) {
        if input.query_id.is_empty_query() {
            assert_eq!(
                outcome,
                Outcome::Solutions(0),
                "{:?} is expected to have an empty result",
                input.query_id
            );
        }
        drop(input);
    }

    fn teardown_spareval_full((input, outcome): (SparevalQueryInput, Outcome)) {
        if input.query_id.is_empty_query() {
            assert_eq!(
                outcome,
                Outcome::Solutions(0),
                "{:?} is expected to have an empty result",
                input.query_id
            );
        }
        drop(input);
    }

    /// Executes a query with spareval and drains all results.
    fn run_spareval(
        evaluator: &QueryEvaluator,
        dataset: &Dataset,
        query: &Query,
    ) -> Outcome {
        match evaluator.prepare(query).execute(dataset).unwrap() {
            spareval::QueryResults::Boolean(value) => Outcome::Boolean(value),
            spareval::QueryResults::Solutions(solutions) => {
                let mut count = 0;
                for solution in solutions {
                    solution.unwrap();
                    count += 1;
                }
                Outcome::Solutions(count)
            }
            spareval::QueryResults::Graph(triples) => {
                let mut count = 0;
                for triple in triples {
                    triple.unwrap();
                    count += 1;
                }
                Outcome::Graph(count)
            }
        }
    }

    /// Parses and plans a query with RDF Fusion without executing the result stream.
    async fn plan_rdf_fusion(store: &Store, query: &str) {
        let results = store
            .query_opt(query, QueryOptions::default())
            .await
            .unwrap();
        drop(black_box(results));
    }

    /// Executes a query with RDF Fusion and drains all results as solutions/triples.
    async fn run_rdf_fusion(store: &Store, query: &str) -> Outcome {
        match store
            .query_opt(query, QueryOptions::default())
            .await
            .unwrap()
        {
            QueryResults::Boolean(value) => Outcome::Boolean(value),
            QueryResults::Solutions(mut solutions) => {
                let mut count = 0;
                while let Some(solution) = solutions.next().await {
                    solution.unwrap();
                    count += 1;
                }
                Outcome::Solutions(count)
            }
            QueryResults::Graph(mut triples) => {
                let mut count = 0;
                while let Some(triple) = triples.next_ref().await {
                    triple.unwrap();
                    count += 1;
                }
                Outcome::Graph(count)
            }
        }
    }

    #[library_benchmark(setup = setup_rdf_fusion_parse)]
    #[bench::q1(QueryId::Q1)]
    #[bench::q2(QueryId::Q2)]
    #[bench::q3(QueryId::Q3)]
    #[bench::q4(QueryId::Q4)]
    #[bench::q5(QueryId::Q5)]
    #[bench::q7(QueryId::Q7)]
    #[bench::q8(QueryId::Q8)]
    #[bench::q9(QueryId::Q9)]
    #[bench::q10(QueryId::Q10)]
    #[bench::q11(QueryId::Q11)]
    #[bench::q12(QueryId::Q12)]
    #[bench::q1_empty_pattern(QueryId::Q1EmptyPattern)]
    #[bench::q1_empty_join(QueryId::Q1EmptyJoin)]
    #[bench::q3_empty_pattern(QueryId::Q3EmptyPattern)]
    #[bench::q3_empty_join(QueryId::Q3EmptyJoin)]
    #[bench::q4_empty_pattern(QueryId::Q4EmptyPattern)]
    #[bench::q4_empty_join(QueryId::Q4EmptyJoin)]
    #[bench::q5_empty_join(QueryId::Q5EmptyJoin)]
    #[bench::q10_empty_join(QueryId::Q10EmptyJoin)]
    #[bench::ask(QueryId::Ask)]
    #[bench::point_lookup(QueryId::PointLookup)]
    #[bench::count_all(QueryId::CountAll)]
    fn rdf_fusion_parse(input: RdfFusionParseInput) -> RdfFusionParseInput {
        let query = parse_query(
            black_box(&input.store.context().create_view()),
            black_box(&input.query_text),
            black_box(&input.parser_options),
        )
        .unwrap();
        drop(black_box(query));
        input
    }

    #[library_benchmark(setup = setup_rdf_fusion_plan)]
    #[bench::q1(QueryId::Q1)]
    #[bench::q2(QueryId::Q2)]
    #[bench::q3(QueryId::Q3)]
    #[bench::q4(QueryId::Q4)]
    #[bench::q5(QueryId::Q5)]
    #[bench::q7(QueryId::Q7)]
    #[bench::q8(QueryId::Q8)]
    #[bench::q9(QueryId::Q9)]
    #[bench::q10(QueryId::Q10)]
    #[bench::q11(QueryId::Q11)]
    #[bench::q12(QueryId::Q12)]
    #[bench::q1_empty_pattern(QueryId::Q1EmptyPattern)]
    #[bench::q1_empty_join(QueryId::Q1EmptyJoin)]
    #[bench::q3_empty_pattern(QueryId::Q3EmptyPattern)]
    #[bench::q3_empty_join(QueryId::Q3EmptyJoin)]
    #[bench::q4_empty_pattern(QueryId::Q4EmptyPattern)]
    #[bench::q4_empty_join(QueryId::Q4EmptyJoin)]
    #[bench::q5_empty_join(QueryId::Q5EmptyJoin)]
    #[bench::q10_empty_join(QueryId::Q10EmptyJoin)]
    #[bench::ask(QueryId::Ask)]
    #[bench::point_lookup(QueryId::PointLookup)]
    #[bench::count_all(QueryId::CountAll)]
    fn rdf_fusion_plan(input: RdfFusionQueryInput) -> RdfFusionQueryInput {
        input
            .runtime
            .block_on(plan_rdf_fusion(&input.store, black_box(&input.query_text)));
        input
    }

    #[library_benchmark(setup = setup_rdf_fusion_full, teardown = teardown_rdf_fusion_full)]
    #[bench::q1(QueryId::Q1)]
    #[bench::q2(QueryId::Q2)]
    #[bench::q3(QueryId::Q3)]
    #[bench::q4(QueryId::Q4)]
    #[bench::q5(QueryId::Q5)]
    #[bench::q7(QueryId::Q7)]
    #[bench::q8(QueryId::Q8)]
    #[bench::q9(QueryId::Q9)]
    #[bench::q10(QueryId::Q10)]
    #[bench::q11(QueryId::Q11)]
    #[bench::q12(QueryId::Q12)]
    #[bench::q1_empty_pattern(QueryId::Q1EmptyPattern)]
    #[bench::q1_empty_join(QueryId::Q1EmptyJoin)]
    #[bench::q3_empty_pattern(QueryId::Q3EmptyPattern)]
    #[bench::q3_empty_join(QueryId::Q3EmptyJoin)]
    #[bench::q4_empty_pattern(QueryId::Q4EmptyPattern)]
    #[bench::q4_empty_join(QueryId::Q4EmptyJoin)]
    #[bench::q5_empty_join(QueryId::Q5EmptyJoin)]
    #[bench::q10_empty_join(QueryId::Q10EmptyJoin)]
    #[bench::ask(QueryId::Ask)]
    #[bench::point_lookup(QueryId::PointLookup)]
    #[bench::count_all(QueryId::CountAll)]
    fn rdf_fusion_full(input: RdfFusionQueryInput) -> (RdfFusionQueryInput, Outcome) {
        let outcome = input
            .runtime
            .block_on(run_rdf_fusion(&input.store, black_box(&input.query_text)));
        (input, black_box(outcome))
    }

    #[library_benchmark(setup = setup_spareval_parse)]
    #[bench::q1(QueryId::Q1)]
    #[bench::q2(QueryId::Q2)]
    #[bench::q3(QueryId::Q3)]
    #[bench::q4(QueryId::Q4)]
    #[bench::q5(QueryId::Q5)]
    #[bench::q7(QueryId::Q7)]
    #[bench::q8(QueryId::Q8)]
    #[bench::q9(QueryId::Q9)]
    #[bench::q10(QueryId::Q10)]
    #[bench::q11(QueryId::Q11)]
    #[bench::q12(QueryId::Q12)]
    #[bench::q1_empty_pattern(QueryId::Q1EmptyPattern)]
    #[bench::q1_empty_join(QueryId::Q1EmptyJoin)]
    #[bench::q3_empty_pattern(QueryId::Q3EmptyPattern)]
    #[bench::q3_empty_join(QueryId::Q3EmptyJoin)]
    #[bench::q4_empty_pattern(QueryId::Q4EmptyPattern)]
    #[bench::q4_empty_join(QueryId::Q4EmptyJoin)]
    #[bench::q5_empty_join(QueryId::Q5EmptyJoin)]
    #[bench::q10_empty_join(QueryId::Q10EmptyJoin)]
    #[bench::ask(QueryId::Ask)]
    #[bench::point_lookup(QueryId::PointLookup)]
    #[bench::count_all(QueryId::CountAll)]
    fn spareval_parse(query_text: String) -> String {
        let query = SparqlParser::new()
            .parse_query(black_box(&query_text))
            .unwrap();
        drop(black_box(query));
        query_text
    }

    #[library_benchmark(setup = setup_spareval_plan)]
    #[bench::q1(QueryId::Q1)]
    #[bench::q2(QueryId::Q2)]
    #[bench::q3(QueryId::Q3)]
    #[bench::q4(QueryId::Q4)]
    #[bench::q5(QueryId::Q5)]
    #[bench::q7(QueryId::Q7)]
    #[bench::q8(QueryId::Q8)]
    #[bench::q9(QueryId::Q9)]
    #[bench::q10(QueryId::Q10)]
    #[bench::q11(QueryId::Q11)]
    #[bench::q12(QueryId::Q12)]
    #[bench::q1_empty_pattern(QueryId::Q1EmptyPattern)]
    #[bench::q1_empty_join(QueryId::Q1EmptyJoin)]
    #[bench::q3_empty_pattern(QueryId::Q3EmptyPattern)]
    #[bench::q3_empty_join(QueryId::Q3EmptyJoin)]
    #[bench::q4_empty_pattern(QueryId::Q4EmptyPattern)]
    #[bench::q4_empty_join(QueryId::Q4EmptyJoin)]
    #[bench::q5_empty_join(QueryId::Q5EmptyJoin)]
    #[bench::q10_empty_join(QueryId::Q10EmptyJoin)]
    #[bench::ask(QueryId::Ask)]
    #[bench::point_lookup(QueryId::PointLookup)]
    #[bench::count_all(QueryId::CountAll)]
    fn spareval_plan(input: SparevalQueryInput) -> SparevalQueryInput {
        let query = SparqlParser::new()
            .parse_query(black_box(&input.query_text))
            .unwrap();
        let results = input
            .evaluator
            .prepare(&query)
            .execute(&input.dataset)
            .unwrap();
        drop(black_box(results));
        input
    }

    #[library_benchmark(setup = setup_spareval_full, teardown = teardown_spareval_full)]
    #[bench::q1(QueryId::Q1)]
    #[bench::q2(QueryId::Q2)]
    #[bench::q3(QueryId::Q3)]
    #[bench::q4(QueryId::Q4)]
    #[bench::q5(QueryId::Q5)]
    #[bench::q7(QueryId::Q7)]
    #[bench::q8(QueryId::Q8)]
    #[bench::q9(QueryId::Q9)]
    #[bench::q10(QueryId::Q10)]
    #[bench::q11(QueryId::Q11)]
    #[bench::q12(QueryId::Q12)]
    #[bench::q1_empty_pattern(QueryId::Q1EmptyPattern)]
    #[bench::q1_empty_join(QueryId::Q1EmptyJoin)]
    #[bench::q3_empty_pattern(QueryId::Q3EmptyPattern)]
    #[bench::q3_empty_join(QueryId::Q3EmptyJoin)]
    #[bench::q4_empty_pattern(QueryId::Q4EmptyPattern)]
    #[bench::q4_empty_join(QueryId::Q4EmptyJoin)]
    #[bench::q5_empty_join(QueryId::Q5EmptyJoin)]
    #[bench::q10_empty_join(QueryId::Q10EmptyJoin)]
    #[bench::ask(QueryId::Ask)]
    #[bench::point_lookup(QueryId::PointLookup)]
    #[bench::count_all(QueryId::CountAll)]
    fn spareval_full(input: SparevalQueryInput) -> (SparevalQueryInput, Outcome) {
        let query = SparqlParser::new()
            .parse_query(black_box(&input.query_text))
            .unwrap();
        let outcome = run_spareval(&input.evaluator, &input.dataset, &query);
        (input, black_box(outcome))
    }

    mod rdf_fusion_only {
        use super::{rdf_fusion_full, rdf_fusion_parse, rdf_fusion_plan};
        use gungraun::{library_benchmark_group, main};

        library_benchmark_group!(name = parse, benchmarks = [rdf_fusion_parse]);
        library_benchmark_group!(name = plan, benchmarks = [rdf_fusion_plan]);
        library_benchmark_group!(name = full, benchmarks = [rdf_fusion_full]);

        main!(library_benchmark_groups = [parse, plan, full]);

        pub fn run() {
            main();
        }
    }

    mod with_spareval {
        use super::{
            RUN_SPAREVAL_ENV, rdf_fusion_full, rdf_fusion_parse, rdf_fusion_plan,
            spareval_full, spareval_parse, spareval_plan,
        };
        use gungraun::{LibraryBenchmarkConfig, library_benchmark_group, main};

        library_benchmark_group!(
            name = parse,
            compare_by_id = true,
            benchmarks = [rdf_fusion_parse, spareval_parse]
        );
        library_benchmark_group!(
            name = plan,
            compare_by_id = true,
            benchmarks = [rdf_fusion_plan, spareval_plan]
        );
        library_benchmark_group!(
            name = full,
            compare_by_id = true,
            benchmarks = [rdf_fusion_full, spareval_full]
        );

        // Propagate the env var into Valgrind child processes (gungraun clears env by default)
        // so that child processes dispatch to the same benchmark group table.
        main!(
            config = LibraryBenchmarkConfig::default().env(RUN_SPAREVAL_ENV, "1"),
            library_benchmark_groups = [parse, plan, full]
        );

        pub fn run() {
            main();
        }
    }

    pub fn run() {
        if run_spareval_enabled() {
            with_spareval::run();
        } else {
            rdf_fusion_only::run();
        }
    }
}

#[cfg(unix)]
fn main() {
    bench::run();
}

#[cfg(not(unix))]
fn main() {
    eprintln!(
        "The engine_overhead benchmark uses gungraun (Valgrind/perf) and is only supported on \
         Unix targets."
    );
}
