//! Evaluates the cost-based join optimizer for BGPs.
//!
//! - `compare` executes the queries of a benchmark with and without the optimizer and reports the
//!   planning and execution times. Both variants use the same storage and are executed alternately.
//! - `q-error` compares the estimated with the actual cardinalities for all connected subsets of
//!   the BGPs in the queries of a benchmark.
//! - `workload` executes a large set of queries with a timeout, with and without the optimizer, for
//!   several ways of passing the keys of a hash join to the scans. Prints tab-separated values.
//! - `load` loads the data of a benchmark with and without collecting statistics and reports the
//!   duration and the size of the files.
//!
//! Execute the example from the `bench` directory after preparing the data.

use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use datafusion::common::config::ConfigOptions;
use datafusion::common::instant::Instant;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::logical_expr::utils::expr_to_columns;
use datafusion::logical_expr::{Extension, LogicalPlan};
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use futures::StreamExt;
use rdf_fusion::common::config::{RdfFusionOptions, RdfFusionSessionConfigExt};
use rdf_fusion::common::sparql::{QueryVariant, RdfFusionQuery};
use rdf_fusion::common::{NamedNodePattern, TermPattern};
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion::execution::{RdfFusionContext, RdfFusionContextBuilder};
use rdf_fusion::logical::bgp::BgpNode;
use rdf_fusion::logical::quad_pattern::QuadPatternNode;
use rdf_fusion::pyhsical::bgp::cardinality::{
    CardinalityEstimator, HashedQuadPattern, ScanRows,
};
use rdf_fusion::store::Store;
use rdf_fusion_bench::benchmarks::bsbm::{
    BsbmBenchmark, BusinessIntelligenceUseCase, ExploreUseCase, NumProducts,
};
use rdf_fusion_bench::benchmarks::ontology::OntologyExplorationBenchmark;
use rdf_fusion_bench::benchmarks::skewed::SkewedBenchmark;
use rdf_fusion_bench::benchmarks::{Benchmark, BenchmarkName};
use rdf_fusion_bench::environment::RdfFusionBenchContext;
use rdf_fusion_bench::{BenchQuadStorageTypeArg, QuadStorageLocationArg};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

#[global_allocator]
static ALLOC: snmalloc_rs::SnMalloc = snmalloc_rs::SnMalloc;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Command,
    #[arg(long, value_enum)]
    benchmark: BenchmarkArg,
    /// Only considers queries whose name contains this value.
    #[arg(long, default_value = "")]
    filter: String,
    /// Executes the queries (`*.rq`) in this directory on the data of the benchmark instead.
    #[arg(long)]
    queries: Option<PathBuf>,
    /// Loads this N-Triples file instead of the data of the benchmark. Requires `--queries`.
    #[arg(long, requires = "queries")]
    dataset: Option<PathBuf>,
    #[arg(long, default_value_t = 4)]
    partitions: usize,
    #[arg(long, default_value = "1000")]
    num_products: NumProducts,
}

#[derive(Subcommand)]
enum Command {
    Workload {
        #[arg(long, value_enum, default_value = "delta")]
        storage: StorageArg,
        /// The number of executions per query and variant, after a warm-up.
        #[arg(long, default_value_t = 3)]
        repetitions: usize,
        #[arg(long, default_value_t = 10)]
        timeout_seconds: u64,
        /// The memory limit for a query in GiB.
        #[arg(long, default_value_t = 6)]
        memory_limit: usize,
    },
    Load {
        #[arg(long, value_enum, default_value = "delta")]
        storage: StorageArg,
        /// The number of loads per variant.
        #[arg(long, default_value_t = 5)]
        repetitions: usize,
    },
    Compare {
        #[arg(long, value_enum, default_value = "delta")]
        storage: StorageArg,
        /// The number of executions per query and variant.
        #[arg(long, default_value_t = 11)]
        repetitions: usize,
        /// Prints the plans that differ with their metrics.
        #[arg(long)]
        plans: bool,
    },
    QError {
        /// The maximum number of patterns in a subset. The entire BGP is always evaluated.
        #[arg(long, default_value_t = 4)]
        max_patterns: usize,
        /// Subsets with more results are skipped.
        #[arg(long, default_value_t = 3_000_000)]
        max_rows: usize,
        /// Prints all estimates with a larger error.
        #[arg(long, default_value_t = 10.0)]
        print_above: f64,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum BenchmarkArg {
    BsbmExplore,
    BsbmBi,
    Ontology,
    Skewed,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum StorageArg {
    /// Delta Lake with object ids.
    Delta,
    /// Parquet with strings.
    Parquet,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let storage = match &args.command {
        Command::Compare { storage, .. }
        | Command::Load { storage, .. }
        | Command::Workload { storage, .. } => *storage,
        Command::QError { .. } => StorageArg::Parquet,
    };
    let (storage_type, encoding) = match storage {
        StorageArg::Delta => (
            BenchQuadStorageTypeArg::DeltaQuads,
            QuadStorageEncodingName::ObjectId,
        ),
        StorageArg::Parquet => (
            BenchQuadStorageTypeArg::Parquet,
            QuadStorageEncodingName::String,
        ),
    };
    // The local dictionaries are only useful for this run.
    let work_dir = tempfile::tempdir()?;
    let create_context = |quad_statistics: bool| {
        RdfFusionBenchContext::new_for_criterion(
            PathBuf::from("./data"),
            encoding,
            args.partitions,
        )
        .with_storage_type(storage_type)
        .with_storage_location(QuadStorageLocationArg::OnDisk)
        .with_configure_engine(|mut config| {
            let mut options: RdfFusionOptions = config.rdf_fusion_options_or_default();
            options.storage.parquet.quad_statistics = quad_statistics;
            options.local.work_dir = Some(work_dir.path().to_string_lossy().into_owned());
            config.options_mut().extensions.insert(options);
            config
        })
        .build()
    };
    if let Command::Load { repetitions, .. } = &args.command {
        return Box::pin(load(create_context, work_dir.path(), &args, *repetitions))
            .await;
    }

    let context = create_context(true);
    let (store, mut queries) = prepare(&context, &args).await?;
    if let Some(directory) = &args.queries {
        queries = read_queries(directory).await?;
    }
    queries.retain(|(name, _)| name.contains(&args.filter));
    match args.command {
        Command::Load { .. } => unreachable!("Handled above"),
        Command::Workload {
            repetitions,
            timeout_seconds,
            memory_limit,
            ..
        } => {
            let timeout = Duration::from_secs(timeout_seconds);
            Box::pin(workload(
                &store,
                &queries,
                repetitions,
                timeout,
                memory_limit << 30,
            ))
            .await?
        }
        Command::Compare {
            repetitions, plans, ..
        } => Box::pin(compare(&store, &queries, repetitions, plans)).await?,
        Command::QError {
            max_patterns,
            max_rows,
            print_above,
        } => {
            Box::pin(q_error(
                &store,
                &queries,
                max_patterns,
                max_rows,
                print_above,
            ))
            .await?
        }
    }
    tokio::fs::remove_dir_all(context.databases_dir()).await?;
    Ok(())
}

async fn read_queries(directory: &Path) -> anyhow::Result<Vec<(String, String)>> {
    let mut queries = Vec::new();
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "rq")
            && let Some(name) = path.file_stem()
        {
            let name = name.to_string_lossy().into_owned();
            queries.push((name, tokio::fs::read_to_string(&path).await?));
        }
    }
    queries.sort();
    Ok(queries)
}

async fn load(
    create_context: impl Fn(bool) -> RdfFusionBenchContext,
    work_dir: &Path,
    args: &Args,
    repetitions: usize,
) -> anyhow::Result<()> {
    let mut durations = [vec![], vec![]];
    let mut sizes = [0; 2];
    // The first load warms up the caches of the operating system.
    for repetition in 0..=repetitions {
        for offset in 0..2 {
            let variant = (repetition + offset) % 2;
            let context = create_context(variant == 1);
            let start = Instant::now();
            let _ = prepare(&context, args).await?;
            if repetition > 0 {
                durations[variant].push(start.elapsed().as_secs_f64() * 1e3);
            }
            sizes[variant] = parquet_size(context.databases_dir())?;
            tokio::fs::remove_dir_all(context.databases_dir()).await?;
            tokio::fs::remove_dir_all(work_dir).await?;
            tokio::fs::create_dir(work_dir).await?;
        }
    }
    println!("| Statistics | Load time (ms) | Size of quad tables (bytes) |");
    println!("| --- | ---: | ---: |");
    for ((name, durations), size) in ["off", "on"].iter().zip(durations).zip(sizes) {
        println!("| {name} | {} | {size} |", Summary::new(durations));
    }
    Ok(())
}

/// Returns the size of all Parquet files of quad tables in the directory.
fn parquet_size(path: &Path) -> anyhow::Result<u64> {
    let mut size = 0;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            size += parquet_size(&path)?;
        } else if path.extension().is_some_and(|e| e == "parquet")
            && ["quad-tables", "dataset"]
                .iter()
                .any(|name| path.components().any(|c| c.as_os_str() == *name))
        {
            size += entry.metadata()?.len();
        }
    }
    Ok(size)
}

async fn prepare(
    context: &RdfFusionBenchContext,
    args: &Args,
) -> anyhow::Result<(Store, Vec<(String, String)>)> {
    let num_products = args.num_products;
    let max_query_count = None;
    if let Some(dataset) = &args.dataset {
        let ctx = context.create_benchmark_context(BenchmarkName::Skewed)?;
        let dataset = dataset.canonicalize()?;
        let store = ctx.prepare_store_from_ntriples(&dataset, false).await?;
        return Ok((store, vec![]));
    }
    let to_owned = |(name, text): (&str, &str)| (name.to_owned(), text.to_owned());
    Ok(match args.benchmark {
        BenchmarkArg::BsbmExplore => {
            let ctx = context.create_benchmark_context(BenchmarkName::BsbmExplore {
                num_products,
                max_query_count,
            })?;
            let benchmark =
                BsbmBenchmark::<ExploreUseCase>::try_new(&ctx, num_products, None)?;
            let mut queries = benchmark.queries(&ctx)?;
            queries.extend(benchmark.empty_queries(&ctx).unwrap_or_default());
            (benchmark.prepare_store(&ctx, false).await?, queries)
        }
        BenchmarkArg::BsbmBi => {
            let ctx = context.create_benchmark_context(
                BenchmarkName::BsbmBusinessIntelligence {
                    num_products,
                    max_query_count,
                },
            )?;
            let benchmark = BsbmBenchmark::<BusinessIntelligenceUseCase>::try_new(
                &ctx,
                num_products,
                None,
            )?;
            let queries = benchmark.queries(&ctx)?;
            (benchmark.prepare_store(&ctx, false).await?, queries)
        }
        BenchmarkArg::Ontology => {
            let ctx =
                context.create_benchmark_context(BenchmarkName::OntologyExploration)?;
            let benchmark = OntologyExplorationBenchmark::new(&ctx);
            let queries = OntologyExplorationBenchmark::queries()
                .map(to_owned)
                .collect();
            (benchmark.prepare_store(&ctx, false).await?, queries)
        }
        BenchmarkArg::Skewed => {
            let ctx = context.create_benchmark_context(BenchmarkName::Skewed)?;
            let benchmark = SkewedBenchmark::new(&ctx);
            let queries = SkewedBenchmark::queries().map(to_owned).collect();
            (benchmark.prepare_store(&ctx, false).await?, queries)
        }
    })
}

/// Creates a store that shares the storage and the caches of `store`.
fn with_optimizer(store: &Store, enabled: bool) -> anyhow::Result<Store> {
    let runtime_env = store.context().session_context().runtime_env();
    with_config(store, enabled, runtime_env, |_| {})
}

/// Creates a store that shares the storage of `store` but has another configuration.
fn with_config(
    store: &Store,
    join_optimizer: bool,
    runtime_env: Arc<RuntimeEnv>,
    configure: impl Fn(&mut ConfigOptions),
) -> anyhow::Result<Store> {
    let context = store.context();
    let session = context.session_context();
    let mut config = session.copied_config();
    let mut options: RdfFusionOptions = config.rdf_fusion_options_or_default();
    options.execution.join_optimizer = join_optimizer;
    config.options_mut().extensions.insert(options);
    configure(config.options_mut());
    let context = RdfFusionContextBuilder::new()
        .with_storage(Arc::clone(context.storage()))
        .with_session_config(Some(config))
        .with_runtime_env(Some(runtime_env))
        .build()?;
    Ok(Store::new(context))
}

struct Execution {
    planning_ms: f64,
    execution_ms: f64,
    num_results: usize,
    /// The number of rows that are produced by scans and joins.
    scanned_rows: usize,
    joined_rows: usize,
    plan: Arc<dyn ExecutionPlan>,
}

async fn execute(store: &Store, query: &str) -> anyhow::Result<Execution> {
    let start = Instant::now();
    let (results, explanation) = store
        .explain_query_opt(query, QueryOptions::default())
        .await?;
    let planning_ms = start.elapsed().as_secs_f64() * 1e3;
    let start = Instant::now();
    let num_results = count(results, usize::MAX).await?.context("No limit")?;
    let execution_ms = start.elapsed().as_secs_f64() * 1e3;
    Ok(Execution {
        planning_ms,
        execution_ms,
        num_results,
        scanned_rows: output_rows(&explanation.execution_plan, "ScanExec"),
        joined_rows: output_rows(&explanation.execution_plan, "JoinExec"),
        plan: explanation.execution_plan,
    })
}

/// Describes the structure of the joins and the pattern of each scan. In contrast to the entire plan,
/// it does not contain values that are only known during the execution (e.g., dynamic filters).
fn join_order(plan: &Arc<dyn ExecutionPlan>) -> String {
    let children = plan.children().into_iter().map(join_order);
    let children = children.collect::<Vec<_>>().join(", ");
    if plan.name().ends_with("JoinExec") {
        return format!("({children})");
    }
    let description = displayable(plan.as_ref()).one_line().to_string();
    match description.split_once("triple_pattern=[") {
        Some((_, pattern)) => pattern.split(']').next().unwrap_or_default().to_owned(),
        None => children,
    }
}

/// Sums the number of rows of all operators whose name ends with `suffix`.
fn output_rows(plan: &Arc<dyn ExecutionPlan>, suffix: &str) -> usize {
    let own = match plan.name().ends_with(suffix) {
        true => plan.metrics().and_then(|m| m.output_rows()).unwrap_or(0),
        false => 0,
    };
    own + plan
        .children()
        .into_iter()
        .map(|child| output_rows(child, suffix))
        .sum::<usize>()
}

/// Returns the number of results, or [`None`] if there are more than `max_rows`.
async fn count(results: QueryResults, max_rows: usize) -> anyhow::Result<Option<usize>> {
    let mut count = 0;
    match results {
        QueryResults::Boolean(_) => count = 1,
        QueryResults::Solutions(solutions) => {
            let mut batches = solutions.into_record_batch_stream()?;
            while let Some(batch) = batches.next().await {
                count += batch?.num_rows();
                if count > max_rows {
                    return Ok(None);
                }
            }
        }
        QueryResults::Graph(mut triples) => {
            while let Some(triple) = triples.next().await {
                triple?;
                count += 1;
            }
        }
    }
    Ok(Some(count))
}

async fn compare(
    store: &Store,
    queries: &[(String, String)],
    repetitions: usize,
    print_plans: bool,
) -> anyhow::Result<()> {
    let stores = [with_optimizer(store, false)?, with_optimizer(store, true)?];
    println!(
        "| Query | Results | Planning off (ms) | Planning on (ms) | Execution off (ms) | Execution on (ms) | Total on/off | Scanned rows off/on | Joined rows off/on | Changed |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |");
    let mut totals = [0.0; 2];
    for (name, query) in queries {
        let mut planning = [vec![], vec![]];
        let mut execution = [vec![], vec![]];
        let mut last = [None, None];
        // The first execution fills the caches.
        for repetition in 0..=repetitions {
            for offset in 0..2 {
                // Alternate the order, such that no variant benefits from the previous one.
                let variant = (repetition + offset) % 2;
                let result = Box::pin(execute(&stores[variant], query)).await?;
                if repetition > 0 {
                    planning[variant].push(result.planning_ms);
                    execution[variant].push(result.execution_ms);
                }
                last[variant] = Some(result);
            }
        }
        let [Some(off), Some(on)] = &last else {
            unreachable!("Both variants have been executed")
        };
        anyhow::ensure!(
            off.num_results == on.num_results || query.contains("LIMIT"),
            "{name} returns {} results without and {} results with the optimizer",
            off.num_results,
            on.num_results
        );

        let planning = planning.map(Summary::new);
        let execution = execution.map(Summary::new);
        let total = |i: usize| planning[i].median + execution[i].median;
        totals[0] += total(0);
        totals[1] += total(1);
        let is_changed = join_order(&off.plan) != join_order(&on.plan);
        println!(
            "| {name} | {} | {} | {} | {} | {} | {:.2} | {}/{} | {}/{} | {} |",
            on.num_results,
            planning[0],
            planning[1],
            execution[0],
            execution[1],
            total(1) / total(0),
            off.scanned_rows,
            on.scanned_rows,
            off.joined_rows,
            on.joined_rows,
            if is_changed { "yes" } else { "" }
        );
        if print_plans && is_changed {
            for (name, plan) in [("Off", &off.plan), ("On", &on.plan)] {
                let plan = DisplayableExecutionPlan::with_metrics(plan.as_ref());
                println!("\n{name}:\n{}", plan.indent(false));
            }
        }
    }
    println!(
        "\nTotal: off {:.1} ms, on {:.1} ms (sum of medians)",
        totals[0], totals[1]
    );
    Ok(())
}

/// How the keys of a hash join are passed to the scans on the probe side.
#[derive(Clone, Copy, Debug)]
enum KeyPassing {
    /// The default of the engine (lists for up to 150 keys).
    Default,
    /// Lists are not checked against the Bloom filters of the files.
    NoBloomFilters,
    /// Only the bounds and the hash table are passed.
    NoLists,
}

/// Executes each query with all variants and prints the median time or the reason of the failure.
async fn workload(
    store: &Store,
    queries: &[(String, String)],
    repetitions: usize,
    timeout: Duration,
    memory_limit: usize,
) -> anyhow::Result<()> {
    let runtime_env = store.context().session_context().runtime_env();
    let runtime_env = RuntimeEnvBuilder::from_runtime_env(&runtime_env)
        .with_memory_limit(memory_limit, 1.0)
        .build_arc()?;
    let mut variants = Vec::new();
    for keys in [
        KeyPassing::Default,
        KeyPassing::NoBloomFilters,
        KeyPassing::NoLists,
    ] {
        for join_optimizer in [false, true] {
            let configure = |options: &mut ConfigOptions| match keys {
                KeyPassing::Default => {}
                KeyPassing::NoBloomFilters => {
                    options.execution.parquet.bloom_filter_on_read = false;
                }
                KeyPassing::NoLists => {
                    options
                        .optimizer
                        .hash_join_inlist_pushdown_max_distinct_values = 0;
                }
            };
            let runtime_env = Arc::clone(&runtime_env);
            let store = with_config(store, join_optimizer, runtime_env, configure)?;
            let optimizer = if join_optimizer { "on" } else { "off" };
            variants.push((format!("{keys:?}/{optimizer}"), store));
        }
    }

    println!("query\tvariant\tstatus\tresults\tplanning\ttotal\tscanned\tjoined\torder");
    for (name, query) in queries {
        let mut times = vec![(vec![], vec![]); variants.len()];
        let mut last = Vec::new();
        for (_, store) in &variants {
            let execution = tokio::time::timeout(timeout, execute(store, query));
            last.push(match Box::pin(execution).await {
                Ok(Ok(execution)) => Ok(execution),
                Ok(Err(error)) => Err(format!("error: {error}")),
                Err(_) => Err("timeout".to_owned()),
            });
        }
        for repetition in 0..repetitions {
            for offset in 0..variants.len() {
                let variant = (repetition + offset) % variants.len();
                if last[variant].is_err() {
                    continue;
                }
                let execution = Box::pin(execute(&variants[variant].1, query)).await;
                match execution {
                    Ok(execution) => {
                        let total = execution.planning_ms + execution.execution_ms;
                        times[variant].0.push(execution.planning_ms);
                        times[variant].1.push(total);
                    }
                    Err(error) => last[variant] = Err(format!("error: {error}")),
                }
            }
        }
        for (((variant, _), last), (planning, total)) in
            variants.iter().zip(last).zip(times)
        {
            match last {
                Ok(last) => {
                    let mut hasher = DefaultHasher::new();
                    join_order(&last.plan).hash(&mut hasher);
                    println!(
                        "{name}\t{variant}\tok\t{}\t{:.3}\t{:.3}\t{}\t{}\t{:x}",
                        last.num_results,
                        Summary::new(planning).median,
                        Summary::new(total).median,
                        last.scanned_rows,
                        last.joined_rows,
                        hasher.finish()
                    );
                }
                Err(status) => {
                    let status = status.replace(['\n', '\t'], " ");
                    println!("{name}\t{variant}\t{status}\t\t\t\t\t\t");
                }
            }
        }
    }
    Ok(())
}

/// The median and the interquartile range.
struct Summary {
    median: f64,
    lower: f64,
    upper: f64,
}

impl Summary {
    fn new(mut values: Vec<f64>) -> Self {
        values.sort_by(f64::total_cmp);
        let at =
            |share: f64| values[((values.len() - 1) as f64 * share).round() as usize];
        Self {
            median: at(0.5),
            lower: at(0.25),
            upper: at(0.75),
        }
    }
}

impl std::fmt::Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:.2} ({:.2}–{:.2})",
            self.median, self.lower, self.upper
        )
    }
}

/// Compares the estimates with the actual cardinalities.
async fn q_error(
    store: &Store,
    queries: &[(String, String)],
    max_patterns: usize,
    max_rows: usize,
    print_above: f64,
) -> anyhow::Result<()> {
    let store = with_optimizer(store, true)?;
    let context = store.context();
    let state = context.session_context().state();
    let snapshot = context.storage().snapshot().await?;
    let statistics = snapshot
        .statistics(&state)
        .await?
        .context("The storage has no statistics")?;
    let characteristic_sets = CharacteristicSets::load(&store).await?;
    println!(
        "Characteristic sets: {}, statistics: {} bytes",
        characteristic_sets.sets.len(),
        statistics.to_bytes(usize::MAX).map_or(0, |b| b.len())
    );

    let mut seen = HashSet::new();
    let mut errors = BTreeMap::<String, Vec<f64>>::new();
    let mut star_errors = [vec![], vec![]];
    let mut skipped = 0;
    for (name, query) in queries {
        let (_, explanation) = store
            .explain_query_opt(query, QueryOptions::default())
            .await?;
        for bgp in find_bgps(&explanation.optimized_logical_plan)? {
            for subset in connected_subsets(&bgp, max_patterns) {
                let subset = subset
                    .iter()
                    .map(|idx| &bgp.patterns[*idx])
                    .collect::<Vec<_>>();
                let nodes = subset
                    .iter()
                    .filter_map(|p| quad_pattern_node(p))
                    .collect::<Vec<_>>();
                let columns = subset
                    .iter()
                    .flat_map(|p| p.schema().fields().iter().map(|f| f.name().clone()))
                    .collect::<HashSet<_>>();
                let filters = bgp
                    .filters
                    .iter()
                    .filter(|filter| {
                        let mut used = HashSet::new();
                        expr_to_columns(filter, &mut used).is_ok()
                            && used.iter().all(|c| columns.contains(&c.name))
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                let key = format!("{subset:?} {filters:?}");
                if nodes.len() != subset.len() || !seen.insert(key) {
                    continue;
                }

                let mut hashed = Vec::new();
                for node in &nodes {
                    hashed.push(
                        HashedQuadPattern::try_new(
                            node.quad_pattern(),
                            node.storage_encoding(),
                        )
                        .await?,
                    );
                }
                let scan_rows = vec![ScanRows::Unknown; nodes.len()];
                let mut estimator =
                    CardinalityEstimator::new(&statistics, &hashed, &scan_rows, &[]);
                for filter in &filters {
                    estimator.add_filter(filter);
                }
                let estimate = estimator.join_rows((1 << nodes.len()) - 1);

                let node = BgpNode::try_new(
                    subset.into_iter().cloned().collect(),
                    filters.clone(),
                    None,
                    vec![],
                )?;
                let Some(actual) = Box::pin(count_rows(context, node, max_rows)).await?
                else {
                    skipped += 1;
                    continue;
                };

                let q = q(estimate, actual);
                let shape = shape(&nodes, !filters.is_empty());
                if shape == "star" {
                    let by_sets = characteristic_sets.estimate(&nodes, &estimator);
                    star_errors[0].push(q);
                    star_errors[1].push(self::q(by_sets, actual));
                }
                if q > print_above {
                    let patterns = nodes
                        .iter()
                        .map(|n| n.quad_pattern().triple_pattern.to_string())
                        .collect::<Vec<_>>();
                    println!(
                        "{name} ({shape}): estimate={estimate:.1}, actual={actual}, q={q:.1}: {} {filters:?}",
                        patterns.join(" . ")
                    );
                }
                errors.entry(shape.clone()).or_default().push(q);
                errors.entry("all".to_owned()).or_default().push(q);
            }
        }
    }

    println!("\n| Shape | Count | Median | p90 | p95 | Max |");
    println!("| --- | ---: | ---: | ---: | ---: | ---: |");
    for (shape, errors) in errors {
        print_errors(&shape, errors);
    }
    let [sketches, sets] = star_errors;
    if !sketches.is_empty() {
        print_errors("star (this estimator)", sketches);
        print_errors("star (characteristic sets)", sets);
    }
    println!("\nSkipped {skipped} subsets with more than {max_rows} rows");
    Ok(())
}

fn q(estimate: f64, actual: usize) -> f64 {
    let (estimate, actual) = (estimate.max(1.0), (actual as f64).max(1.0));
    (estimate / actual).max(actual / estimate)
}

fn print_errors(shape: &str, mut errors: Vec<f64>) {
    errors.sort_by(f64::total_cmp);
    let at = |share: f64| errors[((errors.len() - 1) as f64 * share).round() as usize];
    println!(
        "| {shape} | {} | {:.2} | {:.2} | {:.2} | {:.2} |",
        errors.len(),
        at(0.5),
        at(0.9),
        at(0.95),
        at(1.0)
    );
}

async fn count_rows(
    context: &RdfFusionContext,
    node: BgpNode,
    max_rows: usize,
) -> anyhow::Result<Option<usize>> {
    let plan = LogicalPlan::Extension(Extension {
        node: Arc::new(node),
    });
    let query = RdfFusionQuery::new(plan, QueryVariant::Select);
    let (results, _) = context
        .execute_query(&query, QueryOptions::default())
        .await?;
    count(results, max_rows).await
}

fn quad_pattern_node(plan: &LogicalPlan) -> Option<&QuadPatternNode> {
    match plan {
        LogicalPlan::Extension(extension) => extension.node.as_any().downcast_ref(),
        _ => None,
    }
}

fn find_bgps(plan: &LogicalPlan) -> anyhow::Result<Vec<BgpNode>> {
    let mut result = Vec::new();
    plan.apply_with_subqueries(|plan| {
        if let LogicalPlan::Extension(extension) = plan
            && let Some(bgp) = extension.node.as_any().downcast_ref::<BgpNode>()
        {
            result.push(BgpNode::try_new(
                bgp.patterns.clone(),
                bgp.filters.clone(),
                None,
                vec![],
            )?);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(result)
}

/// Returns the subsets of the patterns that are connected by common variables.
fn connected_subsets(bgp: &BgpNode, max_patterns: usize) -> Vec<Vec<usize>> {
    let columns = bgp
        .patterns
        .iter()
        .map(|p| {
            let fields = p.schema().fields().iter();
            fields.map(|f| f.name().clone()).collect::<HashSet<_>>()
        })
        .collect::<Vec<_>>();
    let mut level = (0..columns.len())
        .map(|idx| BTreeSet::from([idx]))
        .collect::<BTreeSet<_>>();
    let mut result = Vec::new();
    for _ in 0..max_patterns.min(columns.len()) {
        result.extend(level.iter().map(|s| s.iter().copied().collect::<Vec<_>>()));
        level = level
            .iter()
            .flat_map(|subset| {
                let columns = &columns;
                (0..columns.len()).filter_map(move |idx| {
                    let is_connected = !subset.contains(&idx)
                        && subset
                            .iter()
                            .any(|i| !columns[*i].is_disjoint(&columns[idx]));
                    is_connected.then(|| {
                        let mut subset = subset.clone();
                        subset.insert(idx);
                        subset
                    })
                })
            })
            .collect();
    }
    if columns.len() > max_patterns {
        result.push((0..columns.len()).collect());
    }
    result
}

/// Classifies a set of patterns.
fn shape(nodes: &[&QuadPatternNode], has_filter: bool) -> String {
    let shape = if nodes.len() == 1 {
        "single"
    } else if star_subject(nodes).is_some() {
        "star"
    } else {
        let mut occurrences = HashMap::<String, usize>::new();
        for node in nodes {
            for (_, name) in node.quad_pattern().compute_projected_components() {
                *occurrences.entry(name).or_default() += 1;
            }
        }
        if nodes.len() > 2 && occurrences.values().all(|count| *count <= 2) {
            "chain"
        } else if nodes.len() == 2 {
            "pair"
        } else {
            "mixed"
        }
    };
    match has_filter {
        true => format!("{shape} with filter"),
        false => shape.to_owned(),
    }
}

/// Returns the common subject if all patterns are only connected by it.
fn star_subject(nodes: &[&QuadPatternNode]) -> Option<String> {
    let subject = nodes[0].quad_pattern().triple_pattern.subject.clone();
    let TermPattern::Variable(variable) = &subject else {
        return None;
    };
    let mut objects = HashSet::new();
    let is_star = nodes.iter().all(|node| {
        let triple = &node.quad_pattern().triple_pattern;
        let is_bound = matches!(triple.predicate, NamedNodePattern::NamedNode(_));
        let is_free_object = match &triple.object {
            TermPattern::Variable(object) => objects.insert(object.clone()),
            TermPattern::BlankNode(_) => false,
            _ => true,
        };
        triple.subject == subject && is_bound && is_free_object
    });
    is_star.then(|| variable.as_str().to_owned())
}

/// The exact characteristic sets of the data: the number of subjects, and the number of quads of
/// each predicate, for each distinct set of predicates.
struct CharacteristicSets {
    sets: HashMap<BTreeSet<String>, (f64, HashMap<String, f64>)>,
}

impl CharacteristicSets {
    async fn load(store: &Store) -> anyhow::Result<Self> {
        let mut quads = store.stream().await?;
        let mut subjects = HashMap::<String, HashMap<String, f64>>::new();
        while let Some(quad) = quads.next().await {
            let quad = quad?;
            *subjects
                .entry(quad.subject.to_string())
                .or_default()
                .entry(quad.predicate.to_string())
                .or_default() += 1.0;
        }
        let mut sets = HashMap::<_, (f64, HashMap<String, f64>)>::new();
        for predicates in subjects.into_values() {
            let set = sets
                .entry(predicates.keys().cloned().collect())
                .or_default();
            set.0 += 1.0;
            for (predicate, count) in predicates {
                *set.1.entry(predicate).or_default() += count;
            }
        }
        Ok(Self { sets })
    }

    /// Estimates a star like Neumann and Moerkotte (2011). The selectivity of bound objects is
    /// independent of the characteristic set.
    fn estimate(
        &self,
        nodes: &[&QuadPatternNode],
        estimator: &CardinalityEstimator<'_>,
    ) -> f64 {
        let predicates = nodes
            .iter()
            .map(|node| node.quad_pattern().triple_pattern.predicate.to_string())
            .collect::<Vec<_>>();
        let mut selectivity = 1.0;
        for (idx, node) in nodes.iter().enumerate() {
            let object = &node.quad_pattern().triple_pattern.object;
            if !matches!(object, TermPattern::Variable(_)) {
                let quads: f64 = self
                    .sets
                    .values()
                    .filter_map(|(_, counts)| counts.get(&predicates[idx]))
                    .sum();
                selectivity *= estimator.pattern_rows(idx) / quads.max(1.0);
            }
        }
        let mut rows = 0.0;
        for (set, (subjects, counts)) in &self.sets {
            if predicates.iter().all(|p| set.contains(p)) {
                rows += predicates
                    .iter()
                    .fold(*subjects, |rows, p| rows * counts[p] / subjects);
            }
        }
        rows * selectivity
    }
}
