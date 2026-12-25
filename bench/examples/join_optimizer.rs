//! Evaluates the cost-based join optimizer for BGPs.
//!
//! - `compare` executes the queries of a benchmark with and without the optimizer and reports the
//!   planning and execution times. Both variants use the same storage and are executed alternately.
//! - `distinct-values` compares the estimated with the actual number of distinct objects for each
//!   predicate of the data.
//! - `workload` executes a large set of queries with a timeout, with and without the optimizer, for
//!   several ways of passing the keys of a hash join to the scans. Prints tab-separated values.
//!
//! With `--increments`, the data is loaded in multiple steps, and the storage is optimized after each
//! of them. Hence, its quad tables consist of the files that the compaction leaves.
//!
//! Execute the example from the `bench` directory after preparing the data.

use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use datafusion::common::config::ConfigOptions;
use datafusion::common::instant::Instant;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{
    ExecutionPlan, StatisticsArgs, StatisticsContext, displayable,
};
use futures::StreamExt;
use rdf_fusion::common::config::{RdfFusionOptions, RdfFusionSessionConfigExt};
use rdf_fusion::common::{RdfFormat, Term};
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion::storage::rdf_files::RdfFileScanOptions;
use rdf_fusion::store::Store;
use rdf_fusion_bench::benchmarks::bsbm::{
    BsbmBenchmark, BusinessIntelligenceUseCase, ExploreUseCase, NumProducts,
};
use rdf_fusion_bench::benchmarks::ontology::OntologyExplorationBenchmark;
use rdf_fusion_bench::benchmarks::skewed::SkewedBenchmark;
use rdf_fusion_bench::benchmarks::{Benchmark, BenchmarkName};
use rdf_fusion_bench::environment::{BenchmarkContext, RdfFusionBenchContext};
use rdf_fusion_bench::{BenchQuadStorageTypeArg, QuadStorageLocationArg};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use url::Url;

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
    /// Loads this N-Triples file instead of the data of the benchmark.
    #[arg(long)]
    dataset: Option<PathBuf>,
    /// Loads the `--dataset` in this number of steps.
    #[arg(long, default_value_t = 1, requires = "dataset")]
    increments: usize,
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
    DistinctValues {
        /// Predicates with fewer triples are ignored.
        #[arg(long, default_value_t = 4096)]
        min_rows: usize,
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
        Command::Compare { storage, .. } | Command::Workload { storage, .. } => *storage,
        Command::DistinctValues { .. } => StorageArg::Delta,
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
    let context = RdfFusionBenchContext::new_for_criterion(
        PathBuf::from("./data"),
        encoding,
        args.partitions,
    )
    .with_storage_type(storage_type)
    .with_storage_location(QuadStorageLocationArg::OnDisk)
    .with_configure_engine(|mut config| {
        let mut options: RdfFusionOptions = config.rdf_fusion_options_or_default();
        options.local.work_dir = Some(work_dir.path().to_string_lossy().into_owned());
        config.options_mut().extensions.insert(options);
        config
    })
    .build();
    let (store, mut queries) = prepare(&context, &args).await?;
    if let Some(directory) = &args.queries {
        queries = read_queries(directory).await?;
    }
    queries.retain(|(name, _)| name.contains(&args.filter));
    match args.command {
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
        Command::DistinctValues { min_rows } => {
            Box::pin(distinct_values(&store, min_rows)).await?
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

async fn prepare(
    context: &RdfFusionBenchContext,
    args: &Args,
) -> anyhow::Result<(Store, Vec<(String, String)>)> {
    let num_products = args.num_products;
    let max_query_count = None;
    let to_owned = |(name, text): (&str, &str)| (name.to_owned(), text.to_owned());
    let name = match args.benchmark {
        BenchmarkArg::BsbmExplore => BenchmarkName::BsbmExplore {
            num_products,
            max_query_count,
        },
        BenchmarkArg::BsbmBi => BenchmarkName::BsbmBusinessIntelligence {
            num_products,
            max_query_count,
        },
        BenchmarkArg::Ontology => BenchmarkName::OntologyExploration,
        BenchmarkArg::Skewed => BenchmarkName::Skewed,
    };
    let ctx = context.create_benchmark_context(name)?;
    let store = match &args.dataset {
        Some(dataset) => Some(load_incrementally(&ctx, dataset, args.increments).await?),
        None => None,
    };
    let (store, queries) = match args.benchmark {
        BenchmarkArg::BsbmExplore => {
            let benchmark =
                BsbmBenchmark::<ExploreUseCase>::try_new(&ctx, num_products, None)?;
            let mut queries = benchmark.queries(&ctx)?;
            queries.extend(benchmark.empty_queries(&ctx).unwrap_or_default());
            let store = match store {
                Some(store) => store,
                None => benchmark.prepare_store(&ctx, false).await?,
            };
            (store, queries)
        }
        BenchmarkArg::BsbmBi => {
            let benchmark = BsbmBenchmark::<BusinessIntelligenceUseCase>::try_new(
                &ctx,
                num_products,
                None,
            )?;
            let store = match store {
                Some(store) => store,
                None => benchmark.prepare_store(&ctx, false).await?,
            };
            (store, benchmark.queries(&ctx)?)
        }
        BenchmarkArg::Ontology => {
            let store = match store {
                Some(store) => store,
                None => {
                    let benchmark = OntologyExplorationBenchmark::new(&ctx);
                    benchmark.prepare_store(&ctx, false).await?
                }
            };
            let queries = OntologyExplorationBenchmark::queries();
            (store, queries.map(to_owned).collect())
        }
        BenchmarkArg::Skewed => {
            let store = match store {
                Some(store) => store,
                None => {
                    SkewedBenchmark::new(&ctx)
                        .prepare_store(&ctx, false)
                        .await?
                }
            };
            (store, SkewedBenchmark::queries().map(to_owned).collect())
        }
    };
    Ok((store, queries))
}

/// Loads a file in multiple steps, and optimizes the store after each step.
async fn load_incrementally(
    ctx: &BenchmarkContext<'_>,
    dataset: &Path,
    increments: usize,
) -> anyhow::Result<Store> {
    let dataset = &dataset.canonicalize()?;
    if increments <= 1 {
        return ctx.prepare_store_from_ntriples(dataset, false).await;
    }
    let num_lines = {
        let mut lines = BufReader::new(File::open(dataset).await?).lines();
        let mut count = 0;
        while lines.next_line().await?.is_some() {
            count += 1;
        }
        count
    };
    let part = tempfile::Builder::new().suffix(".nt").tempfile()?;
    let mut lines = BufReader::new(File::open(dataset).await?).lines();
    let mut store: Option<Store> = None;
    for _ in 0..increments {
        let mut writer = BufWriter::new(File::create(part.path()).await?);
        for _ in 0..usize::div_ceil(num_lines, increments) {
            let Some(line) = lines.next_line().await? else {
                break;
            };
            writer.write_all(line.as_bytes()).await?;
            writer.write_all(b"\n").await?;
        }
        writer.flush().await?;
        match &store {
            None => {
                let part = ctx.prepare_store_from_ntriples(part.path(), false).await?;
                store = Some(part);
            }
            Some(store) => {
                let url = Url::from_file_path(part.path())
                    .map_err(|()| anyhow::anyhow!("Invalid path"))?;
                let options = RdfFileScanOptions::with_format(RdfFormat::NTriples);
                store.load_from_url(url, options).await?;
                store.optimize().await?;
            }
        }
    }
    store.context("There are no increments")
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

/// Compares the estimated with the actual number of distinct objects of each predicate.
async fn distinct_values(store: &Store, min_rows: usize) -> anyhow::Result<()> {
    let query = "SELECT ?p (COUNT(*) AS ?n) (COUNT(DISTINCT ?o) AS ?d) WHERE { ?s ?p ?o } GROUP BY ?p ORDER BY DESC(?n)";
    let QueryResults::Solutions(mut solutions) = store.query(query).await? else {
        anyhow::bail!("Unexpected query result");
    };
    println!("| Predicate | Rows | Distinct objects | Estimate | Error | Files |");
    println!("| --- | ---: | ---: | ---: | ---: | ---: |");
    let (mut errors, mut errors_of_rows) = (vec![], vec![]);
    while let Some(solution) = solutions.next().await {
        let solution = solution?;
        let number = |name: &str| match solution.get(name) {
            Some(Term::Literal(literal)) => Ok(literal.value().parse::<usize>()?),
            other => anyhow::bail!("Unexpected term: {other:?}"),
        };
        let (rows, distinct) = (number("n")?, number("d")?);
        if rows < min_rows {
            break;
        }
        let predicate = solution.get("p").context("Missing predicate")?;
        let query = format!("SELECT ?s ?o WHERE {{ ?s {predicate} ?o }}");
        let (_, explanation) = store
            .explain_query_opt(&query, QueryOptions::default())
            .await?;
        let scan = find_scan(&explanation.execution_plan).context("Missing scan")?;
        let statistics =
            StatisticsContext::new().compute(scan.as_ref(), &StatisticsArgs::new())?;
        let column = scan.schema().index_of("o")?;
        let estimate = statistics.column_statistics[column].distinct_count;
        let estimate = estimate.get_value().copied().unwrap_or(rows);
        let q = |estimate: usize| {
            let (estimate, actual) = (estimate.max(1) as f64, distinct as f64);
            (estimate / actual).max(actual / estimate)
        };
        errors.push(q(estimate));
        errors_of_rows.push(q(rows));
        let description = displayable(scan.as_ref()).one_line().to_string();
        let files = description.matches(".parquet").count();
        println!(
            "| {predicate} | {rows} | {distinct} | {estimate} | {:.1} | {files} |",
            estimate as f64 / distinct as f64
        );
    }

    println!("\n| Estimate | Count | Median error | p90 | Max |");
    println!("| --- | ---: | ---: | ---: | ---: |");
    print_errors("page sizes", errors);
    print_errors("rows", errors_of_rows);
    Ok(())
}

/// Returns the first scan in the plan.
fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.name().ends_with("QuadScanExec") {
        return Some(Arc::clone(plan));
    }
    plan.children().into_iter().find_map(find_scan)
}

fn print_errors(name: &str, mut errors: Vec<f64>) {
    if errors.is_empty() {
        return;
    }
    errors.sort_by(f64::total_cmp);
    let at = |share: f64| errors[((errors.len() - 1) as f64 * share).round() as usize];
    println!(
        "| {name} | {} | {:.2} | {:.2} | {:.2} |",
        errors.len(),
        at(0.5),
        at(0.9),
        at(1.0)
    );
}
