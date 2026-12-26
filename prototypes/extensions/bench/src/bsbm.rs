//! BSBM with the same Parquet storage compiled in and loaded at runtime.

use crate::{Mode, add, build, median};
use anyhow::Context;
use clap::Args;
use datafusion::common::instant::Instant;
use datafusion::physical_plan::ExecutionPlan;
use futures::StreamExt;
use rdf_fusion::common::{GraphName, RdfInput};
use rdf_fusion_execution::results::QueryResults;
use rdf_fusion_execution::sparql::QueryOptions;
use rdf_fusion_ext_host::{Engine, EngineBuilder};
use rdf_fusion_ext_sdk::extension::ImportOptions;
use rdf_fusion_ext_sdk::filter::FilterFormat;
use rdf_fusion_ext_sdk::scan_exec::{FilterMode, ScanOptions};
use rdf_fusion_ext_sdk::storage::ScanTransport;
use rdf_fusion_storage_parquet::RdfParquetLoader;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use url::Url;

#[derive(Args)]
pub struct PushdownArgs {
    /// `explore` or `bi`.
    #[arg(default_value = "explore")]
    kind: String,
    /// The number of different queries for each query template.
    #[arg(long, default_value_t = 10)]
    queries: usize,
    #[arg(long, default_value_t = 3)]
    repetitions: usize,
    /// Only runs variants that contain this text.
    #[arg(long)]
    variant: Option<String>,
    /// Prints the plans of the first repetition instead of the results.
    #[arg(long)]
    explain: bool,
    /// Only runs this query template.
    #[arg(long)]
    template: Option<u32>,
    /// Runs this query instead of the BSBM queries.
    #[arg(long)]
    query: Option<String>,
    /// Uses the HDT-like storage instead of Parquet.
    #[arg(long)]
    hdt: bool,
}

pub fn data() -> PathBuf {
    let products = std::env::var("BSBM_PRODUCTS").unwrap_or_else(|_| "1000".to_owned());
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../bench/data")
        .join(format!("bsbm-{products}"))
}

fn parquet_directory() -> PathBuf {
    data().join("extension-prototypes/parquet")
}

fn hdt_file() -> PathBuf {
    data().join("extension-prototypes/data.hdt-lite")
}

pub async fn prepare() -> anyhow::Result<()> {
    let directory = parquet_directory();
    if !directory.exists() {
        std::fs::create_dir_all(&directory)?;
        let engine = build(EngineBuilder::new()?).await?;
        let context = engine.store().context();
        let loader = RdfParquetLoader::try_new(
            context.session_context().clone(),
            context.create_view(),
            "string"
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid encoding"))?,
            // Both are necessary for switching the quad table at runtime.
            ["NATIVE(GPOS)", "NATIVE(GSPO)", "NATIVE(GOSP)"]
                .map(|order| order.parse())
                .into_iter()
                .collect::<Result<_, _>>()?,
        )?;
        let input =
            Url::from_file_path(std::fs::canonicalize(data().join("dataset.nt"))?);
        let input = input.map_err(|()| anyhow::anyhow!("Invalid path"))?;
        let output = directory_url(&directory)?;
        loader
            .load(RdfInput::try_new(input, GraphName::DefaultGraph)?, output)
            .await?;
    }
    if !hdt_file().exists() {
        let content = tokio::fs::read_to_string(data().join("dataset.nt")).await?;
        let triples = content.lines().filter_map(|line| {
            let line = line.trim().strip_suffix('.')?.trim_end();
            let (subject, rest) = line.split_once(' ')?;
            let (predicate, object) = rest.split_once(' ')?;
            let object = object.trim().parse::<rdf_fusion_common::Term>().ok()?;
            Some([subject.to_owned(), predicate.to_owned(), object.to_string()])
        });
        rdf_fusion_ext_usecases::hdt::write_file(&hdt_file(), triples)?;
    }
    Ok(())
}

fn directory_url(path: &Path) -> anyhow::Result<Url> {
    Url::from_directory_path(std::fs::canonicalize(path)?)
        .map_err(|()| anyhow::anyhow!("Invalid path"))
}

/// The queries of each template.
fn queries(args: &PushdownArgs) -> anyhow::Result<BTreeMap<u32, Vec<String>>> {
    if let Some(query) = &args.query {
        return Ok(BTreeMap::from([(0, vec![query.clone()])]));
    }
    let path = data().join(format!("queries-{}.csv", args.kind));
    let mut result: BTreeMap<u32, Vec<String>> = BTreeMap::new();
    for record in csv::Reader::from_path(path)?.records() {
        let record = record?;
        let id = record[0].parse()?;
        if args.template.is_some_and(|template| template != id) {
            continue;
        }
        let queries = result.entry(id).or_default();
        if queries.len() < args.queries {
            // The comments have lost their line breaks.
            queries.push(record[2].replace(" #", ""));
        }
    }
    Ok(result)
}

/// Returns the number of rows.
pub async fn drain(results: QueryResults) -> anyhow::Result<usize> {
    let mut rows = 0;
    match results {
        QueryResults::Solutions(mut stream) => {
            while let Some(solution) = stream.next().await {
                solution?;
                rows += 1;
            }
        }
        QueryResults::Graph(mut stream) => {
            while let Some(triple) = stream.next().await {
                triple?;
                rows += 1;
            }
        }
        QueryResults::Boolean(value) => rows = usize::from(value),
    }
    Ok(rows)
}

#[derive(Clone, Default)]
struct Scanned {
    rows: usize,
    bytes: usize,
}

/// Sums the metrics of all leaves.
fn scanned(plan: &Arc<dyn ExecutionPlan>, result: &mut Scanned) {
    if plan.children().is_empty()
        && let Some(metrics) = plan.metrics()
    {
        let sum = |name: &str| {
            metrics
                .sum_by_name(name)
                .map_or(0, |value| value.as_usize())
        };
        result.rows += metrics.output_rows().unwrap_or(0);
        result.bytes += sum("bytes_scanned");
        // The Parquet scan reports the I/O while planning and switching the quad table separately.
        result.bytes += sum("bytes_scanned_planning");
        result.bytes += sum("switch_bytes_scanned_planning");
    }
    for child in plan.children() {
        scanned(child, result);
    }
}

fn variants(hdt: bool) -> Vec<(&'static str, Mode, ScanTransport)> {
    let filters = |filters| {
        ScanTransport::Scan(ScanOptions {
            filters,
            ..ScanOptions::default()
        })
    };
    let default = ScanOptions::default();
    let mut result = vec![
        ("compiled in", Mode::Static, ScanTransport::default()),
        // Shows the noise.
        ("compiled in, again", Mode::Static, ScanTransport::default()),
        (
            "FFI_ExecutionPlan",
            Mode::Dynamic,
            ScanTransport::DataFusionFfi,
        ),
        (
            "wrapper, no filters",
            Mode::Dynamic,
            filters(FilterMode::Ignore),
        ),
        ("(b) host filters", Mode::Dynamic, filters(FilterMode::Host)),
        (
            "(a) live, protobuf",
            Mode::Dynamic,
            filters(FilterMode::Live(FilterFormat::Protobuf)),
        ),
        (
            "(c) live, columns",
            Mode::Dynamic,
            filters(FilterMode::Live(FilterFormat::Columns)),
        ),
        (
            "(d) late, protobuf",
            Mode::Dynamic,
            filters(FilterMode::Late(FilterFormat::Protobuf)),
        ),
        (
            "(d) late, columns",
            Mode::Dynamic,
            filters(FilterMode::Late(FilterFormat::Columns)),
        ),
        (
            "late, columns, no statistics",
            Mode::Dynamic,
            ScanTransport::Scan(ScanOptions {
                statistics: false,
                ..default
            }),
        ),
        (
            "late, columns, no limit and sort",
            Mode::Dynamic,
            ScanTransport::Scan(ScanOptions {
                limit: false,
                sort: false,
                ..default
            }),
        ),
    ];
    if hdt {
        result.retain(|(name, ..)| !name.contains("protobuf"));
    }
    result
}

async fn engine(
    mode: Mode,
    transport: ScanTransport,
    hdt: bool,
) -> anyhow::Result<Engine> {
    let url = match hdt {
        true => std::fs::canonicalize(hdt_file())?.display().to_string(),
        false => directory_url(&parquet_directory())?.to_string(),
    };
    let name = if hdt { "hdt-lite" } else { "parquet" };
    let builder = add(EngineBuilder::new()?, mode, "storage");
    let builder = match transport {
        ScanTransport::Scan(options) => builder.with_scan_options(options),
        ScanTransport::DataFusionFfi => builder.with_import_options(ImportOptions {
            transport,
            ..ImportOptions::default()
        }),
    };
    build(builder.with_extension_storage(name, &url)).await
}

pub async fn pushdown(args: &PushdownArgs) -> anyhow::Result<()> {
    let queries = queries(args)?;
    let mut engines = Vec::new();
    for (name, mode, transport) in variants(args.hdt) {
        if args
            .variant
            .as_ref()
            .is_none_or(|variant| name.contains(variant))
        {
            engines.push((name, engine(mode, transport, args.hdt).await?));
        }
    }

    println!(
        "| Template | Variant | Median [ms] | Planning [ms] | Noise | vs. compiled in | Rows | MB |"
    );
    println!("| --- | --- | --: | --: | --: | --: | --: | --: |");
    let mut totals = vec![(0.0, 0.0, 0, 0); engines.len()];
    for (template, queries) in &queries {
        let mut times = vec![Vec::new(); engines.len()];
        let mut planning = vec![Vec::new(); engines.len()];
        let mut scans = vec![Scanned::default(); engines.len()];
        for repetition in 0..=args.repetitions {
            for (position, query) in queries.iter().enumerate() {
                let mut expected = None;
                for offset in 0..engines.len() {
                    // Each variant runs at each position.
                    let idx = (offset + repetition + position) % engines.len();
                    let (name, engine) = &engines[idx];
                    let started = Instant::now();
                    let (results, plan) = engine.explain(query).await?;
                    let planned = started.elapsed().as_secs_f64() * 1000.0;
                    let rows = drain(results).await?;
                    let elapsed = started.elapsed().as_secs_f64() * 1000.0;
                    anyhow::ensure!(
                        *expected.get_or_insert(rows) == rows,
                        "{name} returned {rows} rows for {query}"
                    );
                    if repetition == 0 {
                        // Warms up the caches.
                        scanned(&plan, &mut scans[idx]);
                        if args.explain {
                            let plan = datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(plan.as_ref());
                            println!("{name}\n{}", plan.indent(false));
                        }
                    } else {
                        times[idx].push(elapsed);
                        planning[idx].push(planned);
                    }
                }
            }
        }
        if args.explain {
            continue;
        }
        let mut baseline = None;
        for (idx, (name, _)) in engines.iter().enumerate() {
            let (value, noise) = median(&mut times[idx]);
            let (plan, _) = median(&mut planning[idx]);
            let baseline = *baseline.get_or_insert(value);
            println!(
                "| {template} | {name} | {value:.2} | {plan:.2} | {:.0}% | {:+.0}% | {} | {:.2} |",
                noise * 100.0,
                (value / baseline - 1.0) * 100.0,
                scans[idx].rows / queries.len(),
                scans[idx].bytes as f64 / queries.len() as f64 / 1e6,
            );
            totals[idx].0 += value;
            totals[idx].1 += plan;
            totals[idx].2 += scans[idx].rows / queries.len();
            totals[idx].3 += scans[idx].bytes / queries.len();
        }
    }
    let baseline = totals.first().context("No variant")?.0;
    for ((name, _), (time, plan, rows, bytes)) in engines.iter().zip(totals) {
        println!(
            "| **sum** | {name} | {time:.2} | {plan:.2} | | {:+.0}% | {rows} | {:.2} |",
            (time / baseline - 1.0) * 100.0,
            bytes as f64 / 1e6
        );
    }
    Ok(())
}

/// The plain store does not contain any code of the prototype.
pub async fn baseline(args: &PushdownArgs) -> anyhow::Result<()> {
    let engine = engine(Mode::Static, ScanTransport::default(), false).await?;
    let context = rdf_fusion_execution::RdfFusionContextBuilder::new()
        .with_session_config(Some(
            rdf_fusion_execution::session_config_from_env_for_rdf_fusion()?,
        ))
        .with_storage(Arc::clone(engine.store().context().storage()))
        .build()?;
    let plain = rdf_fusion::store::Store::new(context);
    println!(
        "| Template | Plain store [ms] | Engine without extensions [ms] | Difference |"
    );
    println!("| --- | --: | --: | --: |");
    let mut sums = [0.0; 2];
    for (template, queries) in queries(args)? {
        let mut times = [Vec::new(), Vec::new()];
        for repetition in 0..=args.repetitions {
            for (idx, query) in queries.iter().enumerate() {
                // Alternates the order.
                for variant in [idx % 2, 1 - idx % 2] {
                    let started = Instant::now();
                    let results = match variant {
                        0 => {
                            let options = QueryOptions::default();
                            plain.explain_query_opt(query, options).await?.0
                        }
                        _ => engine.query(query).await?,
                    };
                    drain(results).await?;
                    if repetition > 0 {
                        times[variant].push(started.elapsed().as_secs_f64() * 1000.0);
                    }
                }
            }
        }
        let [plain, engine] = times.each_mut().map(|times| median(times).0);
        sums[0] += plain;
        sums[1] += engine;
        let difference = (engine / plain - 1.0) * 100.0;
        println!("| {template} | {plain:.2} | {engine:.2} | {difference:+.1}% |");
    }
    let difference = (sums[1] / sums[0] - 1.0) * 100.0;
    println!(
        "| **sum** | {:.2} | {:.2} | {difference:+.1}% |",
        sums[0], sums[1]
    );
    Ok(())
}
