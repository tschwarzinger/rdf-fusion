//! All workarounds for the missing filter pushdown must return the same results as the storage
//! without extensions. A filter that is ignored or arrives late must only affect the performance.

mod common;

use common::{Mode, Setup, csv, write_parquet};
use datafusion::physical_plan::{ExecutionPlan, displayable};
use rdf_fusion_ext_host::{Engine, EngineBuilder};
use rdf_fusion_ext_sdk::extension::ImportOptions;
use rdf_fusion_ext_sdk::filter::FilterFormat;
use rdf_fusion_ext_sdk::scan_exec::{FilterMode, ScanOptions};
use rdf_fusion_ext_sdk::storage::ScanTransport;
use std::fmt::Write;
use std::sync::Arc;
use url::Url;

const MODES: [FilterMode; 6] = [
    FilterMode::Ignore,
    FilterMode::Host,
    FilterMode::Live(FilterFormat::Columns),
    FilterMode::Live(FilterFormat::Protobuf),
    FilterMode::Late(FilterFormat::Columns),
    FilterMode::Late(FilterFormat::Protobuf),
];

/// The last join has two columns and few rows on the build side.
const TWO_COLUMNS: &str =
    "SELECT ?x ?y { ?x a ex:Rare ; ex:next ?y ; ex:label ?l . ?y ex:label ?l }";

/// Contains unbound variables in optional parts, duplicates, and different numbers of matches.
fn data() -> String {
    let mut data = String::from("@prefix ex: <http://example.org/> .\n");
    for i in 0..600 {
        let _ = writeln!(
            data,
            "ex:s{i} ex:value {} ; ex:next ex:s{} .",
            i % 50,
            (i * 7) % 600
        );
        if i % 3 != 0 {
            let _ = writeln!(data, "ex:s{i} ex:label \"label {}\" .", i % 20);
        }
        if i % 40 == 0 {
            let _ = writeln!(data, "ex:s{i} a ex:Rare ; ex:label \"rare\" , \"other\" .");
        }
    }
    data
}

const QUERIES: [&str; 14] = [
    // Selective build side.
    "SELECT ?x ?v { ?x a ex:Rare . ?x ex:value ?v }",
    "SELECT ?x ?y ?l { ?x a ex:Rare ; ex:next ?y . ?y ex:label ?l }",
    // Joins on two variables.
    "SELECT ?x ?l { ?x a ex:Rare ; ex:label ?l . ?y ex:label ?l ; ex:next ?x }",
    // The build side is empty.
    "SELECT ?x ?v { ?x a ex:Unknown . ?x ex:value ?v }",
    "SELECT ?x ?v { ?x a ex:Rare OPTIONAL { ?x ex:unknown ?y . ?y ex:value ?v } }",
    // Outer joins.
    "SELECT ?x ?l { ?x ex:value 7 OPTIONAL { ?x ex:label ?l } }",
    "SELECT ?x ?l ?z { ?x a ex:Rare OPTIONAL { ?x ex:label ?l FILTER(?l != \"rare\") }
     OPTIONAL { ?x ex:next ?z . ?z a ex:Rare } }",
    // Joins with an unbound variable.
    "SELECT ?x ?y ?l { ?x ex:value 7 OPTIONAL { ?x ex:label ?l } ?y a ex:Rare ; ex:label ?l }",
    // Anti joins.
    "SELECT ?x { ?x a ex:Rare MINUS { ?x ex:value 0 } }",
    "SELECT ?x { ?x ex:value 7 FILTER NOT EXISTS { ?x ex:label ?l } }",
    "SELECT ?x { ?x ex:value 7 FILTER EXISTS { ?x ex:label ?l } }",
    "SELECT ?x ?y { { ?x a ex:Rare } UNION { ?y a ex:Rare } MINUS { ?x ex:value 0 } }",
    // Limits and aggregates.
    "SELECT ?x ?v { ?x a ex:Rare . ?x ex:value ?v } ORDER BY DESC(?v) ?x LIMIT 5",
    "SELECT ?v (COUNT(?l) AS ?c) { ?x ex:value ?v OPTIONAL { ?x ex:label ?l } } GROUP BY ?v",
];

fn setup(
    url: &Url,
    options: ImportOptions,
    scan: ScanOptions,
    partitioned: bool,
) -> Setup {
    let setup = Setup::new(Mode::Dynamic, "ext_storage", |_, _| unreachable!());
    setup.with(|builder| {
        configure(builder, partitioned)
            .with_scan_options(scan)
            .with_import_options(options)
            .with_extension_storage("parquet", url.as_str())
    })
}

fn configure(mut builder: EngineBuilder, partitioned: bool) -> EngineBuilder {
    let config = builder.config_mut().options_mut();
    config.execution.target_partitions = 4;
    if partitioned {
        config.optimizer.repartition_file_min_size = 1;
        config.optimizer.hash_join_single_partition_threshold = 0;
        config.optimizer.hash_join_single_partition_threshold_rows = 0;
    }
    builder
}

fn sorted(csv: &str) -> Vec<&str> {
    let mut lines = csv.trim().lines().collect::<Vec<_>>();
    lines[1..].sort_unstable();
    lines
}

async fn assert_queries(engine: &Engine, expected: &[String], context: &str) {
    for (query, expected) in QUERIES.iter().zip(expected) {
        let query = format!("PREFIX ex: <http://example.org/> {query}");
        let result = csv(engine, &query).await;
        assert_eq!(sorted(&result), sorted(expected), "{context}: {query}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn results_do_not_depend_on_the_pushdown() {
    let directory = tempfile::tempdir().expect("Writable");
    let url = Url::from_directory_path(directory.path()).expect("Is absolute");
    let builder = EngineBuilder::new().expect("Valid environment");
    write_parquet(builder, &data(), &url, "string", &["GSPO", "GPOS", "GOSP"]).await;

    let reference = EngineBuilder::new()
        .expect("Valid environment")
        .build()
        .await;
    let reference = reference.unwrap_or_else(|error| panic!("{error}"));
    let load = reference.store().load_from_reader(
        std::io::Cursor::new(data()),
        rdf_fusion_storage::rdf_files::RdfFileScanOptions::with_format(
            rdf_fusion::common::RdfFormat::Turtle,
        ),
    );
    load.await.expect("Valid data");
    let mut expected = Vec::new();
    for query in QUERIES {
        let query = format!("PREFIX ex: <http://example.org/> {query}");
        expected.push(csv(&reference, &query).await);
    }

    for partitioned in [false, true] {
        for filters in MODES {
            for (limit, sort) in [(true, true), (false, false)] {
                let scan = ScanOptions {
                    filters,
                    limit,
                    sort,
                    ..ScanOptions::default()
                };
                let options = ImportOptions {
                    transport: ScanTransport::Scan(scan),
                    ..ImportOptions::default()
                };
                let engine = setup(&url, options, scan, partitioned).build().await;
                let context = format!("partitioned={partitioned} {scan:?}");
                assert_queries(&engine, &expected, &context).await;
            }
        }
        let options = ImportOptions {
            transport: ScanTransport::DataFusionFfi,
            ..ImportOptions::default()
        };
        let engine = setup(&url, options, ScanOptions::default(), partitioned);
        assert_queries(&engine.build().await, &expected, "FFI_ExecutionPlan").await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn filters_reach_the_extension() {
    let directory = tempfile::tempdir().expect("Writable");
    let url = Url::from_directory_path(directory.path()).expect("Is absolute");
    let builder = EngineBuilder::new().expect("Valid environment");
    write_parquet(builder, &data(), &url, "string", &["GSPO", "GPOS"]).await;

    let compiled = Setup::new(Mode::Static, "ext_storage", |registrar, services| {
        rdf_fusion_ext_usecases::parquet_storage::register(registrar, services)
    });
    let compiled = compiled.with(|builder| {
        configure(builder, false).with_extension_storage("parquet", url.as_str())
    });
    let compiled = compiled.build().await;
    for filters in MODES {
        let scan = ScanOptions {
            filters,
            ..ScanOptions::default()
        };
        let options = ImportOptions {
            transport: ScanTransport::Scan(scan),
            ..ImportOptions::default()
        };
        let engine = setup(&url, options, scan, false).build().await;
        // The number of scanned rows is not deterministic with a limit.
        let queries = QUERIES.iter().filter(|query| !query.contains("LIMIT"));
        for query in queries.chain([&TWO_COLUMNS]) {
            let query = format!("PREFIX ex: <http://example.org/> {query}");
            let (expected, plan) = scanned_rows(&compiled, &query).await;
            let (actual, _) = scanned_rows(&engine, &query).await;
            if query.contains(TWO_COLUMNS) {
                assert!(plan.contains("struct("), "{plan}");
            }
            // Hash joins with a large build side use their hash table as filter. It cannot leave
            // the host. The extension only receives the range.
            let is_transferable = !plan.contains("hash_lookup");
            match filters {
                FilterMode::Live(_) | FilterMode::Late(_) if is_transferable => {
                    assert_eq!(actual, expected, "{filters:?} {query}");
                }
                _ => assert!(actual >= expected, "{filters:?} {query}"),
            }
        }
        // The selective join must depend on the mode. Otherwise, the test proves nothing.
        let query = format!("PREFIX ex: <http://example.org/> {}", QUERIES[0]);
        let (rows, _) = scanned_rows(&engine, &query).await;
        let has_filter = matches!(filters, FilterMode::Live(_) | FilterMode::Late(_));
        assert_eq!(rows < 100, has_filter, "{filters:?}: {rows}");
    }
}

/// Executes the query and returns the number of rows that all scans return and the plan.
async fn scanned_rows(engine: &Engine, query: &str) -> (usize, String) {
    fn sum(plan: &Arc<dyn ExecutionPlan>) -> usize {
        let children = plan.children();
        if children.is_empty() {
            let metrics = plan.metrics().unwrap_or_default();
            return metrics.output_rows().unwrap_or(0);
        }
        children.into_iter().map(sum).sum()
    }
    let (results, plan) = engine.explain(query).await.expect("Valid query");
    common::to_csv(results).await.expect("Valid query");
    (
        sum(&plan),
        displayable(plan.as_ref()).indent(true).to_string(),
    )
}
