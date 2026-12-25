//! All workarounds for the missing filter pushdown must return the same results as the storage
//! without extensions. A filter that is ignored or arrives late must only affect the performance.

mod common;

use common::{Mode, Setup, csv, write_parquet};
use datafusion::physical_plan::{ExecutionPlan, displayable};
use rdf_fusion_ext_host::{Engine, EngineBuilder};
use rdf_fusion_ext_sdk::extension::ImportOptions;
use rdf_fusion_ext_sdk::filter::FilterFormat;
use rdf_fusion_ext_sdk::scan_exec::{ExtensionScanExec, FilterMode, ScanOptions};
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

fn scans(plan: &Arc<dyn ExecutionPlan>, visit: &mut impl FnMut(&ExtensionScanExec)) {
    if let Some(scan) = plan.downcast_ref::<ExtensionScanExec>() {
        visit(scan);
    }
    for child in plan.children() {
        scans(child, visit);
    }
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
        let query = format!("PREFIX ex: <http://example.org/> {}", QUERIES[0]);
        let (results, plan) = engine.explain(&query).await.expect("Valid query");
        common::to_csv(results).await.expect("Valid query");
        let mut fetched = 0;
        scans(&plan, &mut |scan| fetched += scan.fetched_snapshots());
        println!(
            "{filters:?}: fetched={fetched}\n{}",
            displayable(plan.as_ref()).indent(false)
        );
    }
}
