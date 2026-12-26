//! The checks while loading an extension, and faults of loaded extensions.

mod common;

use common::{Mode, Setup, library, try_csv};
use datafusion::execution::memory_pool::GreedyMemoryPool;
use futures::StreamExt;
use rdf_fusion_execution::results::QueryResults;
use rdf_fusion_ext_host::Engine;
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::Duration;

const DATA: &str = "<http://example.org/a> <http://example.org/value> 1 , 2 .";

/// Runs the CLI in another process, as the library reads the fault from its environment.
fn run(fault: &str, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rdf-fusion-ext"));
    command
        .arg("--extension")
        .arg(library("ext_faulty"))
        .args(args)
        .env("FAULT", fault)
        .env("RUST_BACKTRACE", "0")
        .env("RUST_LOG", "info");
    command.output().expect("The CLI exists")
}

const QUERY: &str = "SELECT ?x { VALUES ?x { 1 } }";

#[test]
fn mismatches_are_reported() {
    for (fault, args, expected) in [
        ("null", &[][..], "the manifest is invalid"),
        ("magic", &[], "the manifest is invalid"),
        (
            "abi",
            &[],
            "ABI version: the extension uses '2', but '1' is required",
        ),
        ("struct-size", &[], "size of the manifest"),
        (
            "target",
            &[],
            "target platform: the extension uses 'sparc-sun-solaris'",
        ),
        (
            "datafusion",
            &[],
            "DataFusion version: the extension uses '54', but '55'",
        ),
        (
            "arrow",
            &[],
            "Arrow major version: the extension uses '58', but '59'",
        ),
        (
            "encodings",
            &[],
            "encodings: the extension uses '000000000000002a'",
        ),
        (
            "plan-format",
            &[],
            "plan format: the extension uses '2', but '1'",
        ),
        (
            "rustc",
            &["--exact"],
            "compiler: the extension uses 'rustc 1.94.0'",
        ),
        (
            "rdf-fusion",
            &["--exact"],
            "RDF Fusion version: the extension uses '0.1.0'",
        ),
        ("register-error", &[], "The license is missing"),
        ("register-panic", &[], "panic in register"),
        ("silent-error", &[], "unknown error"),
        // The checks that this extension skips are required for its interfaces.
        ("stable", &[], "The host does not support"),
    ] {
        let args = [args, &[QUERY]].concat();
        let output = run(fault, &args);
        let error = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{fault}: {error}");
        assert!(error.contains(expected), "{fault}: {error}");
        assert!(error.contains("faulty"), "{fault}: {error}");
    }
}

#[test]
fn compatible_differences_are_accepted() {
    for fault in [
        "",
        "rustc",
        "rdf-fusion",
        "datafusion-minor",
        "unknown-interface",
    ] {
        let output = run(fault, &[QUERY]);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{fault}: {error}");
        assert_eq!(String::from_utf8_lossy(&output.stdout), "x\r\n1\r\n");
    }
}

#[test]
fn invalid_files_are_rejected() {
    let directory = tempfile::tempdir().expect("Writable");
    let path = directory.path().join("invalid.so");
    std::fs::write(&path, "no library").expect("Writable");
    let mut libraries = vec![(path, "cannot be loaded")];
    libraries.push((directory.path().join("missing.so"), "cannot be loaded"));
    #[cfg(target_os = "linux")]
    libraries.push(("libc.so.6".into(), "is not an RDF Fusion extension"));
    for (path, expected) in libraries {
        let output = Command::new(env!("CARGO_BIN_EXE_rdf-fusion-ext"))
            .env("RDF_FUSION_EXTENSIONS", &path)
            .output()
            .expect("The CLI exists");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(error.contains(expected), "{error}");
    }
}

/// The functions of `datafusion-ffi` do not catch panics.
#[test]
fn panics_abort_with_stock_ffi() {
    let query =
        "SELECT (<http://example.org/ext/fault-panic>(?x) AS ?y) { VALUES ?x { 1 2 } }";
    let output = run("", &["--stock-ffi", query]);
    assert_eq!(
        output.status.code(),
        None,
        "The process is killed by a signal"
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("panic in a function that cannot unwind"),
        "{error}"
    );

    let output = run("", &[query]);
    assert_eq!(output.status.code(), Some(1));
}

/// Libraries have their own global subscriber for `tracing`.
#[test]
fn log_messages_require_the_host_service() {
    let directory = tempfile::tempdir().expect("Writable");
    let path = directory.path().join("data.nt");
    std::fs::write(&path, DATA.replace(" 1 , 2", " <http://example.org/b>"))
        .expect("Writable");
    let path = path.to_str().expect("Is UTF-8");
    let query = "SELECT ?x { ?x <http://example.org/fault/logging> ?y2 }";
    let query = query.replace("?y2", "\"\"");
    let output = run("", &["--load", path, "--index", "faults=", &query]);
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{error}");
    assert!(
        error.contains("message of the extension via the host"),
        "{error}"
    );
    assert!(
        !error.contains("message of the extension via tracing"),
        "{error}"
    );
}

fn faulty() -> Setup {
    Setup::new(Mode::Dynamic, "ext_faulty", |_, _| unreachable!())
        .with(|builder| builder.with_index("faults", ""))
        .with_data(DATA)
}

fn fault(name: &str) -> String {
    format!("SELECT ?x {{ ?x <http://example.org/fault/{name}> \"\" }}")
}

async fn assert_works(engine: &Engine) {
    let result = try_csv(engine, "SELECT (COUNT(*) AS ?c) { ?s ?p ?o }").await;
    assert_eq!(result.expect("Valid query").trim(), "c\n2");
}

#[tokio::test(flavor = "multi_thread")]
async fn faults_only_affect_the_query() {
    let engine = faulty().build().await;
    let function = |name: &str| {
        format!("SELECT (<http://example.org/ext/fault-{name}>(?o) AS ?r) {{ ?s ?p ?o }}")
    };
    for (query, expected) in [
        (
            function("panic"),
            "An extension panicked: panic in function",
        ),
        (function("error"), "error in function"),
        (function("length"), "returned 1 instead of 2 rows"),
        (fault("rule-panic"), "panic in rule"),
        (fault("missing-variable"), "unknown variable"),
        (fault("plan-panic"), "panic in plan"),
        (fault("wrong-schema"), "has the schema"),
        (fault("bind-panic"), "panic in bind"),
        (fault("stream-panic"), "panic in stream"),
        (fault("stream-error"), "error in stream"),
    ] {
        let error = try_csv(&engine, &query).await.expect_err(expected);
        let error = format!("{error:#}");
        assert!(error.contains(expected), "{query}: {error}");
        assert_works(&engine).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn timers_and_tasks_of_another_runtime() {
    let engine = faulty().build().await;
    let query = fault("tokio").replace("?x {", "(COUNT(*) AS ?c) {");
    let query = tokio::time::timeout(Duration::from_secs(20), try_csv(&engine, &query));
    let result = query.await.expect("The wakeups arrive");
    assert_eq!(result.expect("Valid query").trim(), "c\n500");
}

#[test]
fn single_threaded_runtime_of_the_host() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("Valid runtime");
    runtime.block_on(async {
        let engine = faulty().build().await;
        let result = try_csv(&engine, &fault("tokio"))
            .await
            .expect("Valid query");
        assert_eq!(result.trim().lines().count(), 501);
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn cancellation_reaches_the_extension() {
    let runtime_env = rdf_fusion_execution::default_runtime_env_builder()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(1024 * 1024 * 1024)))
        .build_arc()
        .expect("Valid runtime");
    let pool = Arc::clone(&runtime_env.memory_pool);
    let setup = faulty().with(|builder| builder.with_runtime_env(runtime_env));
    let engine = setup.build().await;
    // The streams of the extension hold a reservation until they are dropped. Tasks of the host may
    // still run for a short time after the result has been dropped.
    let assert_dropped = async || {
        for _ in 0..500 {
            if pool.reserved() == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("The stream of the extension still exists");
    };

    let results = engine.query(&fault("endless")).await.expect("Valid query");
    let QueryResults::Solutions(mut solutions) = results else {
        panic!("Expected solutions");
    };
    let solution = solutions.next().await.expect("Is endless");
    solution.expect("Is valid");
    assert_ne!(pool.reserved(), 0);
    drop(solutions);
    assert_dropped().await;

    let limited = format!("{} LIMIT 150", fault("endless"));
    let timeout = Duration::from_secs(20);
    let result = tokio::time::timeout(timeout, try_csv(&engine, &limited)).await;
    let result = result.expect("Is cancelled").expect("Valid query");
    assert_eq!(result.trim().lines().count(), 151);
    assert_dropped().await;

    let timeout = Duration::from_millis(50);
    let endless = fault("endless");
    let result = tokio::time::timeout(timeout, try_csv(&engine, &endless)).await;
    assert!(result.is_err());
    assert_dropped().await;
    assert_works(&engine).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_limit_of_the_host() {
    let runtime_env = rdf_fusion_execution::default_runtime_env_builder()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(20 * 1024 * 1024)))
        .build_arc()
        .expect("Valid runtime");
    let pool = Arc::clone(&runtime_env.memory_pool);
    let setup = faulty().with(|builder| builder.with_runtime_env(runtime_env));
    let engine = setup.build().await;
    let error = try_csv(&engine, &fault("memory"))
        .await
        .expect_err("Uses too much");
    let error = format!("{error:#}");
    assert!(error.contains("Resources exhausted"), "{error}");
    // The memory is released when the stream is dropped.
    assert_eq!(pool.reserved(), 0);
    assert_works(&engine).await;
}
