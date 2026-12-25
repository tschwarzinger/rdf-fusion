//! Extensions that are not built by this workspace. See `README.md` for building them.

mod common;

use common::try_csv;
use rdf_fusion_ext_host::{EngineBuilder, Policy};
use std::path::{Path, PathBuf};
use std::process::Command;

fn manifest_path(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../outside")
        .join(path)
}

/// Compiles an extension that is written in C.
#[tokio::test(flavor = "multi_thread")]
async fn c_extension() {
    let directory = tempfile::tempdir().expect("Writable");
    let library = directory.path().join("libext_c.so");
    let target = format!("-DRF_TARGET=\"{}\"", rdf_fusion_ext_sdk::extension::TARGET);
    let status = Command::new("cc")
        .args([
            "-shared", "-fPIC", "-O2", "-Wall", "-Wextra", "-Werror", &target, "-o",
        ])
        .arg(&library)
        .arg(manifest_path("c/length.c"))
        .status()
        .expect("Requires a C compiler");
    assert!(status.success());

    let builder = EngineBuilder::new().expect("Valid environment");
    let engine = builder.with_library(&library).build().await;
    let engine = engine.unwrap_or_else(|error| panic!("{error}"));
    let query = "SELECT ?x (<http://example.org/c/length>(?x) + 1 AS ?y) {
        VALUES ?x { <http://a> \"b\" 7 UNDEF } } ORDER BY ?x";
    let result = try_csv(&engine, query).await.expect("Valid query");
    let expected = "x,y\n,\nhttp://a,11\n7,48\nb,4";
    let mut result = result.trim().lines().collect::<Vec<_>>();
    let mut expected = expected.lines().collect::<Vec<_>>();
    result.sort_unstable();
    expected.sort_unstable();
    assert_eq!(result, expected);

    // It is independent of the version of RDF Fusion, so it cannot fulfill the exact policy.
    let builder = EngineBuilder::new()
        .expect("Valid environment")
        .with_policy(Policy::Exact);
    let Err(error) = builder.with_library(&library).build().await else {
        panic!("The versions are empty");
    };
    assert!(error.to_string().contains("compiler"), "{error}");
}
