use assert_cmd::Command;
use std::str;
use tempfile::TempDir;

fn setup_delta_lake() -> (TempDir, String) {
    let temp_dir = TempDir::new().unwrap();
    let location = format!("file://{}/", temp_dir.path().to_str().unwrap());

    let mut cmd = Command::cargo_bin("rdf-fusion").unwrap();
    cmd.args([
        "--storage-type",
        "delta-quads",
        "--location",
        &location,
        "load",
        "file://../examples/data/spiderman.ttl",
    ]);
    cmd.assert().success();

    (temp_dir, location)
}

fn query_delta(location: &str, query: &str) -> String {
    let mut cmd = Command::cargo_bin("rdf-fusion").unwrap();
    cmd.args([
        "--storage-type",
        "delta-quads",
        "--location",
        location,
        "query",
        query,
    ]);
    let assert = cmd.assert().success();
    str::from_utf8(&assert.get_output().stdout)
        .unwrap()
        .to_owned()
}

fn update_delta(location: &str, update: &str) {
    let mut cmd = Command::cargo_bin("rdf-fusion").unwrap();
    cmd.args([
        "--storage-type",
        "delta-quads",
        "--location",
        location,
        "update",
        update,
    ]);
    cmd.assert().success();
}

#[test]
fn test_cli_update_insert_data_default_and_named_graph() {
    let (_temp_dir, location) = setup_delta_lake();

    update_delta(
        &location,
        "INSERT DATA {
            <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> \"Peter Parker\" .
            GRAPH <http://example.org/g1> {
                <http://example.org/#batman> <http://xmlns.com/foaf/0.1/name> \"Bruce Wayne\" .
            }
        }",
    );

    let default_names = query_delta(
        &location,
        "SELECT ?name WHERE { <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> ?name } ORDER BY ?name",
    );
    insta::assert_snapshot!(
        default_names,
        @r#"
    ?name
    "Peter Parker"
    "Spiderman"
    "Человек-паук"@ru
    "#
    );

    let named_graph_names = query_delta(
        &location,
        "SELECT ?name WHERE { GRAPH <http://example.org/g1> { <http://example.org/#batman> <http://xmlns.com/foaf/0.1/name> ?name } }",
    );
    insta::assert_snapshot!(
        named_graph_names,
        @r#"
    ?name
    "Bruce Wayne"
    "#
    );
}

#[test]
fn test_cli_update_delete_data() {
    let (_temp_dir, location) = setup_delta_lake();

    update_delta(
        &location,
        "DELETE DATA { <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> \"Spiderman\" }",
    );

    let names = query_delta(
        &location,
        "SELECT ?name WHERE { <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> ?name } ORDER BY ?name",
    );
    insta::assert_snapshot!(
        names,
        @r#"
    ?name
    "Человек-паук"@ru
    "#
    );
}

#[test]
fn test_cli_update_delete_insert_where() {
    let (_temp_dir, location) = setup_delta_lake();

    update_delta(
        &location,
        "DELETE { ?s <http://xmlns.com/foaf/0.1/name> \"Spiderman\" }
         INSERT { ?s <http://xmlns.com/foaf/0.1/name> \"Spider-Man\" }
         WHERE  { ?s <http://xmlns.com/foaf/0.1/name> \"Spiderman\" }",
    );

    let names = query_delta(
        &location,
        "SELECT ?name WHERE { <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> ?name } ORDER BY ?name",
    );
    insta::assert_snapshot!(
        names,
        @r#"
    ?name
    "Spider-Man"
    "Человек-паук"@ru
    "#
    );
}

#[test]
fn test_cli_update_invalid_syntax_fails() {
    let (_temp_dir, location) = setup_delta_lake();

    let mut cmd = Command::cargo_bin("rdf-fusion").unwrap();
    cmd.args([
        "--storage-type",
        "delta-quads",
        "--location",
        &location,
        "update",
        "INSERT DATA {",
    ]);

    let assert = cmd.assert().failure();
    let stderr = str::from_utf8(&assert.get_output().stderr).unwrap();

    assert!(
        stderr.contains("Error:"),
        "expected an error message on stderr, got:\n{stderr}"
    );
}

#[test]
fn test_cli_update_fresh_delta_store() {
    let temp_dir = TempDir::new().unwrap();
    let location = format!("file://{}/", temp_dir.path().to_str().unwrap());

    update_delta(
        &location,
        "INSERT DATA { <http://example.org/s> <http://example.org/p> \"hello\" }",
    );

    let results = query_delta(
        &location,
        "SELECT ?o WHERE { <http://example.org/s> <http://example.org/p> ?o }",
    );
    insta::assert_snapshot!(
        results,
        @r#"
    ?o
    "hello"
    "#
    );
}

#[test]
fn test_cli_update_explain() {
    let (_temp_dir, location) = setup_delta_lake();

    let mut cmd = Command::cargo_bin("rdf-fusion").unwrap();
    cmd.args([
        "--storage-type",
        "delta-quads",
        "--location",
        &location,
        "update",
        "--explain",
        "DELETE { ?s <http://xmlns.com/foaf/0.1/name> \"Spiderman\" }
         INSERT { ?s <http://xmlns.com/foaf/0.1/name> \"Spider-Man\" }
         WHERE  { ?s <http://xmlns.com/foaf/0.1/name> \"Spiderman\" }",
    ]);

    let assert = cmd.assert().success();
    let stdout = str::from_utf8(&assert.get_output().stdout).unwrap();

    assert!(stdout.contains("Operation 1: DELETE INSERT"));
    assert!(stdout.contains("Logical Plan:"));
    assert!(stdout.contains("Execution Plan:"));

    // `--explain` without `--analyze` must not modify the store.
    let names = query_delta(
        &location,
        "SELECT ?name WHERE { <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> ?name } ORDER BY ?name",
    );
    insta::assert_snapshot!(
        names,
        @r#"
    ?name
    "Spiderman"
    "Человек-паук"@ru
    "#
    );
}

#[test]
fn test_cli_update_explain_insert_data() {
    let (_temp_dir, location) = setup_delta_lake();

    let mut cmd = Command::cargo_bin("rdf-fusion").unwrap();
    cmd.args([
        "--storage-type",
        "delta-quads",
        "--location",
        &location,
        "update",
        "--explain",
        "INSERT DATA { <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> \"Peter Parker\" }",
    ]);

    let assert = cmd.assert().success();
    let stdout = str::from_utf8(&assert.get_output().stdout).unwrap();

    assert!(stdout.contains("Operation 1: INSERT DATA (1 quad)"));

    // `--explain` without `--analyze` must not modify the store.
    let names = query_delta(
        &location,
        "SELECT ?name WHERE { <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> ?name } ORDER BY ?name",
    );
    insta::assert_snapshot!(
        names,
        @r#"
    ?name
    "Spiderman"
    "Человек-паук"@ru
    "#
    );
}

#[test]
fn test_cli_update_explain_analyze() {
    let (_temp_dir, location) = setup_delta_lake();

    let mut cmd = Command::cargo_bin("rdf-fusion").unwrap();
    cmd.args([
        "--storage-type",
        "delta-quads",
        "--location",
        &location,
        "update",
        "--explain",
        "--analyze",
        "DELETE { ?s <http://xmlns.com/foaf/0.1/name> \"Spiderman\" }
         INSERT { ?s <http://xmlns.com/foaf/0.1/name> \"Spider-Man\" }
         WHERE  { ?s <http://xmlns.com/foaf/0.1/name> \"Spiderman\" }",
    ]);

    let assert = cmd.assert().success();
    let stdout = str::from_utf8(&assert.get_output().stdout).unwrap();

    assert!(stdout.contains("Execution Plan:"));
    assert!(stdout.contains("elapsed_compute"));
    assert!(stdout.contains("Commit Latency:"));
    assert!(stdout.contains("Execution Latency:"));

    let names = query_delta(
        &location,
        "SELECT ?name WHERE { <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> ?name } ORDER BY ?name",
    );
    insta::assert_snapshot!(
        names,
        @r#"
    ?name
    "Spider-Man"
    "Человек-паук"@ru
    "#
    );
}

#[test]
fn test_cli_update_analyze_without_explain_fails() {
    let (_temp_dir, location) = setup_delta_lake();

    let mut cmd = Command::cargo_bin("rdf-fusion").unwrap();
    cmd.args([
        "--storage-type",
        "delta-quads",
        "--location",
        &location,
        "update",
        "--analyze",
        "INSERT DATA { <http://example.org/s> <http://example.org/p> \"hello\" }",
    ]);

    let assert = cmd.assert().failure();
    let stderr = str::from_utf8(&assert.get_output().stderr).unwrap();

    assert!(stderr.contains("the following required arguments were not provided:"));
}

#[test]
fn test_cli_update_parquet_fails_with_clear_error() {
    let mut cmd = Command::cargo_bin("rdf-fusion").unwrap();
    cmd.env("RUST_LOG", "error").args([
        "--storage-type",
        "parquet",
        "--location",
        "../examples/data/spiderman.parquet",
        "update",
        "INSERT DATA { <http://example.org/s> <http://example.org/p> <http://example.org/o> }",
    ]);

    let assert = cmd.assert().failure();
    let stderr = str::from_utf8(&assert.get_output().stderr).unwrap();

    insta::assert_snapshot!(
        stderr,
        @"Error: Updating this storage is not supported: Parquet storage is read-only and does not support updates"
    );
}
