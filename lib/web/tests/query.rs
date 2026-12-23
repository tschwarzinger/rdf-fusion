//! Tests the SPARQL query endpoint in-process.
//!
//! These tests snapshot full responses (status, content type, and body). A regression that, for
//! example, ends the result stream early would still return `200 OK` and therefore slip through
//! status-only checks.

use axum_test::{TestResponse, TestServer};
use rdf_fusion::common::RdfFormat;
use rdf_fusion::storage::rdf_files::RdfFileScanOptions;
use rdf_fusion::store::Store;
use rdf_fusion_web::{AppState, create_router};
use std::sync::Arc;

const QUERY_PATH: &str = "/repositories/default/query";

const SELECT_NAMES: &str = "SELECT ?name WHERE { \
    <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> ?name \
} ORDER BY ?name";

async fn spiderman_server() -> TestServer {
    let store = Store::new_in_memory();
    let file = tokio::fs::File::open("../../examples/data/spiderman.ttl")
        .await
        .expect("spiderman.ttl should exist");
    store
        .load_from_reader(file, RdfFileScanOptions::with_format(RdfFormat::Turtle))
        .await
        .expect("spiderman.ttl should load");

    create_test_server(store)
}

fn create_test_server(store: Store) -> TestServer {
    TestServer::new(create_router(AppState {
        store: Arc::new(store),
        read_only: false,
        union_default_graph: false,
    }))
}

/// Renders the status, the content type, and the body of `response` for snapshotting.
fn render(response: &TestResponse) -> String {
    let content_type = response
        .maybe_header("content-type")
        .map(|v| v.to_str().unwrap().to_owned())
        .unwrap_or_default();
    format!(
        "{}\n{content_type}\n\n{}",
        response.status_code(),
        response.text().replace("\r\n", "\n")
    )
}

#[tokio::test]
async fn test_select_csv() {
    let server = spiderman_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_NAMES)
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    name
    Spiderman
    Человек-паук
    ");
}

#[tokio::test]
async fn test_select_tsv() {
    let server = spiderman_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_NAMES)
        .add_header("accept", "text/tab-separated-values")
        .await;

    insta::assert_snapshot!(render(&response), @r#"
    200 OK
    text/tab-separated-values; charset=utf-8

    ?name
    "Spiderman"
    "Человек-паук"@ru
    "#);
}

#[tokio::test]
async fn test_select_json_via_post() {
    let server = spiderman_server().await;

    let response = server
        .post(QUERY_PATH)
        .bytes(SELECT_NAMES.into())
        .content_type("application/sparql-query")
        .add_header("accept", "application/sparql-results+json")
        .await;

    insta::assert_snapshot!(render(&response), @r#"
    200 OK
    application/sparql-results+json

    {"head":{"vars":["name"]},"results":{"bindings":[{"name":{"type":"literal","value":"Spiderman"}},{"name":{"type":"literal","value":"Человек-паук","xml:lang":"ru"}}]}}
    "#);
}

#[tokio::test]
async fn test_ask() {
    let server = spiderman_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param(
            "query",
            "ASK { <http://example.org/#spiderman> a <http://xmlns.com/foaf/0.1/Person> }",
        )
        .add_header("accept", "application/sparql-results+json")
        .await;

    insta::assert_snapshot!(render(&response), @r#"
    200 OK
    application/sparql-results+json

    {"head":{},"boolean":true}
    "#);
}

#[tokio::test]
async fn test_construct() {
    let server = spiderman_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }")
        .add_header("accept", "application/n-triples")
        .await;

    // The order of the triples is not defined.
    let mut triples = response
        .text()
        .lines()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    triples.sort();
    insta::assert_snapshot!(
        format!("{}\n\n{}", response.status_code(), triples.join("\n")),
        @r#"
    200 OK

    <http://example.org/#green-goblin> <http://www.perceive.net/schemas/relationship/enemyOf> <http://example.org/#spiderman> .
    <http://example.org/#green-goblin> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://xmlns.com/foaf/0.1/Person> .
    <http://example.org/#green-goblin> <http://xmlns.com/foaf/0.1/name> "Green Goblin" .
    <http://example.org/#spiderman> <http://www.perceive.net/schemas/relationship/enemyOf> <http://example.org/#green-goblin> .
    <http://example.org/#spiderman> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://xmlns.com/foaf/0.1/Person> .
    <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> "Spiderman" .
    <http://example.org/#spiderman> <http://xmlns.com/foaf/0.1/name> "Человек-паук"@ru .
    "#
    );
}

#[tokio::test]
async fn test_syntax_error_is_bad_request() {
    let server = spiderman_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", "SELECT WHERE {")
        .expect_failure()
        .await;

    insta::assert_snapshot!(render(&response), @"
    400 Bad Request
    text/plain; charset=utf-8

    error at 7..12: expected a select variable or expression, found `WHERE`
    ");
}

#[tokio::test]
async fn test_unsupported_accept_is_not_acceptable() {
    let server = spiderman_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_NAMES)
        .add_header("accept", "image/png")
        .expect_failure()
        .await;

    insta::assert_snapshot!(render(&response), @"
    406 Not Acceptable
    text/plain; charset=utf-8

    The accept header does not provide any accepted format like application/sparql-results+json or text/tsv.
    ");
}

/// A server with one triple in each of the graphs `ex:a`, `ex:b`, and `ex:c`, and one in the default
/// graph.
async fn graphs_server() -> TestServer {
    graphs_server_with_union_default_graph(false).await
}

async fn graphs_server_with_union_default_graph(union_default_graph: bool) -> TestServer {
    let store = Store::new_in_memory();
    store
        .load_from_reader(
            "
            <http://example.org/in-default> <http://example.org/p> 1 .
            <http://example.org/a> { <http://example.org/in-a> <http://example.org/p> 1 }
            <http://example.org/b> { <http://example.org/in-b> <http://example.org/p> 1 }
            <http://example.org/c> { <http://example.org/in-c> <http://example.org/p> 1 }
            "
            .as_bytes(),
            RdfFileScanOptions::with_format(RdfFormat::TriG),
        )
        .await
        .expect("The graphs should load");
    TestServer::new(create_router(AppState {
        store: Arc::new(store),
        read_only: false,
        union_default_graph,
    }))
}

const SELECT_DEFAULT_GRAPH: &str = "SELECT ?s WHERE { ?s ?p ?o } ORDER BY ?s";
const SELECT_NAMED_GRAPHS: &str = "SELECT ?s WHERE { GRAPH ?g { ?s ?p ?o } } ORDER BY ?s";

#[tokio::test]
async fn test_default_graph_uri_selects_the_default_graph() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_DEFAULT_GRAPH)
        .add_query_param("default-graph-uri", "http://example.org/a")
        .add_query_param("default-graph-uri", "http://example.org/b")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-a
    http://example.org/in-b
    ");
}

#[tokio::test]
async fn test_named_graph_uri_selects_the_named_graphs() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_NAMED_GRAPHS)
        .add_query_param("named-graph-uri", "http://example.org/a")
        .add_query_param("named-graph-uri", "http://example.org/b")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-a
    http://example.org/in-b
    ");
}

/// The parameters describe the entire dataset, so there are no named graphs in this request.
#[tokio::test]
async fn test_default_graph_uri_hides_all_named_graphs() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_NAMED_GRAPHS)
        .add_query_param("default-graph-uri", "http://example.org/a")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    ");
}

#[tokio::test]
async fn test_default_graph_uri_takes_precedence_over_from() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param(
            "query",
            "SELECT ?s FROM <http://example.org/c> WHERE { ?s ?p ?o }",
        )
        .add_query_param("default-graph-uri", "http://example.org/a")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-a
    ");
}

#[tokio::test]
async fn test_default_graph_uri_via_post() {
    let server = graphs_server().await;

    let response = server
        .post(QUERY_PATH)
        .add_query_param("default-graph-uri", "http://example.org/a")
        .add_query_param("default-graph-uri", "http://example.org/b")
        .bytes(SELECT_DEFAULT_GRAPH.into())
        .content_type("application/sparql-query")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-a
    http://example.org/in-b
    ");
}

#[tokio::test]
async fn test_default_graph_uri_via_form() {
    let server = graphs_server().await;

    let response = server
        .post(QUERY_PATH)
        .form(&[
            ("query", SELECT_DEFAULT_GRAPH),
            ("default-graph-uri", "http://example.org/a"),
            ("default-graph-uri", "http://example.org/b"),
        ])
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-a
    http://example.org/in-b
    ");
}

#[tokio::test]
async fn test_invalid_default_graph_uri_is_bad_request() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_DEFAULT_GRAPH)
        .add_query_param("default-graph-uri", "not an IRI")
        .expect_failure()
        .await;

    insta::assert_snapshot!(render(&response), @"
    400 Bad Request
    text/plain; charset=utf-8

    Invalid IRI code point ' '
    ");
}

#[tokio::test]
async fn test_union_default_graph_queries_all_graphs() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_DEFAULT_GRAPH)
        .add_query_param("union-default-graph", "true")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-a
    http://example.org/in-b
    http://example.org/in-c
    http://example.org/in-default
    ");
}

/// Each triple pattern matches a triple of a different graph.
#[tokio::test]
async fn test_union_default_graph_joins_across_graphs() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param(
            "query",
            "PREFIX ex: <http://example.org/> \
             SELECT ?o { ex:in-default ex:p ?o . ex:in-a ex:p ?o . ex:in-b ex:p ?o }",
        )
        .add_query_param("union-default-graph", "true")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    o
    1
    ");
}

#[tokio::test]
async fn test_from_takes_precedence_over_union_default_graph() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param(
            "query",
            "SELECT ?s FROM <http://example.org/c> WHERE { ?s ?p ?o }",
        )
        .add_query_param("union-default-graph", "true")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-c
    ");
}

#[tokio::test]
async fn test_union_default_graph_via_post() {
    let server = graphs_server().await;

    let response = server
        .post(QUERY_PATH)
        .add_query_param("union-default-graph", "true")
        .bytes(SELECT_DEFAULT_GRAPH.into())
        .content_type("application/sparql-query")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-a
    http://example.org/in-b
    http://example.org/in-c
    http://example.org/in-default
    ");
}

#[tokio::test]
async fn test_union_default_graph_via_form() {
    let server = graphs_server().await;

    let response = server
        .post(QUERY_PATH)
        .form(&[
            ("query", SELECT_DEFAULT_GRAPH),
            ("union-default-graph", "true"),
        ])
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-a
    http://example.org/in-b
    http://example.org/in-c
    http://example.org/in-default
    ");
}

#[tokio::test]
async fn test_union_default_graph_named_graphs_exclude_default() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_NAMED_GRAPHS)
        .add_query_param("union-default-graph", "true")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-a
    http://example.org/in-b
    http://example.org/in-c
    ");
}

#[tokio::test]
async fn test_from_named_takes_precedence_over_union_default_graph() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param(
            "query",
            "SELECT ?s FROM NAMED <http://example.org/c> WHERE { ?s ?p ?o }",
        )
        .add_query_param("union-default-graph", "true")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    ");
}

#[tokio::test]
async fn test_server_union_default_graph_overridden_by_default_graph_uri() {
    let server = graphs_server_with_union_default_graph(true).await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_DEFAULT_GRAPH)
        .add_query_param("default-graph-uri", "http://example.org/a")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-a
    ");
}

#[tokio::test]
async fn test_server_union_default_graph_disabled_by_query_param() {
    let server = graphs_server_with_union_default_graph(true).await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_DEFAULT_GRAPH)
        .add_query_param("union-default-graph", "false")
        .add_header("accept", "text/csv")
        .await;

    insta::assert_snapshot!(render(&response), @"
    200 OK
    text/csv; charset=utf-8

    s
    http://example.org/in-default
    ");
}

#[tokio::test]
async fn test_union_default_graph_and_default_graph_uri_conflict() {
    let server = graphs_server().await;

    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", SELECT_DEFAULT_GRAPH)
        .add_query_param("union-default-graph", "true")
        .add_query_param("default-graph-uri", "http://example.org/a")
        .expect_failure()
        .await;

    insta::assert_snapshot!(render(&response), @"
    400 Bad Request
    text/plain; charset=utf-8

    default-graph-uri or named-graph-uri and union-default-graph should not be set at the same time
    ");
}
