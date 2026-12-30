//! Tests the SPARQL update endpoint in-process.

use axum::http::StatusCode;
use axum_test::TestServer;
use datafusion::execution::SessionStateBuilder;
use rdf_fusion::common::RdfFormat;
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::storage::parquet::ParquetQuadStorage;
use rdf_fusion::storage::rdf_files::RdfFileScanOptions;
use rdf_fusion::store::Store;
use rdf_fusion_web::{AppState, create_router};
use std::path::PathBuf;
use std::sync::Arc;
use url::Url;

const QUERY_PATH: &str = "/repositories/default/query";
const UPDATE_PATH: &str = "/repositories/default/update";
const DATA_PATH: &str = "/repositories/default/data";

fn create_test_server(store: Store, read_only: bool) -> TestServer {
    TestServer::new(create_router(AppState {
        store: Arc::new(store),
        read_only,
        union_default_graph: false,
    }))
}

async fn graphs_server() -> TestServer {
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
        .expect("graphs should load");
    create_test_server(store, false)
}

async fn select_csv(server: &TestServer, query: &str) -> String {
    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", query)
        .add_header("accept", "text/csv")
        .await;
    response.assert_status_ok();
    response.text().replace("\r\n", "\n")
}

async fn ask(server: &TestServer, query: &str) -> bool {
    let response = server
        .get(QUERY_PATH)
        .add_query_param("query", query)
        .add_header("accept", "application/sparql-results+json")
        .await;
    response.assert_status_ok();
    response.text().contains("\"boolean\":true")
}

#[tokio::test]
async fn test_insert_and_delete_data_direct_post() {
    let server = create_test_server(Store::new_in_memory(), false);

    let response = server
        .post(UPDATE_PATH)
        .content_type("application/sparql-update")
        .bytes(
            "INSERT DATA { <http://example.org/s> <http://example.org/p> \"hello\" }"
                .into(),
        )
        .await;
    response.assert_status(StatusCode::NO_CONTENT);
    assert!(response.as_bytes().is_empty());

    assert!(
        ask(
            &server,
            "ASK { <http://example.org/s> <http://example.org/p> \"hello\" }"
        )
        .await
    );

    let response = server
        .post(UPDATE_PATH)
        .content_type("application/sparql-update")
        .bytes(
            "DELETE DATA { <http://example.org/s> <http://example.org/p> \"hello\" }"
                .into(),
        )
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    assert!(
        !ask(
            &server,
            "ASK { <http://example.org/s> <http://example.org/p> \"hello\" }"
        )
        .await
    );
}

#[tokio::test]
async fn test_direct_post_with_utf8_charset() {
    let server = create_test_server(Store::new_in_memory(), false);

    for content_type in [
        "application/sparql-update; charset=utf-8",
        "application/sparql-update; charset=\"UTF-8\"",
    ] {
        let response = server
            .post(UPDATE_PATH)
            .content_type(content_type)
            .bytes(
                "INSERT DATA { <http://example.org/s> <http://example.org/p> \"привет\" }"
                    .into(),
            )
            .await;
        response.assert_status(StatusCode::NO_CONTENT);
    }

    assert!(
        ask(
            &server,
            "ASK { <http://example.org/s> <http://example.org/p> \"привет\" }"
        )
        .await
    );
}

#[tokio::test]
async fn test_update_via_form_post() {
    let server = create_test_server(Store::new_in_memory(), false);

    let response = server
        .post(UPDATE_PATH)
        .form(&[(
            "update",
            "INSERT DATA { <http://example.org/alice> <http://example.org/name> \"Alice\" }",
        )])
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    assert!(
        ask(
            &server,
            "ASK { <http://example.org/alice> <http://example.org/name> \"Alice\" }"
        )
        .await
    );
}

#[tokio::test]
async fn test_update_multi_operation_script() {
    let server = create_test_server(Store::new_in_memory(), false);

    let script = "\
        PREFIX ex: <http://example.org/> \
        INSERT DATA { ex:a ex:val 1 . ex:b ex:val 2 } ; \
        DELETE { ?s ex:val 1 } INSERT { ?s ex:val 10 } WHERE { ?s ex:val 1 }";

    let response = server
        .post(UPDATE_PATH)
        .content_type("application/sparql-update")
        .bytes(script.into())
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    let csv = select_csv(
        &server,
        "SELECT ?s ?v WHERE { ?s <http://example.org/val> ?v } ORDER BY ?s",
    )
    .await;
    assert_eq!(
        csv,
        "s,v\nhttp://example.org/a,10\nhttp://example.org/b,2\n"
    );
}

#[tokio::test]
async fn test_update_using_graph_uri_direct_post() {
    let server = graphs_server().await;

    let response = server
        .post(UPDATE_PATH)
        .add_query_param("using-graph-uri", "http://example.org/a")
        .add_query_param("using-graph-uri", "http://example.org/b")
        .content_type("application/sparql-update")
        .bytes(
            "INSERT { GRAPH <http://example.org/out> { ?s <http://example.org/copied> 1 } } \
             WHERE { ?s <http://example.org/p> 1 }"
                .into(),
        )
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    let csv = select_csv(
        &server,
        "SELECT ?s WHERE { GRAPH <http://example.org/out> { ?s <http://example.org/copied> 1 } } ORDER BY ?s",
    )
    .await;
    assert_eq!(csv, "s\nhttp://example.org/in-a\nhttp://example.org/in-b\n");
}

#[tokio::test]
async fn test_update_using_named_graph_uri_direct_post() {
    let server = graphs_server().await;

    let response = server
        .post(UPDATE_PATH)
        .add_query_param("using-named-graph-uri", "http://example.org/b")
        .content_type("application/sparql-update")
        .bytes(
            "INSERT { GRAPH <http://example.org/out> { ?s <http://example.org/copied> 1 } } \
             WHERE { GRAPH ?g { ?s <http://example.org/p> 1 } }"
                .into(),
        )
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    let csv = select_csv(
        &server,
        "SELECT ?s WHERE { GRAPH <http://example.org/out> { ?s <http://example.org/copied> 1 } } ORDER BY ?s",
    )
    .await;
    assert_eq!(csv, "s\nhttp://example.org/in-b\n");
}

#[tokio::test]
async fn test_update_using_dataset_via_form_post() {
    let server = graphs_server().await;

    let response = server
        .post(UPDATE_PATH)
        .form(&[
            (
                "update",
                "INSERT { GRAPH <http://example.org/out> { ?s <http://example.org/from> ?src } } \
                 WHERE { \
                     { ?s <http://example.org/p> 1 . BIND(\"default\" AS ?src) } \
                     UNION \
                     { GRAPH ?g { ?s <http://example.org/p> 1 } . BIND(STR(?g) AS ?src) } \
                 }",
            ),
            ("using-graph-uri", "http://example.org/a"),
            ("using-named-graph-uri", "http://example.org/c"),
        ])
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    let csv = select_csv(
        &server,
        "SELECT ?s ?src WHERE { GRAPH <http://example.org/out> { ?s <http://example.org/from> ?src } } ORDER BY ?s",
    )
    .await;
    assert_eq!(
        csv,
        "s,src\nhttp://example.org/in-a,default\nhttp://example.org/in-c,http://example.org/c\n"
    );
}

#[tokio::test]
async fn test_update_dataset_conflict_is_bad_request() {
    let server = graphs_server().await;

    let with_response = server
        .post(UPDATE_PATH)
        .add_query_param("using-graph-uri", "http://example.org/a")
        .content_type("application/sparql-update")
        .bytes(
            "WITH <http://example.org/b> \
             DELETE { ?s <http://example.org/p> 1 } \
             WHERE { ?s <http://example.org/p> 1 }"
                .into(),
        )
        .expect_failure()
        .await;
    with_response.assert_status(StatusCode::BAD_REQUEST);

    let using_response = server
        .post(UPDATE_PATH)
        .add_query_param("using-named-graph-uri", "http://example.org/a")
        .content_type("application/sparql-update")
        .bytes(
            "DELETE { ?s <http://example.org/p> 1 } \
             USING <http://example.org/b> \
             WHERE { ?s <http://example.org/p> 1 }"
                .into(),
        )
        .expect_failure()
        .await;
    using_response.assert_status(StatusCode::BAD_REQUEST);

    let using_named_response = server
        .post(UPDATE_PATH)
        .form(&[
            (
                "update",
                "DELETE { GRAPH <http://example.org/b> { ?s <http://example.org/p> 1 } } \
                 USING NAMED <http://example.org/b> \
                 WHERE { GRAPH ?g { ?s <http://example.org/p> 1 } }",
            ),
            ("using-graph-uri", "http://example.org/a"),
        ])
        .expect_failure()
        .await;
    using_named_response.assert_status(StatusCode::BAD_REQUEST);

    // Ensure none of the conflicting updates modified the store.
    assert!(
        ask(
            &server,
            "ASK { GRAPH <http://example.org/b> { <http://example.org/in-b> <http://example.org/p> 1 } }"
        )
        .await
    );
}

#[tokio::test]
async fn test_update_base_uri_resolution() {
    let server = create_test_server(Store::new_in_memory(), false);

    let response = server
        .post(UPDATE_PATH)
        .add_header("host", "example.test")
        .content_type("application/sparql-update")
        .bytes(
            "INSERT DATA { <http://example.org/s> <http://example.org/p> <item> }".into(),
        )
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    assert!(
        ask(
            &server,
            "ASK { <http://example.org/s> <http://example.org/p> <http://example.test/repositories/default/item> }"
        )
        .await
    );

    // Explicit BASE declaration in the update overrides the request base IRI.
    let response = server
        .post(UPDATE_PATH)
        .add_header("host", "example.test")
        .content_type("application/sparql-update")
        .bytes(
            "BASE <http://custom.example/ns/> \
             INSERT DATA { <http://example.org/s> <http://example.org/p> <other> }"
                .into(),
        )
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    assert!(
        ask(
            &server,
            "ASK { <http://example.org/s> <http://example.org/p> <http://custom.example/ns/other> }"
        )
        .await
    );
}

#[tokio::test]
async fn test_read_only_server_is_forbidden() {
    let server = create_test_server(Store::new_in_memory(), true);

    let post_response = server
        .post(UPDATE_PATH)
        .content_type("application/sparql-update")
        .bytes("INSERT DATA { <http://example.org/s> <http://example.org/p> 1 }".into())
        .expect_failure()
        .await;
    post_response.assert_status(StatusCode::FORBIDDEN);

    let get_response = server.get(UPDATE_PATH).expect_failure().await;
    get_response.assert_status(StatusCode::FORBIDDEN);

    assert!(!ask(&server, "ASK { ?s ?p ?o }").await);
}

#[tokio::test]
async fn test_read_only_parquet_storage_is_forbidden() {
    let parquet_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/data/spiderman.parquet")
        .canonicalize()
        .expect("spiderman.parquet should exist");
    let url = Url::from_file_path(parquet_path).expect("valid file URL");

    let loading_state = SessionStateBuilder::new().build();
    let storage = ParquetQuadStorage::builder(url)
        .with_encoding(QuadStorageEncodingName::String)
        .build(&loading_state)
        .await
        .expect("parquet storage should open");

    let context = RdfFusionContextBuilder::new()
        .with_storage(Arc::new(storage))
        .build()
        .expect("context should build");
    let store = Store::new(context);
    assert!(store.is_read_only());

    // Even when `AppState.read_only` is false, a read-only storage must reject updates and uploads.
    let server = create_test_server(store, false);

    let update_response = server
        .post(UPDATE_PATH)
        .content_type("application/sparql-update")
        .bytes("CLEAR ALL".into())
        .expect_failure()
        .await;
    update_response.assert_status(StatusCode::FORBIDDEN);

    let data_response = server
        .post(DATA_PATH)
        .content_type("text/turtle")
        .bytes("<http://example.org/s> <http://example.org/p> 1 .".into())
        .expect_failure()
        .await;
    data_response.assert_status(StatusCode::FORBIDDEN);

    let get_response = server.get(UPDATE_PATH).expect_failure().await;
    get_response.assert_status(StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn test_get_update_service_description_and_bad_get_update() {
    let server = create_test_server(Store::new_in_memory(), false);

    let desc_response = server
        .get(UPDATE_PATH)
        .add_header("accept", "text/turtle")
        .await;
    desc_response.assert_status_ok();
    desc_response.assert_text_contains("SPARQL11Update");

    let bad_get = server
        .get(UPDATE_PATH)
        .add_query_param("update", "CLEAR ALL")
        .expect_failure()
        .await;
    bad_get.assert_status(StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn test_invalid_update_requests() {
    let server = create_test_server(Store::new_in_memory(), false);

    // Missing Content-Type header
    let response = server
        .post(UPDATE_PATH)
        .bytes("update=CLEAR%20ALL".into())
        .expect_failure()
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);

    // Wrong media type
    for wrong_ct in ["text/plain", "application/sparql-query"] {
        let response = server
            .post(UPDATE_PATH)
            .content_type(wrong_ct)
            .bytes("CLEAR ALL".into())
            .expect_failure()
            .await;
        response.assert_status(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    // Non-UTF-8 charset parameter
    let response = server
        .post(UPDATE_PATH)
        .content_type("application/sparql-update; charset=UTF-16")
        .bytes("CLEAR ALL".into())
        .expect_failure()
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);

    // Invalid UTF-8 bytes
    let response = server
        .post(UPDATE_PATH)
        .content_type("application/sparql-update")
        .bytes(vec![0xFF, 0xFE, 0x00, 0x43].into())
        .expect_failure()
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);

    // Empty direct body
    let response = server
        .post(UPDATE_PATH)
        .content_type("application/sparql-update")
        .bytes("   ".into())
        .expect_failure()
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);

    // Missing update parameter in form body
    let response = server
        .post(UPDATE_PATH)
        .content_type("application/x-www-form-urlencoded")
        .bytes("using-graph-uri=http%3A%2F%2Fexample.org%2Fa".into())
        .expect_failure()
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);

    // Empty update parameter in form body
    let response = server
        .post(UPDATE_PATH)
        .content_type("application/x-www-form-urlencoded")
        .bytes("update=%20%20".into())
        .expect_failure()
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);

    // Duplicate update parameters in form body
    let response = server
        .post(UPDATE_PATH)
        .content_type("application/x-www-form-urlencoded")
        .bytes("update=CLEAR%20NAMED&update=CLEAR%20DEFAULT".into())
        .expect_failure()
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);

    // Invalid IRI in using-graph-uri
    let response = server
        .post(UPDATE_PATH)
        .add_query_param("using-graph-uri", "not an IRI")
        .content_type("application/sparql-update")
        .bytes("CLEAR ALL".into())
        .expect_failure()
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);

    // Syntax error
    let response = server
        .post(UPDATE_PATH)
        .content_type("application/sparql-update")
        .bytes("CLEAR XYZ".into())
        .expect_failure()
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);
}
