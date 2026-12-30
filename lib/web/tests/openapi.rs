//! Smoke tests for the Swagger UI and OpenAPI specification endpoints.

use axum::http::StatusCode;
use axum_test::TestServer;
use rdf_fusion::store::Store;
use rdf_fusion_web::{AppState, create_router};
use std::sync::Arc;

fn create_test_server() -> TestServer {
    TestServer::new(create_router(AppState {
        store: Arc::new(Store::new_in_memory()),
        read_only: false,
        union_default_graph: false,
    }))
}

#[tokio::test]
async fn test_root_leads_to_swagger_ui() {
    let server = create_test_server();

    let response = server.get("/").await;
    response.assert_status(StatusCode::TEMPORARY_REDIRECT);
    let location = response.header("location");

    let response = server.get(location.to_str().unwrap()).await;
    response.assert_status_ok();
    response.assert_text_contains("swagger-ui");
}

#[tokio::test]
async fn test_openapi_spec_is_served() {
    let server = create_test_server();

    let response = server.get("/openapi.json").await;
    response.assert_status_ok();
    assert!(
        response
            .header("content-type")
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );
    response.assert_text_contains("\"openapi\"");
    response.assert_text_contains("\"/repositories/default/query\"");
    response.assert_text_contains("\"/repositories/default/update\"");
    response.assert_text_contains("\"/repositories/default/data\"");
}
