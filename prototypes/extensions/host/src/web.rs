//! Serves the HTTP handlers of extensions together with the HTTP API of RDF Fusion.

use crate::engine::Engine;
use async_trait::async_trait;
use axum::Router;
use axum::body::Body as AxumBody;
use axum::extract::Request as AxumRequest;
use axum::response::{IntoResponse, Redirect};
use axum::routing::{any, get};
use futures::TryStreamExt;
use http::{StatusCode, Uri, header};
use rdf_fusion_ext_sdk::http::{Body, HttpClient, HttpHandler, Request, Response};
use rdf_fusion_ext_sdk::object::FfiError;
use rdf_fusion_web::AppState;
use std::convert::Infallible;
use std::sync::Arc;
use tower::ServiceExt;

/// All handlers are below this path, such that they cannot replace a route of RDF Fusion.
pub const EXTENSIONS_PATH: &str = "/extensions";

/// Creates the routes of RDF Fusion and of the `engine`'s extensions.
pub fn create_router(engine: &Engine, state: AppState) -> Router {
    let api = rdf_fusion_web::create_router(state);
    // Without handlers, this is the router of RDF Fusion and there is no overhead.
    let mut router = api.clone();
    let client: Arc<dyn HttpClient> = Arc::new(RouterClient(api));
    for (name, handler) in engine.http_handlers() {
        let prefix = format!("{EXTENSIONS_PATH}/{name}");
        let target = format!("{name}/");
        let handler = Arc::clone(handler);
        let client = Arc::clone(&client);
        let length = prefix.len();
        let handle = any(move |request: AxumRequest| {
            handle(Arc::clone(&handler), Arc::clone(&client), length, request)
        });
        router = router
            // Relative links of an application require the slash. The target is relative as well, as
            // a reverse proxy may use another prefix.
            .route(&prefix, get(async move || Redirect::temporary(&target)))
            .route(&format!("{prefix}/"), handle.clone())
            .route(&format!("{prefix}/{{*path}}"), handle);
    }
    router
}

/// Returns whether `name` is valid as a segment of a path.
pub fn is_valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

async fn handle(
    handler: Arc<dyn HttpHandler>,
    client: Arc<dyn HttpClient>,
    prefix_length: usize,
    request: AxumRequest,
) -> axum::response::Response {
    let mut request = request.map(import_body);
    let path = request.uri().path_and_query().map(|path| path.as_str());
    let path = path
        .and_then(|path| path.get(prefix_length..))
        .unwrap_or("/");
    let Ok(uri) = Uri::try_from(path) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    *request.uri_mut() = uri;
    match handler.handle(request, client).await {
        Ok(mut response) => {
            // The server decides how the body is transferred.
            for name in [
                header::CONNECTION,
                header::TRANSFER_ENCODING,
                header::CONTENT_LENGTH,
            ] {
                response.headers_mut().remove(name);
            }
            response.map(export_body)
        }
        Err(error) => {
            // The message may contain internal details.
            tracing::error!("An extension failed to answer a request: {error}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

fn import_body(body: AxumBody) -> Body {
    let stream = body.into_data_stream();
    Body::from_stream(stream.map_err(|error| error.to_string().into()))
}

fn export_body(body: Body) -> AxumBody {
    AxumBody::from_stream(body.into_stream())
}

/// Calls a router without a network connection.
#[derive(Debug)]
struct RouterClient(Router);

#[async_trait]
impl HttpClient for RouterClient {
    async fn send(&self, request: Request) -> Result<Response, FfiError> {
        let result: Result<_, Infallible> =
            self.0.clone().oneshot(request.map(export_body)).await;
        let Ok(response) = result;
        Ok(response.map(import_body))
    }
}
