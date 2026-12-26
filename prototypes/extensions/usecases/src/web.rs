//! Use case 11: an HTTP API. It shows how an extension queries the data and streams results.

use async_trait::async_trait;
use http::{Method, StatusCode, header};
use rdf_fusion_common::DFResult;
use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::http::{Body, HttpClient, HttpHandler, Request, Response};
use rdf_fusion_ext_sdk::object::FfiError;
use serde_json::{Value, json};
use std::sync::Arc;

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    let handler = Arc::new(Statistics);
    registrar
        .http_handlers
        .push(("statistics".to_owned(), handler));
    Ok(())
}

/// - `GET /classes`: the number of instances of each class as JSON
/// - `GET /export`: all triples of the default graph as N-Triples
/// - `POST /echo`: returns the body, for tests
/// - `GET /panic`: panics, for tests
#[derive(Debug)]
struct Statistics;

#[async_trait]
impl HttpHandler for Statistics {
    async fn handle(
        &self,
        request: Request,
        host: Arc<dyn HttpClient>,
    ) -> Result<Response, FfiError> {
        match (request.method(), request.uri().path()) {
            (&Method::GET, "/classes") => classes(host.as_ref()).await,
            (&Method::GET, "/export") => {
                // The body is passed on without collecting it.
                let query = "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }";
                sparql(host.as_ref(), query, "application/n-triples").await
            }
            (&Method::POST, "/echo") => Ok(Response::new(request.into_body())),
            (&Method::GET, "/panic") => panic!("requested"),
            _ => {
                let mut response = Response::new(Body::from("Not found"));
                *response.status_mut() = StatusCode::NOT_FOUND;
                Ok(response)
            }
        }
    }
}

async fn sparql(
    host: &dyn HttpClient,
    query: &str,
    accept: &str,
) -> Result<Response, FfiError> {
    let request = http::Request::post("/repositories/default/query")
        .header(header::CONTENT_TYPE, "application/sparql-query")
        .header(header::ACCEPT, accept)
        .body(Body::from(query.to_owned()))
        .map_err(|error| error.to_string())?;
    host.send(request).await
}

async fn classes(host: &dyn HttpClient) -> Result<Response, FfiError> {
    let query = "SELECT ?class (COUNT(*) AS ?count) { ?s a ?class }
        GROUP BY ?class ORDER BY DESC(?count) ?class LIMIT 100";
    let response = sparql(host, query, "application/sparql-results+json").await?;
    if !response.status().is_success() {
        return Ok(response);
    }
    let body = response.into_body().read(1024 * 1024).await?;
    let results: Value =
        serde_json::from_slice(&body).map_err(|error| error.to_string())?;
    let classes = results["results"]["bindings"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| {
            let count = row["count"]["value"].as_str().unwrap_or_default();
            json!({
                "class": row["class"]["value"],
                "count": count.parse::<u64>().unwrap_or_default(),
            })
        })
        .collect::<Vec<_>>();
    let mut response = Response::new(Body::from(json!(classes).to_string()));
    let json = header::HeaderValue::from_static("application/json");
    response.headers_mut().insert(header::CONTENT_TYPE, json);
    Ok(response)
}
