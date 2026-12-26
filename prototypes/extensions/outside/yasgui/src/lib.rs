//! Serves YASGUI for the SPARQL endpoint of the host at `/extensions/yasgui/`.

use async_trait::async_trait;
use http::{HeaderValue, Method, StatusCode, header};
use rdf_fusion_ext_core::extension::Handlers;
use rdf_fusion_ext_core::http::{Body, HttpClient, HttpHandler, Request, Response};
use rdf_fusion_ext_core::object::FfiError;
use serde_json::Value;
use std::sync::Arc;

rdf_fusion_ext_core::export_web_extension!("yasgui", register);

fn register() -> Result<Handlers, FfiError> {
    Ok(vec![("yasgui".to_owned(), Arc::new(Yasgui))])
}

macro_rules! yasgui {
    ($file:literal) => {
        include_bytes!(concat!("../node_modules/@zazuko/yasgui/build/", $file))
    };
}

/// The files are part of the library, so requests cannot access the file system.
fn asset(path: &str) -> Option<(&'static str, &'static [u8])> {
    Some(match path {
        "/" => (
            "text/html; charset=utf-8",
            include_bytes!("../assets/index.html"),
        ),
        "/app.js" => ("text/javascript", include_bytes!("../assets/app.js")),
        "/yasgui.min.js" => ("text/javascript", yasgui!("yasgui.min.js")),
        "/yasgui.min.css" => ("text/css", yasgui!("yasgui.min.css")),
        _ => return None,
    })
}

/// The page may only connect to the server that it comes from.
const SECURITY_POLICY: &str = "default-src 'self'; style-src 'self' 'unsafe-inline'; \
    img-src 'self' data:; font-src 'self' data:; frame-ancestors 'self'";

#[derive(Debug)]
struct Yasgui;

#[async_trait]
impl HttpHandler for Yasgui {
    async fn handle(
        &self,
        request: Request,
        host: Arc<dyn HttpClient>,
    ) -> Result<Response, FfiError> {
        if !matches!(*request.method(), Method::GET | Method::HEAD) {
            return Ok(status(StatusCode::METHOD_NOT_ALLOWED));
        }
        let (class, property) = (
            "SELECT DISTINCT ?term { ?s a ?term",
            "SELECT DISTINCT ?term { ?s ?term ?o",
        );
        match request.uri().path() {
            "/complete/class" => complete(&request, host.as_ref(), class).await,
            "/complete/property" => complete(&request, host.as_ref(), property).await,
            path => Ok(match asset(path) {
                Some((content_type, content)) => ok(content_type, Body::from(content)),
                None => status(StatusCode::NOT_FOUND),
            }),
        }
    }
}

fn status(status: StatusCode) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    response
}

fn ok(content_type: &'static str, body: Body) -> Response {
    let mut response = Response::new(body);
    let headers = response.headers_mut();
    for (name, value) in [
        (header::CONTENT_TYPE, content_type),
        (header::CONTENT_SECURITY_POLICY, SECURITY_POLICY),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::CACHE_CONTROL, "no-cache"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    response
}

/// Returns the IRIs that contain the parameter `text` as a JSON array.
async fn complete(
    request: &Request,
    host: &dyn HttpClient,
    query: &str,
) -> Result<Response, FfiError> {
    let text = parameter(request.uri().query().unwrap_or_default(), "text");
    // The text comes from the client, so it must be escaped. The escapes of JSON that are used for
    // strings (`\"`, `\\`, `\n`, `\uXXXX`, etc.) are also valid in SPARQL.
    let text = Value::from(text.trim_start_matches('<').to_lowercase());
    let query = format!(
        "{query} FILTER(CONTAINS(LCASE(STR(?term)), {text})) }} ORDER BY ?term LIMIT 50"
    );
    let request = http::Request::post("/repositories/default/query")
        .header(header::CONTENT_TYPE, "application/sparql-query")
        .header(header::ACCEPT, "application/sparql-results+json")
        .body(Body::from(query))
        .map_err(|error| error.to_string())?;
    let response = host.send(request).await?;
    if !response.status().is_success() {
        return Ok(response);
    }
    let body = response.into_body().read(1024 * 1024).await?;
    let results: Value =
        serde_json::from_slice(&body).map_err(|error| error.to_string())?;
    let terms = results["results"]["bindings"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| row["term"]["value"].clone())
        .collect::<Value>();
    Ok(ok("application/json", Body::from(terms.to_string())))
}

/// Returns the decoded value of a parameter in a query string.
fn parameter(query: &str, name: &str) -> String {
    let value = query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find_map(|(key, value)| (key == name).then_some(value))
        .unwrap_or_default();
    let mut bytes = Vec::with_capacity(value.len());
    let mut rest = value.as_bytes();
    while let [first, tail @ ..] = rest {
        rest = tail;
        let decoded = tail
            .get(..2)
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        bytes.push(match (first, decoded) {
            (b'%', Some(byte)) => {
                rest = &tail[2..];
                byte
            }
            (b'+', _) => b' ',
            (byte, _) => *byte,
        });
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_parameters() {
        assert_eq!(parameter("a=1&text=x%22+%C3%A4%", "text"), "x\" ä%");
        assert_eq!(parameter("text", "text"), "");
    }
}
