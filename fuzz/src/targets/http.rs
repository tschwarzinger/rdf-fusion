//! Sends malformed requests to the HTTP server.

use crate::case::{Minimize, Part, parse_quads, quad_lines, write_section};
use crate::engine::EngineSpec;
use crate::extension::Extensions;
use crate::failure::{Failure, FailureKind};
use crate::generate::data::Vocabulary;
use crate::rng::Rng;
use crate::targets::parser::mutate_text;
use crate::targets::rdf::mutate_bytes;
use crate::targets::{generate_query, internal_error};
use axum::body::Body;
use axum::http::Request;
use rdf_fusion_web::{AppState, create_router};
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Write};
use std::sync::Arc;
use tower::ServiceExt;

/// A request that may be malformed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HttpRequest {
    pub method: String,
    /// The path including the query string.
    pub uri: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// Requests that are sent to the same server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HttpCase {
    /// The dataset in N-Quads.
    pub data: Vec<String>,
    pub requests: Vec<HttpRequest>,
}

const MEDIA_TYPES: &[&str] = &[
    "application/sparql-query",
    "application/x-www-form-urlencoded",
    "application/sparql-results+json",
    "application/sparql-results+xml",
    "text/csv",
    "text/tab-separated-values",
    "text/turtle",
    "text/turtle; charset=utf-8",
    "application/trig",
    "application/n-triples",
    "application/n-quads",
    "application/rdf+xml",
    "application/ld+json",
    "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
    "*/*",
    "text/*;q=0",
    "application/json;q=2",
    "",
    ";",
    "a/b/c",
    "é/x",
];

impl HttpCase {
    /// Generates a case.
    pub fn generate(rng: &mut Rng, extensions: &Extensions) -> Self {
        let vocabulary = Vocabulary::new(extensions);
        let data = quad_lines(&vocabulary.dataset(rng));
        let requests = (0..rng.between(1, 3))
            .map(|_| generate_request(rng, extensions, &vocabulary))
            .collect();
        Self { data, requests }
    }

    /// Runs the case.
    pub async fn run(&self, extensions: &Extensions) -> Result<(), Failure> {
        let store = EngineSpec::memory()
            .create_store(&parse_quads(&self.data), extensions)
            .await
            .map_err(|e| internal_error("create store", format!("{e:#}")))?;
        let router = create_router(AppState {
            store: Arc::new(store),
            read_only: false,
            union_default_graph: false,
        });
        for request in &self.requests {
            let mut builder = Request::builder()
                .method(request.method.as_str())
                .uri(&request.uri);
            for (name, value) in &request.headers {
                builder = builder.header(name, value.as_bytes());
            }
            // An HTTP server cannot create such a request either.
            let Ok(http_request) = builder.body(Body::from(request.body.clone())) else {
                continue;
            };
            let response = router
                .clone()
                .oneshot(http_request)
                .await
                .map_err(|e| internal_error("router", e))?;
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .map_err(|e| internal_error("body", e))?;
            let text = String::from_utf8_lossy(&body);
            if status.is_server_error()
                && !text.contains("not implemented")
                && !text.contains("not yet been implemented")
            {
                return Err(Failure::new(
                    FailureKind::InternalError,
                    "server error",
                    format!("{status}: {text}"),
                ));
            }
        }
        Ok(())
    }
}

fn generate_request(
    rng: &mut Rng,
    extensions: &Extensions,
    vocabulary: &Vocabulary,
) -> HttpRequest {
    let method = *rng.pick(&[
        "GET", "GET", "POST", "POST", "POST", "PUT", "HEAD", "OPTIONS",
    ]);
    let mut path = (*rng.pick(&[
        "/repositories/default/query",
        "/repositories/default/query",
        "/repositories/default/query",
        "/repositories/default/data",
        "/repositories/default/data",
        "/repositories//query",
        "/repositories/default/query/",
        "/app",
        "/",
    ]))
    .to_owned();

    let mut query = generate_query(rng, extensions);
    if rng.chance(40) {
        query = mutate_text(rng, &query);
    }
    let mut parameters = Vec::new();
    for _ in 0..rng.below(4) {
        let name = *rng.pick(&[
            "query",
            "query",
            "default-graph-uri",
            "named-graph-uri",
            "union-default-graph",
            "update",
            "",
        ]);
        let value = match name {
            "query" => query.clone(),
            "union-default-graph" => (*rng.pick(&["true", "false", "1", ""])).to_owned(),
            _ => (*rng.pick(&["http://example.org/g1", "", "a b", "\u{0}", "http://["]))
                .to_owned(),
        };
        parameters.push(format!("{name}={}", percent_encode(rng, &value)));
    }
    let parameters = parameters.join("&");

    let mut headers = Vec::new();
    let content_type = *rng.pick(MEDIA_TYPES);
    if rng.chance(90) {
        headers.push(("content-type".to_owned(), content_type.to_owned()));
    }
    if rng.chance(70) {
        headers.push(("accept".to_owned(), (*rng.pick(MEDIA_TYPES)).to_owned()));
    }
    if rng.chance(5) {
        headers.push(("content-length".to_owned(), "7".to_owned()));
    }

    let mut body = match rng.below(4) {
        0 => query.into_bytes(),
        1 => parameters.clone().into_bytes(),
        2 => quad_lines(&vocabulary.dataset(rng)).join("\n").into_bytes(),
        _ => Vec::new(),
    };
    if rng.chance(20) {
        mutate_bytes(rng, &mut body);
    }
    if rng.chance(60) && !parameters.is_empty() {
        let _ = write!(path, "?{parameters}");
    }
    HttpRequest {
        method: method.to_owned(),
        uri: path,
        headers,
        body,
    }
}

/// Encodes a parameter. Sometimes, the encoding is not valid.
fn percent_encode(rng: &mut Rng, value: &str) -> String {
    let mut result = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() {
            result.push(char::from(byte));
        } else {
            let _ = write!(result, "%{byte:02X}");
        }
    }
    if rng.chance(5) {
        result.push_str(rng.pick(&["%", "%F", "%FF", "%C3", "&&=", "+"]));
    }
    result
}

impl Minimize for HttpCase {
    fn parts(&self) -> Vec<Part> {
        let mut result = vec![
            Part::Items(
                self.requests
                    .iter()
                    .map(|r| serde_json::to_string(r).expect("Can be serialized"))
                    .collect(),
            ),
            Part::Items(self.data.clone()),
        ];
        for request in &self.requests {
            result.push(Part::Items(
                request
                    .headers
                    .iter()
                    .map(|h| serde_json::to_string(h).expect("Can be serialized"))
                    .collect(),
            ));
            result.push(Part::Text(request.uri.clone()));
            result.push(Part::Text(
                request.body.iter().map(|b| char::from(*b)).collect(),
            ));
        }
        result
    }

    fn with_part(&self, index: usize, part: Part) -> Option<Self> {
        fn parse<T: for<'a> Deserialize<'a>>(items: &[String]) -> Option<Vec<T>> {
            items
                .iter()
                .map(|item| serde_json::from_str(item).ok())
                .collect()
        }

        let mut result = self.clone();
        match (index, part) {
            (0, Part::Items(requests)) => result.requests = parse(&requests)?,
            (1, Part::Items(data)) => result.data = data,
            (_, part) => {
                let request = result.requests.get_mut((index - 2) / 3)?;
                match ((index - 2) % 3, part) {
                    (0, Part::Items(headers)) => request.headers = parse(&headers)?,
                    (1, Part::Text(uri)) => request.uri = uri,
                    (2, Part::Text(body)) => {
                        request.body = body.chars().map(|c| c as u8).collect();
                    }
                    _ => return None,
                }
            }
        }
        Some(result)
    }
}

impl Display for HttpCase {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_section(f, "Data", &self.data)?;
        for request in &self.requests {
            let headers = request
                .headers
                .iter()
                .map(|(name, value)| format!("{name}: {value}"));
            let body = [String::new(), request.body.escape_ascii().to_string()];
            write_section(
                f,
                &format!("{} {}", request.method, request.uri),
                headers.chain(body),
            )?;
        }
        Ok(())
    }
}
