use crate::test::{Test, TestOutcome};
use crate::w3c::files::{W3CTestRuntime, guess_rdf_format};
use crate::w3c::manifest::{ProtocolRequest, ProtocolRequestBody};
use crate::w3c::{StoreConfig, StoreFactory};
use anyhow::{Context, Result, bail, ensure};
use axum::http::header::{CONTENT_TYPE, HeaderName, HeaderValue};
use axum::http::{Method, StatusCode};
use axum_test::TestServer;
use oxrdfio::{RdfFormat, RdfParser};
use rdf_fusion::storage::rdf_files::RdfFileSourceConfig;
use rdf_fusion_web::{AppState, create_router};
use sparesults::{QueryResultsFormat, QueryResultsParser, SliceQueryResultsParserOutput};
use std::sync::Arc;
use tokio_util::bytes::Bytes;

const QUERY_ENDPOINT: &str = "/repositories/default/query";
const UPDATE_ENDPOINT: &str = "/repositories/default/update";

pub struct W3CSparqlProtocolTest {
    pub id: String,
    pub name: Option<String>,
    pub test_data: crate::w3c::manifest::Test,
    pub store_factory: StoreFactory,
    pub runtime: W3CTestRuntime,
}

#[async_trait::async_trait]
impl Test for W3CSparqlProtocolTest {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    async fn run(&self) -> Result<TestOutcome> {
        let result = self.execute().await;
        Ok(match result {
            Ok(()) => TestOutcome::Success,
            Err(e) => TestOutcome::Failed(e),
        })
    }
}

impl W3CSparqlProtocolTest {
    async fn execute(&self) -> Result<()> {
        let named_graphs = self
            .test_data
            .graph_data
            .iter()
            .map(|(name, url)| {
                Ok((
                    name.clone(),
                    RdfFileSourceConfig {
                        url: url::Url::parse(url)?,
                        format: guess_rdf_format(url)?,
                    },
                ))
            })
            .collect::<Result<Vec<_>>>()?;

        let store = (self.store_factory)(StoreConfig {
            builder: None,
            runtime_env: self.runtime.fresh_env(),
            default_graphs: Vec::new(),
            named_graphs,
        })
        .await?;

        let server = TestServer::new(create_router(AppState {
            store: Arc::new(store),
            read_only: false,
            union_default_graph: false,
        }));

        ensure!(
            !self.test_data.protocol_requests.is_empty(),
            "Protocol test {} has no requests",
            self.id
        );

        for req in &self.test_data.protocol_requests {
            execute_request(&server, &self.id, req).await?;
        }

        Ok(())
    }
}

async fn execute_request(
    server: &TestServer,
    test_id: &str,
    req: &ProtocolRequest,
) -> Result<()> {
    let suffix = req
        .absolute_path
        .strip_prefix("/sparql/")
        .with_context(|| {
            format!("Unexpected protocol test path: {}", req.absolute_path)
        })?;
    let endpoint = if is_update_request(test_id, req) {
        UPDATE_ENDPOINT
    } else {
        QUERY_ENDPOINT
    };
    let path = format!("{endpoint}{suffix}");

    let method = Method::from_bytes(req.method.as_bytes())
        .with_context(|| format!("Invalid HTTP method: {}", req.method))?;
    let mut request = server.method(method, &path);

    for (name, value) in &req.headers {
        let header_name = HeaderName::from_bytes(name.as_bytes())
            .with_context(|| format!("Invalid header name: {name}"))?;
        let header_value = HeaderValue::from_str(value)
            .with_context(|| format!("Invalid header value: {value}"))?;
        request = request.add_header(header_name, header_value);
    }

    if let Some(body) = &req.body {
        request = request.bytes(encode_body(body)?);
    }

    let response = request.await;
    let status = response.status_code();

    if !req.expected_status.is_empty() {
        let status_ok = req
            .expected_status
            .iter()
            .any(|expected| matches_status_class(status, expected.as_str()));
        ensure!(
            status_ok,
            "Unexpected HTTP status {status} for {} {} (expected one of {:?}), body: {}",
            req.method,
            req.absolute_path,
            req.expected_status,
            String::from_utf8_lossy(response.as_bytes()),
        );
    }

    if let Some(expected_format) = &req.expected_format {
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .context("Missing Content-Type header in response")?
            .to_str()
            .context("Non-ASCII Content-Type header in response")?;
        let media_type = content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let body = response.as_bytes();

        match expected_format.as_str() {
            "boolean" => {
                let format = QueryResultsFormat::from_media_type(&media_type)
                    .with_context(|| {
                        format!("Unsupported boolean result Content-Type: {content_type}")
                    })?;
                ensure!(
                    matches!(format, QueryResultsFormat::Xml | QueryResultsFormat::Json),
                    "Expected XML or JSON for boolean result, got {content_type}"
                );
                let parsed = QueryResultsParser::from_format(format)
                    .for_slice(body.as_ref())
                    .with_context(|| {
                        format!(
                            "Failed to parse boolean result: {}",
                            String::from_utf8_lossy(body)
                        )
                    })?;
                let SliceQueryResultsParserOutput::Boolean(actual) = parsed else {
                    bail!("Expected boolean SPARQL result, got solutions");
                };
                if let Some(expected) = req.expected_boolean {
                    ensure!(
                        actual == expected,
                        "Expected boolean result {expected}, got {actual}"
                    );
                }
            }
            "tabular" => {
                let format = QueryResultsFormat::from_media_type(&media_type)
                    .with_context(|| {
                        format!("Unsupported tabular result Content-Type: {content_type}")
                    })?;
                ensure!(
                    matches!(
                        format,
                        QueryResultsFormat::Xml
                            | QueryResultsFormat::Json
                            | QueryResultsFormat::Csv
                            | QueryResultsFormat::Tsv
                    ),
                    "Expected XML, JSON, CSV, or TSV for tabular result, got {content_type}"
                );
            }
            "RDF" => {
                let format =
                    RdfFormat::from_media_type(&media_type).with_context(|| {
                        format!("Unsupported RDF result Content-Type: {content_type}")
                    })?;
                for quad in RdfParser::from_format(format).for_slice(body.as_ref()) {
                    quad.with_context(|| {
                        format!(
                            "Failed to parse RDF result ({content_type}): {}",
                            String::from_utf8_lossy(body)
                        )
                    })?;
                }
            }
            other => bail!("Unknown expected format: {other}"),
        }
    }

    Ok(())
}

fn is_update_request(test_id: &str, req: &ProtocolRequest) -> bool {
    let content_type = req
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("content-type"))
        .map(|(_, value)| value.to_ascii_lowercase());

    if let Some(ct) = &content_type {
        if ct.starts_with("application/sparql-query") {
            return false;
        }
        if ct.starts_with("application/sparql-update") {
            return true;
        }
    }

    if let Some((_, query)) = req.absolute_path.split_once('?') {
        if query.split('&').any(|pair| {
            let key = pair.split('=').next().unwrap_or("");
            matches!(key, "update" | "using-graph-uri" | "using-named-graph-uri")
        }) {
            return true;
        }
        if query.split('&').any(|pair| {
            let key = pair.split('=').next().unwrap_or("");
            matches!(key, "query" | "default-graph-uri" | "named-graph-uri")
        }) {
            return false;
        }
    }

    if let Some(body) = &req.body {
        if body.chars.starts_with("update=") {
            return true;
        }
        if body.chars.starts_with("query=") {
            return false;
        }
    }

    test_id.contains("update")
}

fn encode_body(body: &ProtocolRequestBody) -> Result<Bytes> {
    match body.character_encoding.to_ascii_uppercase().as_str() {
        "UTF-8" => Ok(Bytes::from(body.chars.as_bytes().to_vec())),
        "UTF-16" => {
            let mut bytes = Vec::with_capacity(2 + body.chars.len() * 2);
            bytes.extend_from_slice(&[0xFF, 0xFE]);
            for code_unit in body.chars.encode_utf16() {
                bytes.extend_from_slice(&code_unit.to_le_bytes());
            }
            Ok(Bytes::from(bytes))
        }
        other => bail!("Unsupported character encoding in protocol test: {other}"),
    }
}

fn matches_status_class(status: StatusCode, iri: &str) -> bool {
    match iri {
        "http://www.w3.org/2011/http-statusCodes#StatusCode2xx" => status.is_success(),
        "http://www.w3.org/2011/http-statusCodes#StatusCode3xx" => {
            status.is_redirection()
        }
        "http://www.w3.org/2011/http-statusCodes#StatusCode4xx" => {
            status.is_client_error()
        }
        "http://www.w3.org/2011/http-statusCodes#StatusCode5xx" => {
            status.is_server_error()
        }
        _ => false,
    }
}
