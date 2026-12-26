//! Serves YASGUI for the SPARQL endpoint of the host at `/extensions/yasgui/`.

use async_trait::async_trait;
use http::{HeaderValue, Method, StatusCode, header};
use rdf_fusion_ext_core::extension::Handlers;
use rdf_fusion_ext_core::http::{Body, HttpClient, HttpHandler, Request, Response};
use rdf_fusion_ext_core::object::FfiError;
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
        _: Arc<dyn HttpClient>,
    ) -> Result<Response, FfiError> {
        if !matches!(*request.method(), Method::GET | Method::HEAD) {
            return Ok(status(StatusCode::METHOD_NOT_ALLOWED));
        }
        Ok(match asset(request.uri().path()) {
            Some((content_type, content)) => ok(content_type, Body::from(content)),
            None => status(StatusCode::NOT_FOUND),
        })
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
