use crate::error::RdfFusionServerError;
use axum::http::header::HOST;
use axum::http::{HeaderMap, Uri};
use rdf_fusion::common::{Iri, IriParseError, NamedNode};

/// Derives the base IRI for a SPARQL Protocol request from the request URI and `Host` header.
pub fn request_base_iri(headers: &HeaderMap, uri: &Uri) -> Iri<String> {
    let path = uri.path();
    if let (Some(scheme), Some(authority)) = (uri.scheme_str(), uri.authority())
        && let Ok(iri) = Iri::parse(format!("{scheme}://{authority}{path}"))
    {
        return iri;
    }

    if let Some(host) = headers.get(HOST).and_then(|v| v.to_str().ok())
        && !host.is_empty()
        && let Ok(iri) = Iri::parse(format!("http://{host}{path}"))
    {
        return iri;
    }

    Iri::parse(format!("http://localhost{path}")).unwrap_or_else(|_| {
        Iri::parse("http://localhost/".to_owned()).expect("fallback base IRI is valid")
    })
}

/// Parses graph URI strings into [`NamedNode`]s, returning a `400 Bad Request` error if any IRI is
/// invalid.
pub fn parse_graphs(uris: &[String]) -> Result<Vec<NamedNode>, RdfFusionServerError> {
    uris.iter()
        .map(|uri| {
            NamedNode::new(uri).map_err(|e: IriParseError| {
                RdfFusionServerError::BadRequest(e.to_string())
            })
        })
        .collect()
}
