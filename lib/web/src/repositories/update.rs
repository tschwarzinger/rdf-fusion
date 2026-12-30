use crate::AppState;
use crate::error::RdfFusionServerError;
use crate::openapi::{UPDATE_EXAMPLE, UpdateForm};
use crate::repositories::protocol::{parse_graphs, request_base_iri};
use crate::repositories::service_description::{
    EndpointKind, ServiceDescription, generate_service_description,
};
use anyhow::anyhow;
use axum::body::{Body, Bytes};
use axum::extract::{OriginalUri, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::Response;
use mediatype::names::{APPLICATION, CHARSET};
use mediatype::{MediaType, ReadParams};
use oxrdfio::RdfFormat;
use rdf_fusion::execution::sparql::{QueryEvaluationError, UpdateOptions};
use serde::Deserialize;

/// Query string parameters for direct SPARQL Update POST requests (`application/sparql-update`).
#[derive(Deserialize)]
struct SparqlUpdateQueryParams {
    #[serde(default, rename = "using-graph-uri")]
    using_graph_uris: Vec<String>,
    #[serde(default, rename = "using-named-graph-uri")]
    using_named_graph_uris: Vec<String>,
}

/// Form parameters for URL-encoded SPARQL Update POST requests
/// (`application/x-www-form-urlencoded`).
#[derive(Deserialize)]
struct SparqlUpdateFormParams {
    #[serde(default)]
    update: Vec<String>,
    #[serde(default, rename = "using-graph-uri")]
    using_graph_uris: Vec<String>,
    #[serde(default, rename = "using-named-graph-uri")]
    using_named_graph_uris: Vec<String>,
}

/// Get update service description (GET)
///
/// Returns the [SPARQL 1.1 Service Description](https://www.w3.org/TR/sparql11-service-description/)
/// for the update endpoint when called without query parameters. Invoking an update via `GET` is
/// not allowed by the [SPARQL 1.1 Protocol](https://www.w3.org/TR/sparql11-protocol/#update-operation)
/// and returns `405`.
#[utoipa::path(
    get,
    path = "/default/update",
    tag = "Data",
    responses(
        (status = OK, description = "The SPARQL 1.1 Service Description of the update endpoint.", body = String, content_type = "text/turtle"),
        (status = FORBIDDEN, description = "The server or store is read-only.", body = String, content_type = "text/plain"),
        (status = METHOD_NOT_ALLOWED, description = "SPARQL Update requests must use POST.", body = String, content_type = "text/plain"),
        (status = NOT_ACCEPTABLE, description = "The requested RDF media type is not supported.", body = String, content_type = "text/plain"),
    )
)]
pub async fn handle_update_get(
    State(state): State<AppState>,
    uri: Uri,
    rdf_format: Result<RdfFormat, RdfFusionServerError>,
) -> Result<ServiceDescription, RdfFusionServerError> {
    if uri.query().is_some() {
        return Err(RdfFusionServerError::MethodNotAllowed(
            "SPARQL Update requests must use POST.".to_owned(),
        ));
    }

    if state.is_read_only() {
        return Err(RdfFusionServerError::ReadOnly);
    }

    Ok(generate_service_description(
        rdf_format?,
        EndpointKind::Update,
        state.union_default_graph,
    ))
}

/// Run a SPARQL update (POST)
///
/// Evaluates a SPARQL 1.1 Update request as defined by the
/// [SPARQL 1.1 Protocol](https://www.w3.org/TR/sparql11-protocol/#update-operation).
///
/// With `application/sparql-update`, the body is the update string and the `using-graph-uri` and
/// `using-named-graph-uri` parameters are passed in the URL query string. With
/// `application/x-www-form-urlencoded`, the body contains the `update` parameter and any dataset
/// parameters.
///
/// **This modifies the database**, also when executed from this page. The request fails with `403`
/// if the server or store is read-only.
#[utoipa::path(
    post,
    path = "/default/update",
    tag = "Data",
    params(
        ("using-graph-uri" = Option<Vec<String>>, Query, nullable = false, description = "The graphs that make up the default graph for the update. Only for `application/sparql-update`. Cannot be combined with `WITH`, `USING`, or `USING NAMED`."),
        ("using-named-graph-uri" = Option<Vec<String>>, Query, nullable = false, description = "The graphs that are available as named graphs for the update. Only for `application/sparql-update`. Cannot be combined with `WITH`, `USING`, or `USING NAMED`."),
    ),
    request_body(
        content(
            (String = "application/sparql-update", example = json!(UPDATE_EXAMPLE)),
            (UpdateForm = "application/x-www-form-urlencoded"),
        ),
    ),
    responses(
        (status = NO_CONTENT, description = "The update has been executed."),
        (status = BAD_REQUEST, description = "The update request or a parameter is invalid.", body = String, content_type = "text/plain"),
        (status = FORBIDDEN, description = "The server or store is read-only.", body = String, content_type = "text/plain"),
        (status = UNSUPPORTED_MEDIA_TYPE, description = "The content type is not supported.", body = String, content_type = "text/plain"),
        (status = INTERNAL_SERVER_ERROR, description = "The update could not be executed.", body = String, content_type = "text/plain"),
    ),
)]
pub async fn handle_update_post(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, RdfFusionServerError> {
    if state.is_read_only() {
        return Err(RdfFusionServerError::ReadOnly);
    }

    let content_type = headers
        .get(CONTENT_TYPE)
        .ok_or_else(|| {
            RdfFusionServerError::BadRequest("Missing Content-Type header.".to_owned())
        })?
        .to_str()
        .map_err(|_| {
            RdfFusionServerError::BadRequest("Invalid Content-Type header.".to_owned())
        })?;

    let media_type = MediaType::parse(content_type).map_err(|e| {
        RdfFusionServerError::BadRequest(format!("Invalid Content-Type header: {e}"))
    })?;

    if let Some(charset) = media_type.get_param(CHARSET) {
        let charset_value = charset.as_str().trim_matches('"');
        if !charset_value.eq_ignore_ascii_case("utf-8") {
            return Err(RdfFusionServerError::BadRequest(format!(
                "Unsupported charset '{charset_value}': only UTF-8 is supported.",
            )));
        }
    }

    let is_direct = media_type.ty == APPLICATION
        && media_type
            .subty
            .as_str()
            .eq_ignore_ascii_case("sparql-update")
        && media_type.suffix.is_none();
    let is_form = media_type.ty == APPLICATION
        && media_type
            .subty
            .as_str()
            .eq_ignore_ascii_case("x-www-form-urlencoded")
        && media_type.suffix.is_none();

    let (update, using_graph_uris, using_named_graph_uris) = if is_direct {
        let body_str = std::str::from_utf8(&body).map_err(|_| {
            RdfFusionServerError::BadRequest(
                "Request body must be valid UTF-8.".to_owned(),
            )
        })?;
        if body_str.trim().is_empty() {
            return Err(RdfFusionServerError::BadRequest(
                "Empty SPARQL update body.".to_owned(),
            ));
        }

        let query_params: SparqlUpdateQueryParams =
            serde_html_form::from_str(uri.query().unwrap_or("")).map_err(|e| {
                RdfFusionServerError::BadRequest(format!("Invalid query parameters: {e}"))
            })?;

        (
            body_str.to_owned(),
            query_params.using_graph_uris,
            query_params.using_named_graph_uris,
        )
    } else if is_form {
        let body_str = std::str::from_utf8(&body).map_err(|_| {
            RdfFusionServerError::BadRequest(
                "Request body must be valid UTF-8.".to_owned(),
            )
        })?;
        let mut form_params: SparqlUpdateFormParams = serde_html_form::from_str(body_str)
            .map_err(|e| {
                RdfFusionServerError::BadRequest(format!("Invalid URL-encoded body: {e}"))
            })?;

        if form_params.update.is_empty() {
            return Err(RdfFusionServerError::BadRequest(
                "Missing 'update' parameter in form body.".to_owned(),
            ));
        }
        if form_params.update.len() > 1 {
            return Err(RdfFusionServerError::BadRequest(
                "Multiple 'update' parameters are not allowed.".to_owned(),
            ));
        }

        let update = form_params.update.pop().expect("checked non-empty");
        if update.trim().is_empty() {
            return Err(RdfFusionServerError::BadRequest(
                "Empty 'update' parameter in form body.".to_owned(),
            ));
        }

        (
            update,
            form_params.using_graph_uris,
            form_params.using_named_graph_uris,
        )
    } else {
        return Err(RdfFusionServerError::UnsupportedMediaType(format!(
            "Unsupported content-type: {content_type}",
        )));
    };

    let mut options = UpdateOptions {
        base_iri: Some(request_base_iri(&headers, &uri)),
        ..Default::default()
    };

    if !using_graph_uris.is_empty() || !using_named_graph_uris.is_empty() {
        options.dataset.default_graphs = Some(parse_graphs(&using_graph_uris)?);
        options.dataset.named_graphs = Some(parse_graphs(&using_named_graph_uris)?);
    }

    state
        .store
        .update_opt(&update, options)
        .await
        .map_err(|e| match e {
            QueryEvaluationError::Parsing(e) => {
                RdfFusionServerError::BadRequest(e.to_string())
            }
            e => RdfFusionServerError::Internal(anyhow!(e)),
        })?;

    Ok(Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .expect("empty 204 response is valid"))
}
