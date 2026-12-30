use crate::AppState;
use crate::error::RdfFusionServerError;
use crate::openapi::{
    NQUADS_EXAMPLE, NTRIPLES_EXAMPLE, RDF_XML_EXAMPLE, TRIG_EXAMPLE, TURTLE_EXAMPLE,
};
use anyhow::anyhow;
use axum::RequestPartsExt;
use axum::body::Body;
use axum::extract::{FromRequestParts, State};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::Response;
use axum_extra::TypedHeader;
use axum_extra::extract::Query;
use futures::TryStreamExt;
use headers::ContentType;
use rdf_fusion::common::RdfFormat;
use rdf_fusion::error::LoaderError;
use rdf_fusion::storage::rdf_files::RdfFileScanOptions;
use rdf_fusion::store::OptimizeMode;
use serde::Deserialize;
use tokio_util::io::StreamReader;

/// Controls whether and how the store is optimized after inserting RDF data.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum LoadOptimizeMode {
    /// Do not optimize the store after loading data.
    None,
    /// Automatically choose an appropriate optimization strategy after loading data.
    #[default]
    Auto,
    /// Force a full optimization of the store after loading data.
    Full,
}

impl LoadOptimizeMode {
    /// Converts this mode into an optional [`OptimizeMode`], returning [`None`] when optimization
    /// should be skipped.
    pub fn into_optimize_mode(self) -> Option<OptimizeMode> {
        match self {
            Self::None => None,
            Self::Auto => Some(OptimizeMode::Auto),
            Self::Full => Some(OptimizeMode::Full),
        }
    }
}

/// Query parameters for the data upload endpoint.
#[derive(Debug, Default, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct DataParams {
    /// Whether and how to optimize the store after inserting data (`none`, `auto`, or `full`).
    /// Defaults to `auto`.
    #[param(inline, nullable = false)]
    pub optimize: Option<LoadOptimizeMode>,
}

impl FromRequestParts<AppState> for DataParams {
    type Rejection = RdfFusionServerError;

    async fn from_request_parts(
        parts: &mut Parts,
        _state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let Query(params) = parts
            .extract::<Query<Self>>()
            .await
            .map_err(|e| RdfFusionServerError::BadRequest(e.to_string()))?;
        Ok(params)
    }
}

/// Insert RDF data
///
/// Inserts the RDF data into the store and optionally optimizes it according to the `optimize`
/// query parameter (defaults to `auto`).
///
/// **This modifies the database**, also when executed from this page. The request fails with `403`
/// if the server is read-only.
#[utoipa::path(
    post,
    path = "/default/data",
    tag = "Data",
    params(DataParams),
    request_body(
        description = "The RDF document to insert. Swagger UI cannot show the example for RDF/XML and shows a placeholder without any data instead.",
        content(
            (String = "text/turtle", example = json!(TURTLE_EXAMPLE)),
            (String = "application/trig", example = json!(TRIG_EXAMPLE)),
            (String = "application/n-triples", example = json!(NTRIPLES_EXAMPLE)),
            (String = "application/n-quads", example = json!(NQUADS_EXAMPLE)),
            (String = "application/rdf+xml", example = json!(RDF_XML_EXAMPLE)),
        ),
    ),
    responses(
        (status = NO_CONTENT, description = "The data has been inserted."),
        (status = BAD_REQUEST, description = "The content type is not supported, a query parameter is invalid, or the document is invalid.", body = String, content_type = "text/plain"),
        (status = FORBIDDEN, description = "The server is read-only.", body = String, content_type = "text/plain"),
        (status = INTERNAL_SERVER_ERROR, description = "The data could not be stored.", body = String, content_type = "text/plain"),
    ),
)]
pub async fn handle_data_post(
    content_type: TypedHeader<ContentType>,
    params: DataParams,
    State(state): State<AppState>,
    body: Body,
) -> Result<Response, RdfFusionServerError> {
    if state.is_read_only() {
        return Err(RdfFusionServerError::ReadOnly);
    }

    let format =
        RdfFormat::from_media_type(&content_type.0.to_string()).ok_or_else(|| {
            RdfFusionServerError::BadRequest("Invalid content type.".to_owned())
        })?;

    let body_with_io_error = body
        .into_data_stream()
        .map_err(|e| std::io::Error::other(e.to_string()));

    // TODO logging
    state
        .store
        .load_from_reader(
            StreamReader::new(body_with_io_error),
            RdfFileScanOptions::with_format(format),
        )
        .await
        .map_err(|error| match error {
            LoaderError::Parsing(err) => RdfFusionServerError::BadRequest(format!(
                "Error parsing {format} RDF file: {err}",
            )),
            LoaderError::Storage(err) => RdfFusionServerError::Internal(
                anyhow!(err).context("Error with storage layer"),
            ),
            LoaderError::InvalidBaseIri { .. } => {
                RdfFusionServerError::BadRequest("Invalid base IRI.".to_owned())
            }
            LoaderError::UnsupportedRdfFormat(_) => RdfFusionServerError::Internal(
                anyhow!("Unsupported RDF format should be caught before this point."),
            ),
        })?;

    if let Some(mode) = params.optimize.unwrap_or_default().into_optimize_mode() {
        state
            .store
            .optimize_with_mode(mode)
            .await
            .map_err(|error| {
                RdfFusionServerError::Internal(
                    anyhow!(error).context("Could not optimize the store"),
                )
            })?;
    }

    Ok(Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap())
}
