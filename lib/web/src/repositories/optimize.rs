use crate::AppState;
use crate::error::RdfFusionServerError;
use anyhow::anyhow;
use axum::RequestPartsExt;
use axum::body::Body;
use axum::extract::{FromRequestParts, State};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::Response;
use axum_extra::extract::Query;
use rdf_fusion::store::OptimizeMode;
use serde::Deserialize;

/// The optimization mode for the `/optimize` endpoint.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum OptimizeModeParam {
    /// Automatically chooses an appropriate optimization strategy based on the current state of
    /// the storage (for example, updating quad tables and running incremental compaction when
    /// thresholds are reached).
    #[default]
    Auto,
    /// Forces a full optimization of the storage (for example, updating quad tables and compacting
    /// all files into a minimal set of well-packed files).
    Full,
}

impl From<OptimizeModeParam> for OptimizeMode {
    fn from(value: OptimizeModeParam) -> Self {
        match value {
            OptimizeModeParam::Auto => OptimizeMode::Auto,
            OptimizeModeParam::Full => OptimizeMode::Full,
        }
    }
}

/// Query parameters for the repository optimization endpoint.
#[derive(Debug, Default, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct OptimizeParams {
    /// The optimization mode to use (`auto` or `full`). Defaults to `auto`.
    #[param(inline, nullable = false)]
    pub mode: Option<OptimizeModeParam>,
}

impl FromRequestParts<AppState> for OptimizeParams {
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

/// Optimize the repository
///
/// Optimizes the underlying storage for future query workloads (for example, updating quad tables
/// and compacting files).
///
/// **This modifies the database**, also when executed from this page. The request fails with `403`
/// if the server is read-only.
#[utoipa::path(
    post,
    path = "/default/optimize",
    tag = "Maintenance",
    params(OptimizeParams),
    responses(
        (status = NO_CONTENT, description = "The repository has been optimized."),
        (status = BAD_REQUEST, description = "A query parameter is invalid.", body = String, content_type = "text/plain"),
        (status = FORBIDDEN, description = "The server is read-only.", body = String, content_type = "text/plain"),
        (status = INTERNAL_SERVER_ERROR, description = "The repository could not be optimized.", body = String, content_type = "text/plain"),
    ),
)]
pub async fn handle_optimize_post(
    State(state): State<AppState>,
    params: OptimizeParams,
) -> Result<Response, RdfFusionServerError> {
    if state.is_read_only() {
        return Err(RdfFusionServerError::ReadOnly);
    }

    let mode: OptimizeMode = params.mode.unwrap_or_default().into();
    state
        .store
        .optimize_with_mode(mode)
        .await
        .map_err(|error| {
            RdfFusionServerError::Internal(
                anyhow!(error).context("Could not optimize the store"),
            )
        })?;

    Ok(Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap())
}
