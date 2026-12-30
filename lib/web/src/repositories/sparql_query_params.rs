use crate::AppState;
use crate::error::RdfFusionServerError;
use crate::openapi::QUERY_EXAMPLE;
use crate::repositories::protocol::request_base_iri;
use axum::RequestPartsExt;
use axum::extract::{FromRequestParts, OriginalUri};
use axum::http::request::Parts;
// In contrast to the extractor of `axum`, this one supports repeated parameters.
use axum_extra::extract::Query;
use rdf_fusion::common::Iri;
use serde::Deserialize;
use utoipa::IntoParams;

/// The parameters of a query operation as they appear in the query string or the form body.
///
/// See <https://www.w3.org/TR/sparql11-protocol/#query-operation>
#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct SparqlQueryParamsRaw {
    /// The SPARQL query. Without a query, `GET` returns the service description.
    #[param(nullable = false, example = json!(QUERY_EXAMPLE))]
    pub query: Option<String>,
    /// Whether the default graph is the union of all graphs. Defaults to the setting of the
    /// server and cannot be combined with `default-graph-uri` or `named-graph-uri`.
    ///
    /// Not part of the SPARQL protocol. The query engine does not support this option yet and
    /// ignores it.
    #[param(nullable = false)]
    #[serde(rename = "union-default-graph")]
    pub union_default_graph: Option<bool>,
    /// The graphs that make up the default graph. Takes precedence over `FROM`.
    #[serde(default, rename = "default-graph-uri")]
    pub default_graph_uris: Vec<String>,
    /// The graphs that are available as named graphs. Takes precedence over `FROM NAMED`.
    #[serde(default, rename = "named-graph-uri")]
    pub named_graph_uris: Vec<String>,
}

impl SparqlQueryParamsRaw {
    /// Validates the parameters and fills in the defaults of the server.
    pub fn into_params(
        self,
        state: &AppState,
        base_iri: Iri<String>,
    ) -> Result<SparqlQueryParams, RdfFusionServerError> {
        let has_dataset_params =
            !self.default_graph_uris.is_empty() || !self.named_graph_uris.is_empty();
        if self.union_default_graph == Some(true) && has_dataset_params {
            return Err(RdfFusionServerError::BadRequest(
                "default-graph-uri or named-graph-uri and union-default-graph should not be set at the same time".to_owned()
            ));
        }

        let default_graph_as_union = match self.union_default_graph {
            Some(value) => value,
            None => !has_dataset_params && state.union_default_graph,
        };

        Ok(SparqlQueryParams {
            query: self.query,
            base_iri,
            default_graph_uris: self.default_graph_uris,
            named_graph_uris: self.named_graph_uris,
            default_graph_as_union,
        })
    }
}

#[derive(Debug, Clone)]
pub struct SparqlQueryParams {
    pub query: Option<String>,
    pub base_iri: Iri<String>,
    pub default_graph_uris: Vec<String>,
    pub named_graph_uris: Vec<String>,
    pub default_graph_as_union: bool,
}

impl FromRequestParts<AppState> for SparqlQueryParams {
    type Rejection = RdfFusionServerError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let Query(raw_params) = parts
            .extract::<Query<SparqlQueryParamsRaw>>()
            .await
            .map_err(|e| RdfFusionServerError::BadRequest(e.to_string()))?;
        let OriginalUri(uri) = parts
            .extract::<OriginalUri>()
            .await
            .expect("OriginalUri extraction is infallible");
        let base_iri = request_base_iri(&parts.headers, &uri);
        raw_params.into_params(state, base_iri)
    }
}
