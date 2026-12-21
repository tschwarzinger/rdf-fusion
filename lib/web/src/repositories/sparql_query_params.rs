use crate::AppState;
use crate::error::RdfFusionServerError;
use axum::RequestPartsExt;
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
// In contrast to the extractor of `axum`, this one supports repeated parameters.
use axum_extra::extract::Query;
use serde::Deserialize;

/// The parameters of a query operation as they appear in the query string or the form body.
///
/// See <https://www.w3.org/TR/sparql11-protocol/#query-operation>
#[derive(Deserialize)]
pub struct SparqlQueryParamsRaw {
    pub query: Option<String>,
    /// Not part of the SPARQL protocol.
    #[serde(rename = "union-default-graph")]
    pub union_default_graph: Option<bool>,
    #[serde(default, rename = "default-graph-uri")]
    pub default_graph_uris: Vec<String>,
    #[serde(default, rename = "named-graph-uri")]
    pub named_graph_uris: Vec<String>,
}

impl SparqlQueryParamsRaw {
    /// Validates the parameters and fills in the defaults of the server.
    pub fn into_params(
        self,
        state: &AppState,
    ) -> Result<SparqlQueryParams, RdfFusionServerError> {
        let default_graph_as_union = self
            .union_default_graph
            .unwrap_or(state.union_default_graph);
        if default_graph_as_union
            && (!self.default_graph_uris.is_empty() || !self.named_graph_uris.is_empty())
        {
            return Err(RdfFusionServerError::BadRequest(
                "default-graph-uri or named-graph-uri and union-default-graph should not be set at the same time".to_owned()
            ));
        }

        Ok(SparqlQueryParams {
            query: self.query,
            base_uri: "http://localhost:7878".to_owned(), // TODO
            default_graph_uris: self.default_graph_uris,
            named_graph_uris: self.named_graph_uris,
            default_graph_as_union,
        })
    }
}

#[derive(Debug, Clone)]
pub struct SparqlQueryParams {
    pub query: Option<String>,
    pub base_uri: String,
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
        raw_params.into_params(state)
    }
}
