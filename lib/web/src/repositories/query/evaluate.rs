use crate::error::RdfFusionServerError;
use crate::repositories::query::HandleQueryResponse;
use crate::repositories::query::results::serialize_query_result;
use crate::repositories::sparql_query_params::SparqlQueryParams;
use anyhow::anyhow;
use oxrdfio::RdfFormat;
use rdf_fusion::common::{IriParseError, NamedNode};
use rdf_fusion::execution::results::QueryResultsFormat;
use rdf_fusion::execution::sparql::{QueryEvaluationError, QueryOptions};
use rdf_fusion::store::Store;

/// Evaluates a SPARQL query and turns it into a result.
pub async fn evaluate_sparql_query(
    store: &Store,
    params: &SparqlQueryParams,
    query: &str,
    rdf_format: Result<RdfFormat, RdfFusionServerError>,
    query_format: Result<QueryResultsFormat, RdfFusionServerError>,
) -> Result<HandleQueryResponse, RdfFusionServerError> {
    let mut options = QueryOptions {
        base_iri: Some(
            params
                .base_uri
                .parse::<rdf_fusion::common::Iri<String>>()
                .map_err(|e| RdfFusionServerError::BadRequest(e.to_string()))?,
        ),
        ..Default::default()
    };

    if params.default_graph_as_union {
        options.dataset.default_graph_as_union = true;
    } else if !params.default_graph_uris.is_empty() || !params.named_graph_uris.is_empty()
    {
        // The parameters describe the entire dataset. For example, there are no named graphs if
        // only default graphs are given.
        options.dataset.default_graphs = Some(parse_graphs(&params.default_graph_uris)?);
        options.dataset.named_graphs = Some(parse_graphs(&params.named_graph_uris)?);
    }

    let query_result = store.query_opt(query, options).await.map_err(|e| match e {
        QueryEvaluationError::Parsing(e) => {
            RdfFusionServerError::BadRequest(e.to_string())
        }
        e => RdfFusionServerError::Internal(anyhow!(e)),
    })?;
    serialize_query_result(query_result, rdf_format, query_format)
        .await
        // Keep client errors (e.g., failed content negotiation) instead of reporting a 500.
        .map_err(|e| {
            e.downcast::<RdfFusionServerError>()
                .unwrap_or_else(RdfFusionServerError::Internal)
        })
}

fn parse_graphs(uris: &[String]) -> Result<Vec<NamedNode>, RdfFusionServerError> {
    uris.iter()
        .map(|uri| {
            NamedNode::new(uri).map_err(|e: IriParseError| {
                RdfFusionServerError::BadRequest(e.to_string())
            })
        })
        .collect()
}
