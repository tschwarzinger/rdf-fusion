//! The OpenAPI specification of the Web API and the Swagger UI that serves it.
//!
//! The operations are documented next to their handlers. The examples prefill the forms of Swagger
//! UI. Hence, they should be valid requests.

use std::collections::BTreeMap;
use utoipa::openapi::{
    Content, OpenApi as OpenApiSpec, RefOr, Response, ResponseBuilder, ResponsesBuilder,
};
use utoipa::{IntoResponses, OpenApi, PartialSchema, ToSchema};
use utoipa_swagger_ui::{Config, SwaggerUi};

/// The path of the interactive documentation.
pub const SWAGGER_UI_PATH: &str = "/docs/";
/// The path of the OpenAPI specification.
const OPENAPI_PATH: &str = "/openapi.json";

pub const QUERY_EXAMPLE: &str = "SELECT * WHERE { ?s ?p ?o } LIMIT 10";

pub const UPDATE_EXAMPLE: &str = r#"PREFIX ex: <http://example.org/>

INSERT DATA {
    ex:alice ex:name "Alice" ;
        ex:knows ex:bob .
}"#;

pub const TURTLE_EXAMPLE: &str = r#"@prefix ex: <http://example.org/> .

ex:alice ex:name "Alice" ;
    ex:knows ex:bob .
"#;
pub const TRIG_EXAMPLE: &str = r#"@prefix ex: <http://example.org/> .

ex:graph {
    ex:alice ex:name "Alice" ;
        ex:knows ex:bob .
}
"#;
pub const NTRIPLES_EXAMPLE: &str = r#"<http://example.org/alice> <http://example.org/name> "Alice" .
<http://example.org/alice> <http://example.org/knows> <http://example.org/bob> .
"#;
/// This is the example that Swagger UI selects, as `utoipa` sorts the media types of a request body.
/// Hence, [`QUERY_EXAMPLE`] should find some of the data, i.e., it must not only be in named graphs.
pub const NQUADS_EXAMPLE: &str = r#"<http://example.org/alice> <http://example.org/name> "Alice" .
<http://example.org/alice> <http://example.org/knows> <http://example.org/bob> <http://example.org/graph> .
"#;
pub const RDF_XML_EXAMPLE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:ex="http://example.org/">
  <rdf:Description rdf:about="http://example.org/alice">
    <ex:name>Alice</ex:name>
    <ex:knows rdf:resource="http://example.org/bob"/>
  </rdf:Description>
</rdf:RDF>
"#;

/// The general part of the specification. The router adds the operations.
#[derive(OpenApi)]
#[openapi(
    info(
        title = "RDF Fusion",
        description = "The HTTP API of [RDF Fusion](https://codeberg.org/rdf-fusion/rdf-fusion), \
            an extensible SPARQL engine."
    ),
    tags(
        (name = "Query", description = "Query the database with SPARQL"),
        (name = "Data", description = "Modify the database"),
        (name = "Maintenance", description = "Maintain and optimize the database"),
    )
)]
pub struct ApiDoc;

/// The form of a query operation.
///
/// This omits the optional parameters, as Swagger UI fills them with values (e.g., `string`) and
/// sends them even if they are empty.
#[derive(ToSchema)]
#[allow(dead_code, reason = "Only used for the OpenAPI specification")]
pub struct QueryForm {
    /// The SPARQL query.
    #[schema(example = json!(QUERY_EXAMPLE))]
    query: String,
}

/// The form of an update operation.
///
/// This omits the optional parameters, as Swagger UI fills them with values (e.g., `string`) and
/// sends them even if they are empty.
#[derive(ToSchema)]
#[allow(dead_code, reason = "Only used for the OpenAPI specification")]
pub struct UpdateForm {
    /// The SPARQL update.
    #[schema(example = json!(UPDATE_EXAMPLE))]
    update: String,
}

/// The media types of query results.
///
/// Swagger UI selects the first media type, which should work for [`QUERY_EXAMPLE`].
const QUERY_RESULT_MEDIA_TYPES: [&str; 9] = [
    "application/sparql-results+json",
    "application/sparql-results+xml",
    "text/csv",
    "text/tab-separated-values",
    "text/turtle",
    "application/trig",
    "application/n-triples",
    "application/n-quads",
    "application/rdf+xml",
];

/// The responses of a query operation.
pub struct QueryResponses;

impl IntoResponses for QueryResponses {
    fn responses() -> BTreeMap<String, RefOr<Response>> {
        let ok = QUERY_RESULT_MEDIA_TYPES.into_iter().fold(
            ResponseBuilder::new().description(
                "The query result. The media type must match the query form: `SELECT` and `ASK` \
                 return SPARQL results (JSON, XML, CSV, TSV), while `CONSTRUCT`, `DESCRIBE`, and \
                 the service description return RDF (Turtle, TriG, N-Triples, N-Quads, RDF/XML).",
            ),
            |response, media_type| response.content(media_type, text_content()),
        );
        let error = |description: &str| {
            ResponseBuilder::new()
                .description(description)
                .content("text/plain", text_content())
        };

        ResponsesBuilder::new()
            .response("200", ok)
            .response("400", error("The query or a parameter is invalid."))
            .response(
                "406",
                error("The requested media type is not supported for this query form."),
            )
            .response("500", error("The query could not be evaluated."))
            .build()
            .into()
    }
}

fn text_content() -> Content {
    Content::new(Some(String::schema()))
}

/// Creates the routes for the Swagger UI and the OpenAPI specification.
pub fn create_swagger_ui(api: OpenApiSpec) -> SwaggerUi {
    SwaggerUi::new(SWAGGER_UI_PATH.trim_end_matches('/'))
        .url(OPENAPI_PATH, api)
        .config(
            Config::default()
                .try_it_out_enabled(true)
                .display_request_duration(true)
                // By default, Swagger UI sends the URL of the specification to validator.swagger.io.
                .validator_url("none"),
        )
}
