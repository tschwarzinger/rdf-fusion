use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
};

#[derive(thiserror::Error, Debug)]
pub enum RdfFusionServerError {
    #[error("Bad request: {0}")]
    BadRequest(String),
    #[error("Method not allowed: {0}")]
    MethodNotAllowed(String),
    #[error("Content Negotiation Failed: {0}")]
    ContentNegotiation(String),
    #[error("Unsupported media type: {0}")]
    UnsupportedMediaType(String),
    #[error("Server is read-only")]
    ReadOnly,
    #[error("Internal server error: {0}")]
    Internal(anyhow::Error),
}

impl IntoResponse for RdfFusionServerError {
    fn into_response(self) -> Response {
        let (status, message) = match self {
            RdfFusionServerError::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg),
            RdfFusionServerError::MethodNotAllowed(msg) => {
                (StatusCode::METHOD_NOT_ALLOWED, msg)
            }
            RdfFusionServerError::ContentNegotiation(msg) => {
                (StatusCode::NOT_ACCEPTABLE, msg)
            }
            RdfFusionServerError::UnsupportedMediaType(msg) => {
                (StatusCode::UNSUPPORTED_MEDIA_TYPE, msg)
            }
            RdfFusionServerError::ReadOnly => (
                StatusCode::FORBIDDEN,
                "Server is in read-only mode".to_owned(),
            ),
            RdfFusionServerError::Internal(e) => {
                (StatusCode::INTERNAL_SERVER_ERROR, error_message(&e))
            }
        };

        (status, message).into_response()
    }
}

/// Renders an internal error, both for an error response and for an error that occurs while a
/// response is streamed.
pub fn error_message(error: &anyhow::Error) -> String {
    format!("{error:#}")
}
