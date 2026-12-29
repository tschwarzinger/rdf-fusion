use crate::error::RdfFusionServerError;
use crate::repositories::query::results::streaming::stream_response;
use axum::response::Response;
use oxrdfio::{RdfFormat, RdfSerializer};
use rdf_fusion::execution::results::QueryTripleStream;
use std::io::Write;

/// Serializes `triples` according to `format` into a streamed response.
///
/// See [`stream_response`] for how errors are reported.
pub async fn serialize_triples(
    mut triples: QueryTripleStream,
    format: RdfFormat,
) -> Result<Response, RdfFusionServerError> {
    stream_response(format.media_type(), move |sender| async move {
        let mut serializer =
            RdfSerializer::from_format(format).for_writer(sender.writer());

        while let Some(triple) = triples.next_ref().await {
            serializer.serialize_triple(triple?)?;
            sender.maybe_flush().await?;
        }

        serializer.finish()?.flush()?;
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::error_message;
    use crate::repositories::query::results::streaming::WRITE_BUFFER_SIZE;
    use crate::repositories::query::results::test_utils::{body_frames, failing_batches};
    use axum::http::StatusCode;

    /// `?s <p> <o>` for each subject in `batches`, followed by an error.
    fn failing_triples(batches: &[&[&str]]) -> QueryTripleStream {
        let batches = batches
            .iter()
            .map(|subjects| {
                [
                    subjects.to_vec(),
                    vec!["http://example.org/p"; subjects.len()],
                    vec!["http://example.org/o"; subjects.len()],
                ]
            })
            .collect::<Vec<_>>();
        let stream = failing_batches(["subject", "predicate", "object"], &batches);
        QueryTripleStream::try_new(stream).unwrap()
    }

    #[tokio::test]
    async fn test_error_before_first_chunk_is_internal() {
        // Fewer triples than a chunk are never sent before the error.
        let triples = failing_triples(&[&["http://example.org/a"]]);
        let result = serialize_triples(triples, RdfFormat::NTriples).await;

        let Err(RdfFusionServerError::Internal(error)) = result else {
            panic!("Expected an internal error");
        };
        assert!(error_message(&error).contains("boom"));
    }

    #[tokio::test]
    async fn test_error_after_first_chunk_is_appended() {
        let iris = (0..WRITE_BUFFER_SIZE / 50)
            .map(|i| format!("http://example.org/{i}"))
            .collect::<Vec<_>>();
        let iris = iris.iter().map(String::as_str).collect::<Vec<_>>();
        let triples = failing_triples(&[&iris]);
        let response = serialize_triples(triples, RdfFormat::NTriples)
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let frames = body_frames(response).await;
        let [first, .., trailer, error] = frames.as_slice() else {
            panic!("Unexpected frames: {frames:?}");
        };
        assert!(first.starts_with(
            "<http://example.org/0> <http://example.org/p> <http://example.org/o> .\n"
        ));
        assert!(trailer.starts_with("\n\n") && trailer.contains("boom"));
        assert!(error.starts_with("<error:") && error.contains("boom"));
        let triples = frames[..frames.len() - 2].concat();
        assert_eq!(triples.lines().count(), iris.len());
    }
}
