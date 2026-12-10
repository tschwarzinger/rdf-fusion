use crate::error::RdfFusionServerError;
use crate::repositories::query::results::streaming::stream_response;
use axum::response::Response;
use futures::StreamExt;
use oxrdfio::{RdfFormat, RdfSerializer};
use rdf_fusion::execution::results::QueryTripleStream;

/// The number of serialized bytes after which a chunk of a graph result is sent.
///
/// Triples arrive one by one, so they are collected into chunks of about this size.
const CHUNK_SIZE: usize = 64 * 1024;

/// Serializes `triples` according to `format` into a streamed response.
///
/// See [`stream_response`] for how errors are reported.
pub async fn serialize_triples(
    mut triples: QueryTripleStream,
    format: RdfFormat,
) -> Result<Response, RdfFusionServerError> {
    stream_response(format.media_type(), move |sender| async move {
        let mut serializer =
            RdfSerializer::from_format(format).for_writer(sender.buffer());

        while let Some(triple) = triples.next().await {
            serializer.serialize_triple(triple?.as_ref())?;
            if sender.buffered_len() >= CHUNK_SIZE {
                sender.flush().await?;
            }
        }

        serializer.finish()?;
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::error_message;
    use crate::repositories::query::results::test_utils::{
        body_frames, failing_solutions,
    };
    use axum::http::StatusCode;
    use rdf_fusion::common::Variable;
    use rdf_fusion::common::{NamedNode, NamedNodePattern, TermPattern, TriplePattern};

    /// `?s <p> <o>` for each solution of `failing_solutions(batches)`.
    fn failing_triples(batches: &[&[&str]]) -> QueryTripleStream {
        let template = TriplePattern {
            subject: TermPattern::Variable(Variable::new_unchecked("s")),
            predicate: NamedNodePattern::NamedNode(NamedNode::new_unchecked(
                "http://example.org/p",
            )),
            object: TermPattern::NamedNode(NamedNode::new_unchecked(
                "http://example.org/o",
            )),
        };
        QueryTripleStream::new(vec![template], failing_solutions(batches))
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
        let iris = (0..CHUNK_SIZE / 50)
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
