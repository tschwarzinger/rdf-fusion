use crate::error::RdfFusionServerError;
use crate::repositories::query::results::streaming::stream_response;
use axum::response::Response;
use datafusion::arrow::array::RecordBatch;
use futures::StreamExt;
use rdf_fusion::common::{TermRef, ThinResult, Variable};
use rdf_fusion::encoding::plain_term::decoders::DefaultPlainTermDecoder;
use rdf_fusion::encoding::plain_term::{PLAIN_TERM_ENCODING, PlainTermArray};
use rdf_fusion::encoding::{TermDecoder, TermEncoding};
use rdf_fusion::execution::results::{
    QueryResultsFormat, QueryResultsSerializer, QuerySolutionStream,
    WriterSolutionsSerializer,
};
use rdf_fusion::execution::sparql::QueryEvaluationError;
use std::io::Write;
use std::sync::Arc;

/// Serializes `solutions` according to `format` into a streamed response.
///
/// See [`stream_response`] for how errors are reported.
pub async fn serialize_solutions(
    solutions: QuerySolutionStream,
    format: QueryResultsFormat,
) -> Result<Response, RdfFusionServerError> {
    stream_response(format.media_type(), move |sender| async move {
        let variables = solutions.variables().to_vec();
        let mut serializer = QueryResultsSerializer::from_format(format)
            .serialize_solutions_to_writer(sender.writer(), variables.clone())?;

        let mut stream = solutions.into_record_batch_stream()?;
        while let Some(batch) = stream.next().await {
            handle_record_batch(&mut serializer, &variables, batch?)?;
            sender.maybe_flush().await?;
        }

        serializer.finish()?.flush()?;
        Ok(())
    })
    .await
}

fn handle_record_batch<W: Write>(
    serializer: &mut WriterSolutionsSerializer<W>,
    variables: &[Variable],
    record_batch: RecordBatch,
) -> anyhow::Result<()> {
    let arrays = create_plain_term_arrays(variables, &record_batch)?;
    let mut iterators = get_term_iterators(&arrays);

    // We iterate directly, zipping iterators to avoid creating a new `Vec` allocation for every row.
    for _ in 0..record_batch.num_rows() {
        let solution = variables
            .iter()
            .zip(&mut iterators)
            .filter_map(|(var, it)| {
                it.next()
                    .expect("Length known")
                    .ok()
                    .map(|term| (var.as_ref(), term))
            });

        serializer.serialize(solution)?;
    }

    Ok(())
}

/// Extracts a vector of [PlainTermArray] from the underlying [RecordBatch].
fn create_plain_term_arrays(
    variables: &[Variable],
    record_batch: &RecordBatch,
) -> Result<Vec<PlainTermArray>, QueryEvaluationError> {
    variables
        .iter()
        .map(|v| {
            let arr = record_batch.column_by_name(v.as_str()).ok_or_else(|| {
                QueryEvaluationError::InternalError(format!(
                    "Cannot find variable '{v}' in the result set."
                ))
            })?;

            PLAIN_TERM_ENCODING
                .try_new_array(Arc::clone(arr))
                .map_err(|_| {
                    QueryEvaluationError::InternalError(
                        "Failed to convert column to PlainTermEncoding".to_owned(),
                    )
                })
        })
        .collect()
}

/// Create a new [TermRef] iterator over each of the [PlainTermArray].
fn get_term_iterators(
    arrays: &[PlainTermArray],
) -> Vec<impl Iterator<Item = ThinResult<TermRef<'_>>>> {
    arrays
        .iter()
        .map(DefaultPlainTermDecoder::decode_terms)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::error_message;
    use crate::repositories::query::results::streaming::WRITE_BUFFER_SIZE;
    use crate::repositories::query::results::test_utils::{
        body_frames, failing_solutions,
    };
    use axum::http::StatusCode;

    #[tokio::test]
    async fn test_error_in_first_batch_is_internal() {
        let result =
            serialize_solutions(failing_solutions(&[]), QueryResultsFormat::Csv).await;

        let Err(RdfFusionServerError::Internal(error)) = result else {
            panic!("Expected an internal error");
        };
        assert!(error_message(&error).contains("boom"));
    }

    #[tokio::test]
    async fn test_error_after_small_first_batch_is_internal() {
        // The rows of the first batch are still buffered when the error occurs.
        let solutions = failing_solutions(&[&["http://example.org/a"]]);
        let result = serialize_solutions(solutions, QueryResultsFormat::Csv).await;

        let Err(RdfFusionServerError::Internal(error)) = result else {
            panic!("Expected an internal error");
        };
        assert!(error_message(&error).contains("boom"));
    }

    #[tokio::test]
    async fn test_error_after_first_chunk_is_appended() {
        let iris = (0..WRITE_BUFFER_SIZE / 20)
            .map(|i| format!("http://example.org/{i}"))
            .collect::<Vec<_>>();
        let iris = iris.iter().map(String::as_str).collect::<Vec<_>>();
        let solutions = failing_solutions(&[&iris]);
        let response = serialize_solutions(solutions, QueryResultsFormat::Csv)
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let frames = body_frames(response).await;
        let [first, .., trailer, error] = frames.as_slice() else {
            panic!("Unexpected frames: {frames:?}");
        };
        assert!(first.starts_with("s\r\nhttp://example.org/0\r\n"));
        assert!(trailer.starts_with("\n\n") && trailer.contains("boom"));
        assert!(error.starts_with("<error:") && error.contains("boom"));
        // All rows precede the error.
        let rows = frames[..frames.len() - 2].concat();
        assert_eq!(rows.lines().count(), iris.len() + 1);
    }
}
