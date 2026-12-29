use axum::response::Response;
use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::common::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, stream};
use rdf_fusion::common::Variable;
use rdf_fusion::encoding::EncodingArray;
use rdf_fusion::encoding::plain_term::{PlainTermArray, PlainTermEncoding};
use rdf_fusion::execution::results::QuerySolutionStream;
use std::sync::Arc;

/// Collects the frames of `response`'s body, rendering an error as `<error: ...>`.
pub async fn body_frames(response: Response) -> Vec<String> {
    response
        .into_body()
        .into_data_stream()
        .map(|frame| match frame {
            Ok(bytes) => String::from_utf8(bytes.to_vec()).unwrap(),
            Err(error) => format!("<error: {error}>"),
        })
        .collect()
        .await
}

/// Solutions for `?s` that fail with "boom" after the given batches of IRIs.
pub fn failing_solutions(batches: &[&[&str]]) -> QuerySolutionStream {
    let batches = batches
        .iter()
        .map(|iris| [iris.to_vec()])
        .collect::<Vec<_>>();
    QuerySolutionStream::try_new(
        Arc::from([Variable::new_unchecked("s")]),
        failing_batches(["s"], &batches),
    )
    .unwrap()
}

/// A stream that fails with "boom" after the given batches of IRIs (one array per column).
pub fn failing_batches<const N: usize>(
    columns: [&str; N],
    batches: &[[Vec<&str>; N]],
) -> SendableRecordBatchStream {
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|name| Field::new(*name, PlainTermEncoding::data_type(), true))
            .collect::<Vec<_>>(),
    ));

    let mut items = batches
        .iter()
        .map(|columns| {
            let arrays = columns
                .iter()
                .map(|iris| {
                    PlainTermArray::new_named_nodes(StringArray::from(iris.clone()))
                        .into_array_ref()
                })
                .collect();
            Ok(RecordBatch::try_new(Arc::clone(&schema), arrays)?)
        })
        .collect::<Vec<_>>();
    items.push(Err(DataFusionError::Execution("boom".to_owned())));

    Box::pin(RecordBatchStreamAdapter::new(schema, stream::iter(items)))
}
