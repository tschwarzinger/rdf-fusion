use datafusion::arrow::array::{UInt32Array, make_comparator};
use datafusion::arrow::compute::{SortOptions, partition, take_record_batch};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{
    Distribution, LexRequirement, OrderingRequirements, Partitioning, PhysicalExpr,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    RecordBatchStream, SendableRecordBatchStream, Statistics, StatisticsArgs,
    apply_expression_roots,
};
use futures::{Stream, StreamExt};
use itertools::Itertools;
use std::cmp::Ordering;
use std::fmt::Debug;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

#[derive(Debug)]
pub struct SortedDistinctExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    sort_exprs: LexRequirement,
}

impl SortedDistinctExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, sort_exprs: LexRequirement) -> Self {
        let properties = PlanProperties::clone(input.properties())
            .with_partitioning(Partitioning::UnknownPartitioning(1));
        Self {
            input,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
            sort_exprs,
        }
    }
}

impl DisplayAs for SortedDistinctExec {
    fn fmt_as(
        &self,
        _t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(
            f,
            "SortedDistinctExec: [{}]",
            self.properties
                .eq_properties
                .output_ordering()
                .map(|ord| ord.iter().format(", ").to_string())
                .unwrap_or_else(|| "Inner plan not yet sorted".to_string())
        )
    }
}

impl ExecutionPlan for SortedDistinctExec {
    fn name(&self) -> &str {
        "SortedDistinctExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![Some(OrderingRequirements::Hard(vec![
            self.sort_exprs.clone(),
        ]))]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.sort_exprs.iter().map(|se| &se.expr), f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let child = Arc::clone(&children[0]);
        let new_sort_exprs = if let Some(ordering) = child.properties().output_ordering()
        {
            let all_match = ordering.len() == self.sort_exprs.len()
                && self
                    .sort_exprs
                    .iter()
                    .all(|orig| ordering.iter().any(|new| orig.expr.eq(&new.expr)));
            if all_match {
                LexRequirement::from(ordering.clone())
            } else {
                self.sort_exprs.clone()
            }
        } else {
            self.sort_exprs.clone()
        };

        Ok(Arc::new(Self::new(child, new_sort_exprs)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        Ok(Box::pin(SortedDistinctStream {
            input,
            last_row: None,
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn child_stats_requests(&self, _partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(None)]
    }

    /// The number of duplicates is not known. Hence, the statistics of the input are upper bounds.
    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::new(input_stats[0].as_ref().clone().to_inexact()))
    }
}

/// Removes consecutive duplicate rows from a sorted stream.
///
/// Within a batch, the groups of equal consecutive rows are found with the [`partition`] kernel,
/// which compares the columns directly (vectorized for flat types) instead of converting the rows
/// into the row format. Across batches, the first row of a batch is compared with the last row of
/// the previous batch.
struct SortedDistinctStream {
    input: SendableRecordBatchStream,
    /// A copy of the last row of the previous non-empty batch.
    last_row: Option<RecordBatch>,
}

impl SortedDistinctStream {
    fn remove_duplicates(&mut self, batch: RecordBatch) -> Result<RecordBatch> {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(batch);
        }

        let first_is_duplicate = match &self.last_row {
            Some(last_row) => is_same_row(last_row, &batch)?,
            None => false,
        };
        // Copy the last row such that we do not retain the buffers of the entire batch.
        let last_index = u32::try_from(num_rows - 1).expect("Batch size fits into u32");
        self.last_row = Some(take_record_batch(
            &batch,
            &UInt32Array::from(vec![last_index]),
        )?);

        let partitions = partition(batch.columns())?;
        let skip = usize::from(first_is_duplicate);

        // Fast path: no duplicates within the batch.
        if partitions.len() == num_rows {
            return Ok(batch.slice(skip, num_rows - skip));
        }

        let indices = partitions
            .ranges()
            .into_iter()
            .skip(skip)
            .map(|range| u32::try_from(range.start).expect("Batch size fits into u32"))
            .collect::<UInt32Array>();
        Ok(take_record_batch(&batch, &indices)?)
    }
}

/// Returns whether the single row in `last_row` is equal to the first row of `batch`.
fn is_same_row(last_row: &RecordBatch, batch: &RecordBatch) -> Result<bool> {
    for (last, current) in last_row.columns().iter().zip(batch.columns()) {
        let comparator = make_comparator(last, current, SortOptions::default())?;
        if comparator(0, 0) != Ordering::Equal {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Stream for SortedDistinctStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let result = match futures::ready!(self.input.poll_next_unpin(cx)) {
            Some(Ok(batch)) => Some(self.remove_duplicates(batch)),
            other => other,
        };
        Poll::Ready(result)
    }
}

impl RecordBatchStream for SortedDistinctStream {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        self.input.schema()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, ArrayRef, Int32Array, StringArray};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use rdf_fusion_encoding::EncodingArray;
    use rdf_fusion_encoding::plain_term::PlainTermArrayElementBuilder;

    fn create_batch(values: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values))]).unwrap()
    }

    async fn run_distinct(batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
        let schema = batches[0].schema();
        let stream = futures::stream::iter(batches.into_iter().map(Ok));
        let input = Box::pin(RecordBatchStreamAdapter::new(schema, stream));

        let mut distinct_stream = SortedDistinctStream {
            input,
            last_row: None,
        };

        let mut results = Vec::new();
        while let Some(batch) = distinct_stream.next().await {
            results.push(batch?);
        }
        Ok(results)
    }

    async fn run_distinct_i32(batches: Vec<Vec<i32>>) -> Result<Vec<i32>> {
        let batches = batches.into_iter().map(create_batch).collect();
        let results = run_distinct(batches).await?;
        Ok(results
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect())
    }

    #[tokio::test]
    async fn test_only_unique_values() -> Result<()> {
        assert_eq!(run_distinct_i32(vec![vec![1, 2, 3]]).await?, vec![1, 2, 3]);
        Ok(())
    }

    #[tokio::test]
    async fn test_duplicates_within_batch() -> Result<()> {
        assert_eq!(
            run_distinct_i32(vec![vec![1, 1, 2, 3, 3]]).await?,
            vec![1, 2, 3]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_duplicates_across_batch() -> Result<()> {
        assert_eq!(
            run_distinct_i32(vec![vec![1, 1, 2], vec![2, 3, 3]]).await?,
            vec![1, 2, 3]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_only_first_row_is_duplicate() -> Result<()> {
        assert_eq!(
            run_distinct_i32(vec![vec![1, 2], vec![2, 3, 4]]).await?,
            vec![1, 2, 3, 4]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_batch_only_contains_duplicates_of_previous_batch() -> Result<()> {
        assert_eq!(
            run_distinct_i32(vec![vec![1, 1], vec![1, 1], vec![1], vec![2]]).await?,
            vec![1, 2]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_empty_batches_are_skipped_for_comparison() -> Result<()> {
        assert_eq!(
            run_distinct_i32(vec![vec![], vec![1, 2], vec![], vec![2, 3], vec![]])
                .await?,
            vec![1, 2, 3]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_multiple_columns_with_nulls() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, false),
        ]));
        let create = |a: Vec<Option<i32>>, b: Vec<&str>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(a)) as ArrayRef,
                    Arc::new(StringArray::from(b)) as ArrayRef,
                ],
            )
            .unwrap()
        };
        let batches = vec![
            create(vec![None, None, None], vec!["x", "x", "y"]),
            create(vec![None, Some(1), Some(1)], vec!["y", "y", "z"]),
        ];

        let results = run_distinct(batches).await?;
        let result = concat_batches(&schema, &results)?;

        let expected =
            create(vec![None, None, Some(1), Some(1)], vec!["x", "y", "y", "z"]);
        assert_eq!(result, expected);
        Ok(())
    }

    #[tokio::test]
    async fn test_plain_term_struct_column() -> Result<()> {
        let create = |values: Vec<&str>| {
            let mut builder = PlainTermArrayElementBuilder::with_capacity(values.len());
            for value in values {
                builder.append_raw(1, value, None, None);
            }
            let array = builder.finish().into_array_ref();
            let schema = Arc::new(Schema::new(vec![Field::new(
                "a",
                array.data_type().clone(),
                false,
            )]));
            RecordBatch::try_new(schema, vec![array]).unwrap()
        };

        let batches = vec![create(vec!["a", "a", "b"]), create(vec!["b", "c"])];
        let schema = batches[0].schema();
        let results = run_distinct(batches).await?;
        let result = concat_batches(&schema, &results)?;

        assert_eq!(result, create(vec!["a", "b", "c"]));
        Ok(())
    }
}
