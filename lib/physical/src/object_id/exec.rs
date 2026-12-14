use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::compute::BatchCoalescer;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ColumnStatistics, Statistics, assert_eq_or_internal_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, Time,
};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::Stream;
use futures::future::BoxFuture;
use rdf_fusion_common::DFResult;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectIdDecodingExecProjection {
    Column {
        source_column: String,
        target_column: String,
    },
    Decode {
        source_column: String,
        target_column: String,
    },
}

#[derive(Clone)]
pub enum DecodeBatchTask {
    Retain {
        src_idx: usize,
    },
    Decode {
        src_idx: usize,
        dest_field: Arc<Field>,
    },
}

#[derive(Debug, Clone)]
pub struct DecodeObjectIdsExec {
    input: Arc<dyn ExecutionPlan>,
    projections: Vec<ObjectIdDecodingExecProjection>,
    decoding_udf: Arc<ScalarUDF>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl DecodeObjectIdsExec {
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        projections: Vec<ObjectIdDecodingExecProjection>,
        decoding_udf: Arc<ScalarUDF>,
    ) -> DFResult<Self> {
        let input_schema = input.schema();
        let mut fields = Vec::with_capacity(projections.len());

        for proj in &projections {
            match proj {
                ObjectIdDecodingExecProjection::Column {
                    source_column: source_column_name,
                    target_column: target_column_name,
                } => {
                    let src_idx = input_schema.index_of(source_column_name)?;
                    let mut field = input_schema.field(src_idx).as_ref().clone();
                    if source_column_name != target_column_name {
                        field = field.with_name(target_column_name.clone());
                    }
                    fields.push(Arc::new(field));
                }
                ObjectIdDecodingExecProjection::Decode {
                    source_column: source_column_name,
                    target_column: target_column_name,
                } => {
                    let src_idx = input_schema.index_of(source_column_name)?;
                    let input_field = input_schema.field(src_idx);
                    let return_type =
                        decoding_udf.return_field_from_args(ReturnFieldArgs {
                            arg_fields: &[Arc::new(input_field.clone())],
                            scalar_arguments: &[],
                        })?;
                    fields.push(Arc::new(
                        return_type
                            .as_ref()
                            .clone()
                            .with_name(target_column_name.clone()),
                    ));
                }
            }
        }
        let schema = Arc::new(Schema::new(fields));

        // Build custom properties based on the input
        let input_props = input.properties();
        let eq_properties = EquivalenceProperties::new(Arc::clone(&schema));

        let properties = Arc::new(PlanProperties::new(
            eq_properties,
            Partitioning::UnknownPartitioning(
                input.output_partitioning().partition_count(),
            ),
            input_props.emission_type,
            input.boundedness(),
        ));
        Ok(Self {
            input,
            projections,
            decoding_udf,
            schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for DecodeObjectIdsExec {
    fn fmt_as(
        &self,
        _t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        let cols = self
            .projections
            .iter()
            .map(|p| match p {
                ObjectIdDecodingExecProjection::Column {
                    source_column: source_column_name,
                    target_column: target_column_name,
                } => {
                    if source_column_name == target_column_name {
                        source_column_name.clone()
                    } else {
                        format!("{source_column_name} as {target_column_name}")
                    }
                }
                ObjectIdDecodingExecProjection::Decode {
                    source_column: source_column_name,
                    target_column: target_column_name,
                } => {
                    format!("decode({source_column_name}) as {target_column_name}")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        write!(f, "DecodeObjectIdsExec: projections=[{cols}]")
    }
}

impl ExecutionPlan for DecodeObjectIdsExec {
    fn name(&self) -> &str {
        "DecodeObjectIdsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        assert_eq_or_internal_err!(
            children.len(),
            1,
            "DecodeObjectIdsExec wrong number of children"
        );
        let mut new_plan = DecodeObjectIdsExec::try_new(
            children.swap_remove(0),
            self.projections.clone(),
            Arc::clone(&self.decoding_udf),
        )?;
        new_plan.metrics = self.metrics.clone();
        Ok(Arc::new(new_plan))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let input_stream = self.input.execute(partition, Arc::clone(&context))?;

        let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);
        let input_schema = self.input.schema();

        let mut decode_tasks = Vec::with_capacity(self.projections.len());
        for (dest_idx, proj) in self.projections.iter().enumerate() {
            match proj {
                ObjectIdDecodingExecProjection::Column {
                    source_column: source_column_name,
                    ..
                } => {
                    let src_idx = input_schema.index_of(source_column_name).unwrap();
                    decode_tasks.push(DecodeBatchTask::Retain { src_idx });
                }
                ObjectIdDecodingExecProjection::Decode {
                    source_column: source_column_name,
                    ..
                } => {
                    let src_idx = input_schema.index_of(source_column_name).unwrap();
                    let dest_field = Arc::new(self.schema.field(dest_idx).clone());
                    decode_tasks.push(DecodeBatchTask::Decode {
                        src_idx,
                        dest_field,
                    });
                }
            }
        }

        let target_batch_size = context.session_config().batch_size();
        let coalescer = BatchCoalescer::new(Arc::clone(&input_schema), target_batch_size);

        let stream = DecodingStream {
            input: input_stream,
            coalescer,
            schema: Arc::clone(&self.schema),
            input_schema,
            decode_tasks,
            decoding_udf: Arc::clone(&self.decoding_udf),
            config_options: Arc::clone(context.session_config().options()),
            baseline_metrics,
            decoding_future: None,
            is_exhausted: false,
        };

        Ok(Box::pin(stream))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        assert_eq_or_internal_err!(
            input_stats.len(),
            1,
            "DecodeObjectIdsExec wrong number of input statistics"
        );
        let input_stats = &input_stats[0];
        let input_schema = self.input.schema();

        let mut column_statistics = Vec::with_capacity(self.projections.len());
        for proj in &self.projections {
            match proj {
                ObjectIdDecodingExecProjection::Column { source_column, .. } => {
                    let src_idx = input_schema.index_of(source_column)?;
                    let col_stat = input_stats
                        .column_statistics
                        .get(src_idx)
                        .cloned()
                        .unwrap_or_else(ColumnStatistics::new_unknown);
                    column_statistics.push(col_stat);
                }
                ObjectIdDecodingExecProjection::Decode { source_column, .. } => {
                    let src_idx = input_schema.index_of(source_column)?;
                    let col_stat = input_stats
                        .column_statistics
                        .get(src_idx)
                        .map(|s| ColumnStatistics {
                            null_count: s.null_count,
                            distinct_count: s.distinct_count,
                            ..ColumnStatistics::new_unknown()
                        })
                        .unwrap_or_else(ColumnStatistics::new_unknown);
                    column_statistics.push(col_stat);
                }
            }
        }

        Ok(Arc::new(Statistics {
            num_rows: input_stats.num_rows,
            total_byte_size: Precision::Absent,
            column_statistics,
        }))
    }
}

pub struct DecodingStream {
    input: SendableRecordBatchStream,
    coalescer: BatchCoalescer,

    // Captured execution context
    schema: Arc<Schema>,
    input_schema: Arc<Schema>,
    decode_tasks: Vec<DecodeBatchTask>,
    decoding_udf: Arc<ScalarUDF>,
    config_options: Arc<ConfigOptions>,
    baseline_metrics: BaselineMetrics,

    // State machine for async processing
    decoding_future: Option<BoxFuture<'static, DFResult<RecordBatch>>>,
    is_exhausted: bool,
}

impl Stream for DecodingStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let poll = loop {
            if let Some(mut fut) = self.decoding_future.take() {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(result) => break Poll::Ready(Some(result)),
                    Poll::Pending => {
                        self.decoding_future = Some(fut);
                        break Poll::Pending;
                    }
                }
            }

            if self.is_exhausted {
                match self.coalescer.finish_buffered_batch() {
                    Ok(_) => {}
                    Err(e) => break Poll::Ready(Some(Err(e.into()))),
                }
                if let Some(final_batch) = self.coalescer.next_completed_batch() {
                    self.spawn_decode_task(final_batch);
                    continue; // Process the newly spawned task
                }
                break Poll::Ready(None);
            }

            match ready!(Pin::new(&mut self.input).poll_next(cx)) {
                Some(Ok(batch)) => {
                    match self.coalescer.push_batch(batch) {
                        Ok(_) => {}
                        Err(e) => break Poll::Ready(Some(Err(e.into()))),
                    }
                    if let Some(coalesced_batch) = self.coalescer.next_completed_batch() {
                        self.spawn_decode_task(coalesced_batch);
                    }
                }
                Some(Err(e)) => break Poll::Ready(Some(Err(e))),
                None => {
                    self.is_exhausted = true;
                }
            }
        };
        self.baseline_metrics.record_poll(poll)
    }
}

impl RecordBatchStream for DecodingStream {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }
}

impl DecodingStream {
    // Helper to spawn the async task cleanly
    fn spawn_decode_task(&mut self, batch: RecordBatch) {
        let fut = decode_batch(
            batch,
            Arc::clone(&self.schema),
            Arc::clone(&self.input_schema),
            self.decode_tasks.clone(),
            Arc::clone(&self.decoding_udf),
            Arc::clone(&self.config_options),
            self.baseline_metrics.elapsed_compute().clone(),
        );
        self.decoding_future = Some(Box::pin(fut));
    }
}

async fn decode_batch(
    batch: RecordBatch,
    schema_captured: Arc<Schema>,
    input_schema_captured: Arc<Schema>,
    decode_tasks: Vec<DecodeBatchTask>,
    decoding_udf: Arc<ScalarUDF>,
    config_options: Arc<ConfigOptions>,
    timer: Time,
) -> DFResult<RecordBatch> {
    let timer = timer.timer();
    let mut final_arrays: Vec<ArrayRef> = Vec::with_capacity(decode_tasks.len());

    for task in decode_tasks {
        match task {
            DecodeBatchTask::Retain { src_idx } => {
                final_arrays.push(Arc::clone(batch.column(src_idx)));
            }
            DecodeBatchTask::Decode {
                src_idx,
                dest_field,
            } => {
                let col_array = batch.column(src_idx);
                let args = ScalarFunctionArgs {
                    args: vec![ColumnarValue::Array(Arc::clone(col_array))],
                    arg_fields: vec![Arc::new(
                        input_schema_captured.field(src_idx).clone(),
                    )],
                    number_rows: batch.num_rows(),
                    return_field: dest_field,
                    config_options: Arc::clone(&config_options),
                };

                let result = match decoding_udf.as_async() {
                    None => decoding_udf.invoke_with_args(args)?,
                    Some(async_udf) => async_udf.invoke_async_with_args(args).await?,
                };

                final_arrays.push(result.into_array(batch.num_rows())?);
            }
        }
    }
    drop(timer);

    RecordBatch::try_new(schema_captured, final_arrays).map_err(|e| e.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::logical_expr::{ScalarUDFImpl, Signature, Volatility};
    use datafusion::physical_plan::statistics::StatisticsContext;
    use rdf_fusion_encoding::TermEncoding;
    use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;

    #[test]
    fn statistics_keeps_row_count_and_clears_id_only_stats_on_decoded_columns() {
        let id_stats = full_col_stats(0, 100, 1, 100, 400);
        let price_stats = full_col_stats(5, 42, 10, 999, 400);
        let input = FixedStatsExec::with_partitions(
            &[("id", false), ("price", true)],
            row_stats(100, 800, vec![id_stats.clone(), price_stats.clone()]),
            vec![
                row_stats(60, 480, vec![id_stats.clone(), price_stats.clone()]),
                row_stats(40, 320, vec![id_stats.clone(), price_stats]),
            ],
        );

        let exec = decode_exec(
            input,
            vec![
                ObjectIdDecodingExecProjection::Decode {
                    source_column: "price".to_owned(),
                    target_column: "price".to_owned(),
                },
                ObjectIdDecodingExecProjection::Column {
                    source_column: "id".to_owned(),
                    target_column: "id_renamed".to_owned(),
                },
            ],
        );

        let stats = stats_of(&exec, None);
        assert_eq!(stats.num_rows, Precision::Exact(100));
        assert_eq!(stats.total_byte_size, Precision::Absent);
        assert_eq!(
            stats.column_statistics[0],
            ColumnStatistics {
                null_count: Precision::Exact(5),
                distinct_count: Precision::Inexact(42),
                ..ColumnStatistics::new_unknown()
            }
        );
        assert_eq!(stats.column_statistics[1], id_stats);

        let partition_1 = stats_of(&exec, Some(1));
        assert_eq!(partition_1.num_rows, Precision::Exact(40));
        assert_eq!(partition_1.total_byte_size, Precision::Absent);
    }

    #[test]
    fn statistics_with_memory_source_preserves_row_count() {
        let exec = decode_exec(
            mem_int32_exec("a", vec![1, 2, 3, 4, 5]),
            vec![ObjectIdDecodingExecProjection::Decode {
                source_column: "a".to_owned(),
                target_column: "a".to_owned(),
            }],
        );

        let stats = stats_of(&exec, None);
        assert_eq!(stats.num_rows, Precision::Exact(5));
        assert_eq!(stats.total_byte_size, Precision::Absent);
    }

    fn stats_of(plan: &dyn ExecutionPlan, partition: Option<usize>) -> Arc<Statistics> {
        StatisticsContext::new()
            .compute(plan, &StatisticsArgs::new().with_partition(partition))
            .unwrap()
    }

    fn decode_exec(
        input: Arc<dyn ExecutionPlan>,
        projections: Vec<ObjectIdDecodingExecProjection>,
    ) -> DecodeObjectIdsExec {
        let udf = Arc::new(ScalarUDF::from(DummyDecodeUdf {
            signature: Signature::any(1, Volatility::Immutable),
        }));
        DecodeObjectIdsExec::try_new(input, projections, udf).unwrap()
    }

    fn mem_int32_exec(column: &str, values: Vec<i32>) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            column,
            DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(values))],
        )
        .unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).unwrap()
    }

    fn full_col_stats(
        nulls: usize,
        distinct: usize,
        min: i32,
        max: i32,
        bytes: usize,
    ) -> ColumnStatistics {
        ColumnStatistics {
            null_count: Precision::Exact(nulls),
            distinct_count: Precision::Inexact(distinct),
            min_value: Precision::Exact(ScalarValue::Int32(Some(min))),
            max_value: Precision::Exact(ScalarValue::Int32(Some(max))),
            sum_value: Precision::Exact(ScalarValue::Int32(Some(min + max))),
            byte_size: Precision::Exact(bytes),
        }
    }

    fn row_stats(
        num_rows: usize,
        total_bytes: usize,
        column_statistics: Vec<ColumnStatistics>,
    ) -> Statistics {
        Statistics {
            num_rows: Precision::Exact(num_rows),
            total_byte_size: Precision::Exact(total_bytes),
            column_statistics,
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct DummyDecodeUdf {
        signature: Signature,
    }

    impl ScalarUDFImpl for DummyDecodeUdf {
        fn name(&self) -> &str {
            "dummy_decode"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
            Ok(PLAIN_TERM_ENCODING.data_type().clone())
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
            unreachable!("not invoked in statistics tests")
        }
    }

    #[derive(Debug)]
    struct FixedStatsExec {
        properties: Arc<PlanProperties>,
        all_stats: Arc<Statistics>,
        partition_stats: Vec<Arc<Statistics>>,
    }

    impl FixedStatsExec {
        fn with_partitions(
            columns: &[(&str, bool)],
            all_stats: Statistics,
            partition_stats: Vec<Statistics>,
        ) -> Arc<Self> {
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|(name, nullable)| Field::new(*name, DataType::Int32, *nullable))
                    .collect::<Vec<_>>(),
            ));
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(partition_stats.len().max(1)),
                datafusion::physical_plan::execution_plan::EmissionType::Incremental,
                datafusion::physical_plan::execution_plan::Boundedness::Bounded,
            ));
            Arc::new(Self {
                properties,
                all_stats: Arc::new(all_stats),
                partition_stats: partition_stats.into_iter().map(Arc::new).collect(),
            })
        }
    }

    impl DisplayAs for FixedStatsExec {
        fn fmt_as(
            &self,
            _t: DisplayFormatType,
            f: &mut std::fmt::Formatter,
        ) -> std::fmt::Result {
            write!(f, "FixedStatsExec")
        }
    }

    impl ExecutionPlan for FixedStatsExec {
        fn name(&self) -> &str {
            "FixedStatsExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
        ) -> DFResult<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> DFResult<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> DFResult<SendableRecordBatchStream> {
            unreachable!("not executed in statistics tests")
        }

        fn statistics_from_inputs(
            &self,
            _input_stats: &[Arc<Statistics>],
            args: &StatisticsArgs,
        ) -> DFResult<Arc<Statistics>> {
            match args.partition() {
                None => Ok(Arc::clone(&self.all_stats)),
                Some(p) => Ok(Arc::clone(&self.partition_stats[p])),
            }
        }
    }
}
