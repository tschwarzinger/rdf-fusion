use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::compute::BatchCoalescer;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::assert_eq_or_internal_err;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::config::ConfigOptions;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
};
use datafusion::physical_expr::equivalence::ProjectionMapping;
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_expr::{OrderingRequirements, PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, Time,
};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::Stream;
use futures::future::BoxFuture;
use rdf_fusion_common::DFResult;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

/// Returns whether the order of `plan` stems from a SPARQL `ORDER BY`.
///
/// In contrast to other sorts (e.g., for merging sorted files), an `ORDER BY` always sorts by the
/// binary values of `AS_SORTABLE_BYTES`.
fn has_order_by_below(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let ordering = plan
        .downcast_ref::<SortExec>()
        .map(SortExec::expr)
        .or_else(|| {
            plan.downcast_ref::<SortPreservingMergeExec>()
                .map(SortPreservingMergeExec::expr)
        });
    if let Some(ordering) = ordering {
        let schema = plan.schema();
        return ordering.iter().any(|sort_expr| {
            matches!(sort_expr.expr.data_type(&schema), Ok(DataType::Binary))
        });
    }
    let children = plan.children();
    if children.len() == 1
        && plan
            .maintains_input_order()
            .first()
            .copied()
            .unwrap_or(false)
    {
        return has_order_by_below(children[0]);
    }
    false
}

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
        let mut mapping_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> =
            Vec::with_capacity(projections.len());
        let default_config = Arc::new(ConfigOptions::default());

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
                    mapping_exprs.push((
                        Arc::new(PhysicalColumn::new(source_column_name, src_idx)),
                        target_column_name.clone(),
                    ));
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
                    let dest_field = Arc::new(
                        return_type
                            .as_ref()
                            .clone()
                            .with_name(target_column_name.clone()),
                    );
                    fields.push(Arc::clone(&dest_field));
                    mapping_exprs.push((
                        Arc::new(ScalarFunctionExpr::new(
                            decoding_udf.name(),
                            Arc::clone(&decoding_udf),
                            vec![Arc::new(PhysicalColumn::new(
                                source_column_name,
                                src_idx,
                            ))],
                            dest_field,
                            Arc::clone(&default_config),
                        )),
                        target_column_name.clone(),
                    ));
                }
            }
        }
        let schema = Arc::new(Schema::new(fields));

        // Project input equivalence properties and partitioning so non-decoded columns retain
        // their ordering/equivalences through decoding.
        let input_props = input.properties();
        let projection_mapping =
            ProjectionMapping::try_new(mapping_exprs, &input_schema)?;
        let eq_properties = input_props
            .eq_properties
            .project(&projection_mapping, Arc::clone(&schema));
        let output_partitioning = input
            .output_partitioning()
            .project(&projection_mapping, &input_props.eq_properties);

        let properties = Arc::new(PlanProperties::new(
            eq_properties,
            output_partitioning,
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

    fn maintains_input_order(&self) -> Vec<bool> {
        // Work around DataFusion 55's `handle_custom_pushdown`, which blindly pushes a parent
        // `SortExec` through any custom operator reporting `maintains_input_order() == [true]`
        // without checking whether the operator changes the sort key's type. Report `true` only
        // when there is an `ORDER BY` below us in an order-maintaining chain (including when a
        // `ProjectionExec` between us and the sort projected away the sort key).
        vec![has_order_by_below(&self.input)]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        // If there is an `ORDER BY` below us, requiring the current order prevents that a different
        // parent `SortExec` is pushed through this operator (see `maintains_input_order`).
        let ordering = if has_order_by_below(&self.input) {
            self.input.output_ordering()
        } else {
            None
        };
        vec![
            ordering
                .cloned()
                .map(|ordering| OrderingRequirements::new_soft(ordering.into())),
        ]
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
