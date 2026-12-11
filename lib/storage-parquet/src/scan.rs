use crate::switch::{QuadTableSwitch, SwitchDecision};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Statistics, plan_err};
use datafusion::config::ConfigOptions;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_expr::{
    OrderingRequirements, PhysicalSortExpr, ScalarFunctionExpr,
};
use datafusion::physical_plan::EmptyRecordBatchStream;
use datafusion::physical_plan::execution_plan::{CardinalityEffect, InvariantLevel};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterDescription,
    FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, Metric, MetricValue, MetricsSet,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan,
    InputDistributionRequirements, PhysicalExpr, PlanProperties, SortOrderPushdownResult,
    StatisticsArgs, StatisticsContext,
};
use futures::TryStreamExt;
use rdf_fusion_common::DFResult;
use rdf_fusion_common::config::RdfFusionSessionConfigExt;
use rdf_fusion_logical::quad_pattern::QuadPattern;
use std::any::Any;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

/// The bytes read while planning the scan.
pub(crate) const BYTES_SCANNED_PLANNING: &str = "bytes_scanned_planning";
/// The bytes read while planning the alternative scan of a quad table switch.
const SWITCH_BYTES_SCANNED_PLANNING: &str = "switch_bytes_scanned_planning";
/// The time spent deciding whether to switch the quad table (see `QuadTableSwitch`).
const SWITCH_DECISION_TIME: &str = "switch_decision_time";

/// A filter pushed down into a [`ParquetQuadScanExec`] from a parent operator.
#[derive(Debug, Clone)]
pub(crate) struct PushedFilter {
    phase: FilterPushdownPhase,
    filter: Arc<dyn PhysicalExpr>,
    /// Whether the planned scan reported [`PushedDown::Yes`] for this filter, meaning the parent
    /// operator may have removed it.
    required: bool,
}

/// A change of a [`ParquetQuadScanExec`] by a parent operator after planning.
///
/// The pushdowns are recorded in their order, such that the alternative scan of a quad table
/// switch can replay them (see [`ParquetQuadScanExec::apply_pushdowns`]). The order matters, as a
/// filter that is pushed after a projection refers to the columns of the projection.
#[derive(Debug, Clone)]
pub(crate) enum Pushdown {
    /// A filter pushed into the scan.
    Filter(PushedFilter),
    /// A projection swapped into the scan (e.g., renaming the columns of a subquery).
    Projection(Vec<ProjectionExpr>),
}

impl Pushdown {
    /// Returns whether this is a dynamic filter.
    pub(crate) fn is_dynamic_filter(&self) -> bool {
        matches!(self, Pushdown::Filter(pushed) if pushed.filter.is::<DynamicFilterPhysicalExpr>())
    }
}

/// A physical execution plan for scanning quads in Parquet files.
///
/// This wraps a `DataSourceExec` and prevents pushing down expensive UDF filters into Parquet
/// scanning while allowing inexpensive filters (e.g., term equality) to be pushed down.
///
/// In addition to the metrics of the inner scan, this reports the metrics recorded while planning
/// the scan (e.g., `bytes_scanned_planning` for eager pruning).
///
/// If the storage has multiple quad tables, the scan may switch to another quad table at execution
/// time, once the dynamic filter of a hash join restricts a column to a few values (see
/// `QuadTableSwitch`). Then, the execution metrics of the alternative scan are reported instead
/// of the ones of the planned scan. In addition, `switch_bytes_scanned_planning` reports the bytes
/// read while planning the alternative scan, and `switch_decision_time` reports the time spent
/// deciding whether to switch (including planning the alternative scan).
#[derive(Debug, Clone)]
pub struct ParquetQuadScanExec {
    quad_pattern: QuadPattern,
    inner: Arc<DataSourceExec>,
    planning_metrics: ExecutionPlanMetricsSet,
    quad_table_switch: Option<QuadTableSwitch>,
    pushdowns: Vec<Pushdown>,
}

impl ParquetQuadScanExec {
    pub(crate) fn try_new(
        quad_pattern: QuadPattern,
        inner: Arc<DataSourceExec>,
        planning_metrics: ExecutionPlanMetricsSet,
        quad_table_switch: Option<QuadTableSwitch>,
    ) -> DFResult<Self> {
        Ok(Self {
            quad_pattern,
            inner,
            planning_metrics,
            quad_table_switch,
            pushdowns: Vec::new(),
        })
    }

    /// Returns the scanned quad pattern.
    pub fn quad_pattern(&self) -> &QuadPattern {
        &self.quad_pattern
    }

    /// Returns the inner [`DataSourceExec`].
    pub fn inner_scan(&self) -> &Arc<DataSourceExec> {
        &self.inner
    }

    /// Returns the pushdowns from parent operators into this scan, in their order.
    pub(crate) fn pushdowns(&self) -> &[Pushdown] {
        &self.pushdowns
    }

    /// Re-applies `pushdowns` onto this scan, in their order. Returns [`None`] if a projection or
    /// a required filter cannot be pushed down into this scan.
    pub(crate) fn apply_pushdowns(
        self: Arc<Self>,
        pushdowns: &[Pushdown],
        config: &ConfigOptions,
    ) -> DFResult<Option<Arc<Self>>> {
        let mut scan = self;
        for pushdown in pushdowns {
            let pushed = match pushdown {
                Pushdown::Filter(pushed) => pushed,
                Pushdown::Projection(exprs) => {
                    let projection = ProjectionExec::try_new(
                        exprs.iter().cloned(),
                        Arc::clone(&scan) as Arc<dyn ExecutionPlan>,
                    )?;
                    let Some(swapped) = scan.try_swapping_with_projection(&projection)?
                    else {
                        return Ok(None);
                    };
                    let Some(swapped) = swapped.downcast_ref::<Self>() else {
                        return Ok(None);
                    };
                    scan = Arc::new(swapped.clone());
                    continue;
                }
            };
            let result = ChildPushdownResult {
                parent_filters: vec![ChildFilterPushdownResult {
                    filter: Arc::clone(&pushed.filter),
                    child_results: vec![],
                }],
                self_filters: vec![],
            };
            let propagation =
                scan.inner
                    .handle_child_pushdown_result(pushed.phase, result, config)?;
            if pushed.required
                && !matches!(propagation.filters.first(), Some(PushedDown::Yes))
            {
                return Ok(None);
            }
            if let Some(updated) = propagation.updated_node {
                let Some(wrapped) = scan.wrap_inner(updated) else {
                    return Ok(None);
                };
                scan = wrapped;
            }
        }
        Ok(Some(scan))
    }

    /// Returns the decision whether the scan switched to another quad table, if it has been made.
    pub(crate) fn switch_decision(&self) -> Option<&Arc<SwitchDecision>> {
        self.quad_table_switch.as_ref()?.current_decision()
    }

    /// Limits the number of partitions, such that each partition is estimated to scan at least
    /// `repartition_file_min_size` bytes.
    ///
    /// DataFusion does not know about eager pruning. It repartitions based on the file sizes and
    /// splits a large file into `target_partitions` byte ranges, even if eager pruning left only a
    /// few pages to read. As every byte range opens the file on its own, this mostly multiplies
    /// the fixed cost of opening a file. Hence, the bytes estimated after eager pruning are used
    /// instead, if available.
    fn limit_partitions(
        &self,
        target_partitions: usize,
        config: &ConfigOptions,
    ) -> DFResult<usize> {
        let statistics =
            StatisticsContext::new().compute(self, &StatisticsArgs::new())?;
        let Some(estimated_bytes) = statistics.total_byte_size.get_value() else {
            return Ok(target_partitions);
        };

        let min_size = config.optimizer.repartition_file_min_size.max(1);
        Ok(target_partitions.min((*estimated_bytes / min_size).max(1)))
    }

    fn wrap_inner(&self, inner: Arc<dyn ExecutionPlan>) -> Option<Arc<Self>> {
        let downcast = inner.downcast_ref::<DataSourceExec>()?;
        Some(Arc::new(Self {
            quad_pattern: self.quad_pattern.clone(),
            inner: Arc::new(downcast.clone()),
            planning_metrics: self.planning_metrics.clone(),
            quad_table_switch: self
                .quad_table_switch
                .as_ref()
                .map(QuadTableSwitch::reset),
            pushdowns: self.pushdowns.clone(),
        }))
    }
}

impl ExecutionPlan for ParquetQuadScanExec {
    fn name(&self) -> &str {
        "ParquetQuadScanExec"
    }

    fn static_name() -> &'static str
    where
        Self: Sized,
    {
        "ParquetQuadScanExec"
    }

    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }

    fn check_invariants(&self, check: InvariantLevel) -> DFResult<()> {
        self.inner.check_invariants(check)
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.inner.input_distribution_requirements()
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        self.inner.required_input_ordering()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.inner.maintains_input_order()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.inner.benefits_from_input_partitioning()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        self.inner.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return plan_err!("ParquetQuadScanExec must have no children");
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let new_plan = Arc::clone(&self.inner).reset_state()?;
        let wrapped = self.wrap_inner(new_plan).expect("must be DataSourceExec");
        Ok(wrapped as Arc<dyn ExecutionPlan>)
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        config: &ConfigOptions,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let target_partitions = self.limit_partitions(target_partitions, config)?;
        let current_partitions =
            self.properties().output_partitioning().partition_count();
        if target_partitions <= current_partitions {
            return Ok(None);
        }

        let inner = self.inner.repartitioned(target_partitions, config)?;
        Ok(inner.and_then(|new_inner| {
            self.wrap_inner(new_inner)
                .map(|p| p as Arc<dyn ExecutionPlan>)
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let switching_enabled = context
            .session_config()
            .rdf_fusion_options_or_default()
            .execution
            .quad_table_switching;
        let Some(switch) = self.quad_table_switch.clone().filter(|_| switching_enabled)
        else {
            return self.inner.execute(partition, context);
        };

        // The dynamic filters are only populated once the build side of the join is complete.
        // Hence, the decision is made on the first poll of any partition, which a hash join only
        // does after completing its filter.
        let planned = self.clone();
        let stream = futures::stream::once(async move {
            let decision = switch.decision(&planned, &context).await;
            match decision.as_ref() {
                SwitchDecision::Switched(switched) => {
                    let plan = switched.scan();
                    if partition
                        < plan.properties().output_partitioning().partition_count()
                    {
                        plan.execute(partition, context)
                    } else {
                        Ok(Box::pin(EmptyRecordBatchStream::new(planned.schema()))
                            as SendableRecordBatchStream)
                    }
                }
                _ => planned.inner.execute(partition, context),
            }
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let decision = self.switch_decision().map(Arc::as_ref);
        // Only the scan that has been executed reports execution metrics.
        let executed = match decision {
            Some(SwitchDecision::Switched(switched)) => &switched.scan().inner,
            _ => &self.inner,
        };
        let mut metrics = executed.metrics().unwrap_or_default();
        for metric in self.planning_metrics.clone_inner().iter() {
            metrics.push(Arc::clone(metric));
        }

        if let Some(alternative) = decision.and_then(SwitchDecision::alternative_scan) {
            let bytes = alternative
                .planning_metrics
                .clone_inner()
                .sum_by_name(BYTES_SCANNED_PLANNING)
                .map_or(0, |value| value.as_usize());
            metrics.push(count_metric(SWITCH_BYTES_SCANNED_PLANNING, bytes));
        }
        if let Some(switch) = &self.quad_table_switch
            && decision.is_some()
        {
            metrics.push(Arc::new(Metric::new(
                MetricValue::Time {
                    name: SWITCH_DECISION_TIME.into(),
                    time: switch.decision_time().clone(),
                },
                None,
            )));
        }
        Some(metrics)
    }

    fn partition_statistics(
        &self,
        partition: Option<usize>,
    ) -> DFResult<Arc<Statistics>> {
        StatisticsContext::new()
            .compute(self, &StatisticsArgs::new().with_partition(partition))
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        self.inner.statistics_from_inputs(input_stats, args)
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.inner.child_stats_requests(partition)
    }

    fn supports_limit_pushdown(&self) -> bool {
        self.inner.supports_limit_pushdown()
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let inner = self.inner.with_fetch(limit)?;
        self.wrap_inner(inner).map(|p| p as Arc<dyn ExecutionPlan>)
    }

    fn fetch(&self) -> Option<usize> {
        self.inner.fetch()
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.inner.cardinality_effect()
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let inner = self.inner.try_swapping_with_projection(projection)?;
        Ok(inner.and_then(|new_inner| {
            let mut wrapped = self.wrap_inner(new_inner)?.as_ref().clone();
            wrapped
                .pushdowns
                .push(Pushdown::Projection(projection.expr().to_vec()));
            Some(Arc::new(wrapped) as Arc<dyn ExecutionPlan>)
        }))
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> DFResult<FilterDescription> {
        self.inner
            .gather_filters_for_pushdown(phase, parent_filters, config)
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        config: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let parent_filters: Vec<_> = child_pushdown_result
            .parent_filters
            .iter()
            .map(|f| Arc::clone(&f.filter))
            .collect();
        if parent_filters.is_empty() {
            return Ok(FilterPushdownPropagation {
                filters: vec![],
                updated_node: None,
            });
        }

        let is_pushable: Vec<bool> = parent_filters
            .iter()
            .map(|expr| !contains_udf(expr))
            .collect();

        if !is_pushable.iter().any(|&p| p) {
            return Ok(FilterPushdownPropagation {
                filters: vec![PushedDown::No; parent_filters.len()],
                updated_node: None,
            });
        }

        let mut child_pushdown_result = child_pushdown_result;
        child_pushdown_result
            .parent_filters
            .retain(|f| !contains_udf(&f.filter));
        let candidate_filters: Vec<_> = child_pushdown_result
            .parent_filters
            .iter()
            .map(|f| Arc::clone(&f.filter))
            .collect();
        let inner_propagation = self.inner.handle_child_pushdown_result(
            phase,
            child_pushdown_result,
            config,
        )?;

        let new_pushdowns: Vec<Pushdown> = if inner_propagation.updated_node.is_some() {
            candidate_filters
                .into_iter()
                .zip(&inner_propagation.filters)
                .map(|(filter, pushed)| {
                    Pushdown::Filter(PushedFilter {
                        phase,
                        filter,
                        required: matches!(pushed, PushedDown::Yes),
                    })
                })
                .collect()
        } else {
            Vec::new()
        };

        let mut inner_filters_iter = inner_propagation.filters.into_iter();
        let final_filters = is_pushable
            .into_iter()
            .map(|pushable| {
                if pushable {
                    inner_filters_iter
                        .next()
                        .expect("inner filters length mismatch")
                } else {
                    PushedDown::No
                }
            })
            .collect();

        let updated_node = match inner_propagation.updated_node {
            None => None,
            Some(node) => {
                let mut wrapped = self
                    .wrap_inner(node)
                    .expect("must be DataSourceExec")
                    .as_ref()
                    .clone();
                wrapped.pushdowns.extend(new_pushdowns);
                Some(Arc::new(wrapped) as Arc<dyn ExecutionPlan>)
            }
        };

        Ok(FilterPushdownPropagation {
            filters: final_filters,
            updated_node,
        })
    }

    fn with_new_state(
        &self,
        state: Arc<dyn Any + Send + Sync>,
    ) -> Option<Arc<dyn ExecutionPlan>> {
        let new_inner = self.inner.with_new_state(state)?;
        self.wrap_inner(new_inner)
            .map(|p| p as Arc<dyn ExecutionPlan>)
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DFResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        let result = self.inner.try_pushdown_sort(order)?;
        Ok(result.map(|new_inner| {
            let wrapped = self.wrap_inner(new_inner).expect("must be DataSourceExec");
            wrapped as Arc<dyn ExecutionPlan>
        }))
    }

    fn with_preserve_order(
        &self,
        preserve_order: bool,
    ) -> Option<Arc<dyn ExecutionPlan>> {
        let new_inner = self.inner.with_preserve_order(preserve_order)?;
        self.wrap_inner(new_inner)
            .map(|p| p as Arc<dyn ExecutionPlan>)
    }
}

impl DisplayAs for ParquetQuadScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "ParquetQuadScanExec:")?;
        write!(f, " active_graph={}", self.quad_pattern.active_graph)?;

        if let Some(var) = &self.quad_pattern.graph_variable {
            write!(f, ", graph_variable={var}")?;
        }

        write!(f, ", triple_pattern=[{}]", self.quad_pattern.triple_pattern)?;
        write!(f, ", blank_node_mode={}", self.quad_pattern.blank_node_mode)?;
        write!(f, ", ")?;

        self.inner.data_source().fmt_as(t, f)?;

        // By default, only a switch is shown. The verbose format also explains why a scan kept
        // the planned quad table.
        match (t, self.switch_decision().map(Arc::as_ref)) {
            (_, None | Some(SwitchDecision::NoDynamicFilter)) => {}
            (DisplayFormatType::Verbose, Some(decision)) => {
                write!(f, ", quad_table_switch={decision}")?;
            }
            (_, Some(SwitchDecision::Switched(switched))) => {
                write!(f, ", quad_table_switch={switched}")?;
            }
            (_, Some(SwitchDecision::Kept { .. })) => {}
        }

        Ok(())
    }
}

/// Helper function to check if a physical expression contains a Scalar UDF.
fn contains_udf(expr: &Arc<dyn PhysicalExpr>) -> bool {
    if expr.is::<ScalarFunctionExpr>() {
        return true;
    }
    for child in expr.children() {
        if contains_udf(child) {
            return true;
        }
    }
    false
}

/// Creates a global count metric with the given `name` and `value`.
fn count_metric(name: &'static str, value: usize) -> Arc<Metric> {
    let count = Count::new();
    count.add(value);
    Arc::new(Metric::new(
        MetricValue::Count {
            name: name.into(),
            count,
        },
        None,
    ))
}
