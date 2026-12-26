use crate::hash_lookups::skip_hash_lookups;
use crate::join_keys::{JoinKeys, KeyedScan, has_dynamic_filter};
use crate::switch::{QuadTableSwitch, SwitchDecision};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Statistics, plan_err};
use datafusion::config::ConfigOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder,
};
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
use std::sync::{Arc, OnceLock};
use tokio::sync::OnceCell;
use tracing::debug;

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
/// If the dynamic filter of a hash join restricts a column to a few values, the scan uses them for
/// pruning before it starts (see `KeyedScan`). If the predicate only
/// consists of filters with a hash table lookup instead, they are only used for pruning (see `skip_hash_lookups`).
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
    /// The join keys in the dynamic filters. They are searched on the first poll of any partition.
    ///
    /// This does not use an async cell, such that the partitions of a scan without join keys start
    /// independently of each other (see [`yield_to_siblings`]).
    join_keys: Arc<OnceLock<Option<JoinKeys>>>,
    /// The scan that is executed instead of `inner` if a dynamic filter contains join keys. It is
    /// created on the first poll of any partition and shared by all partitions.
    keyed_scan: Arc<OnceCell<Option<KeyedScan>>>,
    /// The scan that is executed instead of `inner` if there are no join keys, but only
    /// dynamic filters with a hash table lookup (see [`skip_hash_lookups`]). Shared by all partitions.
    unkeyed_scan: Arc<OnceLock<Option<Arc<DataSourceExec>>>>,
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
            join_keys: Arc::new(OnceLock::new()),
            keyed_scan: Arc::new(OnceCell::new()),
            unkeyed_scan: Arc::new(OnceLock::new()),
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

    /// Returns the scan that uses the join `keys` of the dynamic filters.
    async fn keyed_scan(
        &self,
        keys: &JoinKeys,
        context: &TaskContext,
    ) -> Option<&KeyedScan> {
        self.keyed_scan
            .get_or_init(|| {
                Box::pin(async {
                    KeyedScan::try_new(&self.inner, keys, context)
                        .await
                        .unwrap_or_else(|error| {
                            // The inner scan is still correct.
                            debug!("Using the join keys of the scan failed: {error}");
                            None
                        })
                })
            })
            .await
            .as_ref()
    }

    /// Returns the scan to execute if there are no join keys.
    fn unkeyed_scan(&self) -> &Arc<DataSourceExec> {
        self.unkeyed_scan
            .get_or_init(|| skip_hash_lookups(&self.inner))
            .as_ref()
            .unwrap_or(&self.inner)
    }

    /// Limits the number of partitions, such that each partition is estimated to scan at least
    /// `repartition_file_min_size` bytes.
    ///
    /// As every partition opens the file on its own, splitting the few pages that may remain after
    /// eager pruning mostly multiplies the fixed cost of opening a file. Hence, the bytes estimated
    /// after eager pruning are used, if available.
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

    /// Splits the inner scan into up to `target_partitions` partitions.
    ///
    /// DataFusion splits the files into byte ranges of the same size. As the quad tables are sorted,
    /// the rows that match a quad pattern are usually next to each other, and most of these byte
    /// ranges would not contain any of them. Hence, the row groups that remain after eager pruning
    /// are split instead, without cutting inside a row group (which would duplicate dictionary and
    /// boundary page decoding).
    fn repartition_inner(
        &self,
        target_partitions: usize,
        config: &ConfigOptions,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(scan_config) =
            self.inner.data_source().downcast_ref::<FileScanConfig>()
            && (scan_config.file_groups.len() == 1
                || scan_config.output_ordering.is_empty())
        {
            let files: Vec<PartitionedFile> = scan_config
                .file_groups
                .iter()
                .flat_map(|group| group.files().iter().cloned())
                .collect();
            if let Some(groups) = split_selected_row_groups(&files, target_partitions) {
                if groups.len() <= scan_config.file_groups.len() {
                    return Ok(None);
                }
                let scan_config = FileScanConfigBuilder::from(scan_config.clone())
                    .with_file_groups(groups)
                    .build();
                return Ok(Some(DataSourceExec::from_data_source(scan_config)));
            }
        }
        self.inner.repartitioned(target_partitions, config)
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
            join_keys: Arc::new(OnceLock::new()),
            keyed_scan: Arc::new(OnceCell::new()),
            unkeyed_scan: Arc::new(OnceLock::new()),
        }))
    }
}

/// Lets the sibling partitions start before this partition starts to decode.
///
/// The partition that initializes a shared cell wakes the partitions waiting for it. Tokio puts the
/// last one into the LIFO slot of the current worker, from which no other worker can steal it.
/// Without yielding, it would only start once this partition returns to the scheduler, which can
/// take as long as the entire scan if most rows are filtered while decoding.
async fn yield_to_siblings() {
    tokio::task::yield_now().await;
}

/// The number of rows of each row group of a file. Attached to the files by eager pruning.
pub(crate) struct RowGroupRows(pub(crate) Vec<usize>);

/// Splits the selected row groups of the `files` into up to `n` groups, preserving their order and
/// balancing the number of selected rows per group. Never splits within a row group. Returns
/// [`None`] if a file has not been pruned.
fn split_selected_row_groups(
    files: &[PartitionedFile],
    n: usize,
) -> Option<Vec<FileGroup>> {
    let mut row_groups = Vec::new();
    for (file_idx, file) in files.iter().enumerate() {
        let access_plan = file.extension::<ParquetAccessPlan>()?;
        let RowGroupRows(num_rows) = file.extension::<RowGroupRows>()?;
        for (row_group, access) in access_plan.inner().iter().enumerate() {
            let count = match access {
                RowGroupAccess::Skip => 0,
                RowGroupAccess::Scan => num_rows[row_group],
                RowGroupAccess::Selection(selection) => selection.row_count(),
            };
            if count > 0 {
                row_groups.push((file_idx, row_group, count));
            }
        }
    }
    if row_groups.len() <= 1 || n <= 1 {
        return Some(Vec::new());
    }

    // Partition the contiguous sequence of row groups into at most `n` groups minimizing the
    // maximum selected row count per group.
    let mut lo = row_groups.iter().map(|(_, _, c)| *c).max().unwrap_or(0);
    let mut hi: usize = row_groups.iter().map(|(_, _, c)| *c).sum();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if count_rg_groups(&row_groups, mid) <= n {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }

    let mut groups: Vec<Vec<(usize, usize)>> = Vec::new();
    let mut current_rows = 0;
    for &(file_idx, row_group, count) in &row_groups {
        if groups.is_empty() || current_rows + count > lo {
            groups.push(Vec::new());
            current_rows = 0;
        }
        groups.last_mut().unwrap().push((file_idx, row_group));
        current_rows += count;
    }

    let groups = groups.iter().map(|rgs| {
        rgs.chunk_by(|a, b| a.0 == b.0)
            .map(|rgs| select_row_groups(&files[rgs[0].0], rgs))
            .collect()
    });
    Some(groups.map(FileGroup::new).collect())
}

fn count_rg_groups(row_groups: &[(usize, usize, usize)], limit: usize) -> usize {
    let mut groups = 1;
    let mut current = 0;
    for &(_, _, count) in row_groups {
        if current + count > limit {
            groups += 1;
            current = count;
        } else {
            current += count;
        }
    }
    groups
}

/// Restricts the access plan of the `file` to the row groups in `rgs` (file, row group).
fn select_row_groups(file: &PartitionedFile, rgs: &[(usize, usize)]) -> PartitionedFile {
    let mut access_plan = file
        .extension::<ParquetAccessPlan>()
        .expect("Checked by the caller")
        .clone();
    let RowGroupRows(num_rows) = file
        .extension::<RowGroupRows>()
        .expect("Checked by the caller");
    let mut kept = rgs.iter().map(|&(_, idx)| idx).peekable();
    for row_group in 0..num_rows.len() {
        if kept.next_if_eq(&row_group).is_none() {
            access_plan.skip(row_group);
        }
    }
    file.clone().with_extension(access_plan)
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

        let inner = self.repartition_inner(target_partitions, config)?;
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
        // The dynamic filters are only populated once the build side of the join is complete.
        // Hence, they are used on the first poll of any partition, which a hash join only does
        // after completing its filter.
        if !has_dynamic_filter(&self.inner) {
            return self.inner.execute(partition, context);
        }

        let planned = self.clone();
        let stream = futures::stream::once(async move {
            let switch = planned.quad_table_switch.as_ref().filter(|_| {
                context
                    .session_config()
                    .rdf_fusion_options_or_default()
                    .execution
                    .quad_table_switching
            });
            let Some(keys) = planned
                .join_keys
                .get_or_init(|| JoinKeys::find(&planned.inner))
            else {
                if let Some(switch) = switch {
                    switch.keep_without_join_keys();
                }
                return planned.unkeyed_scan().execute(partition, context);
            };

            let keyed = planned.keyed_scan(keys, &context).await;
            if let Some(switch) = switch {
                let decision = switch.decision(&planned, keyed, &context).await;
                if let SwitchDecision::Switched(switched) = decision.as_ref() {
                    yield_to_siblings().await;
                    let plan = switched.scan();
                    let num_partitions =
                        plan.properties().output_partitioning().partition_count();
                    return if partition < num_partitions {
                        plan.execute(partition, context)
                    } else {
                        Ok(Box::pin(EmptyRecordBatchStream::new(planned.schema()))
                            as SendableRecordBatchStream)
                    };
                }
            }
            yield_to_siblings().await;
            keyed
                .map_or_else(|| planned.unkeyed_scan(), |keyed| &keyed.scan)
                .execute(partition, context)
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

        if t == DisplayFormatType::Verbose
            && let Some(Some(keyed)) = self.keyed_scan.get()
        {
            write!(f, ", join_keys={keyed}")?;
        }
        if t == DisplayFormatType::Verbose
            && let Some(Some(_)) = self.unkeyed_scan.get()
        {
            write!(f, ", hash_lookup=[only used for pruning]")?;
        }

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

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};

    fn make_file(
        name: &str,
        accesses: Vec<RowGroupAccess>,
        rg_rows: Vec<usize>,
    ) -> PartitionedFile {
        PartitionedFile::new(name, 1000)
            .with_extension(ParquetAccessPlan::new(accesses))
            .with_extension(RowGroupRows(rg_rows))
    }

    fn selected_counts(groups: &[FileGroup]) -> Vec<Vec<usize>> {
        groups
            .iter()
            .map(|group| {
                group
                    .files()
                    .iter()
                    .flat_map(|file| {
                        let plan = file.extension::<ParquetAccessPlan>().unwrap();
                        let RowGroupRows(rows) =
                            file.extension::<RowGroupRows>().unwrap();
                        plan.inner()
                            .iter()
                            .enumerate()
                            .map(|(rg, access)| match access {
                                RowGroupAccess::Skip => 0,
                                RowGroupAccess::Scan => rows[rg],
                                RowGroupAccess::Selection(sel) => sel.row_count(),
                            })
                            .filter(|&c| c > 0)
                            .collect::<Vec<_>>()
                    })
                    .collect()
            })
            .collect()
    }

    #[test]
    fn split_selected_row_groups_balances_without_cutting_row_groups() {
        // 3 matching row groups with 5, 8, 7 selected rows across 1 file (20 total).
        let file = make_file(
            "part_0.parquet",
            vec![
                RowGroupAccess::Selection(RowSelection::from(vec![
                    RowSelector::skip(3),
                    RowSelector::select(5),
                ])),
                RowGroupAccess::Scan,
                RowGroupAccess::Selection(RowSelection::from(vec![
                    RowSelector::select(7),
                    RowSelector::skip(1),
                ])),
                RowGroupAccess::Skip,
            ],
            vec![8, 8, 8, 8],
        );

        // With 4 target partitions and 3 row groups: 3 partitions, one per RG.
        let groups = split_selected_row_groups(std::slice::from_ref(&file), 4).unwrap();
        assert_eq!(selected_counts(&groups), vec![vec![5], vec![8], vec![7]]);

        // With 2 target partitions: optimal max load is 13 -> [5, 8] and [7].
        let groups = split_selected_row_groups(&[file], 2).unwrap();
        assert_eq!(selected_counts(&groups), vec![vec![5, 8], vec![7]]);
    }

    #[test]
    fn split_selected_row_groups_across_multiple_files() {
        let f0 = make_file(
            "part_0.parquet",
            vec![RowGroupAccess::Scan, RowGroupAccess::Scan],
            vec![10, 10],
        );
        let f1 = make_file("part_1.parquet", vec![RowGroupAccess::Scan], vec![20]);

        let groups = split_selected_row_groups(&[f0, f1], 2).unwrap();
        assert_eq!(selected_counts(&groups), vec![vec![10, 10], vec![20]]);
        assert_eq!(groups[0].len(), 1);
        assert_eq!(groups[1].len(), 1);
    }

    #[test]
    fn split_selected_row_groups_single_rg_does_not_split() {
        let file = make_file("part_0.parquet", vec![RowGroupAccess::Scan], vec![100]);
        let groups = split_selected_row_groups(&[file], 4).unwrap();
        assert!(groups.is_empty());
    }

    #[test]
    fn split_selected_row_groups_returns_none_for_unpruned_file() {
        let file = PartitionedFile::new("part_0.parquet", 1000);
        assert!(split_selected_row_groups(&[file], 4).is_none());
    }

    #[test]
    fn repartitioned_splits_multiple_file_groups_by_row_groups() {
        let f0 = make_file(
            "part_0.parquet",
            vec![RowGroupAccess::Scan, RowGroupAccess::Scan],
            vec![10, 10],
        );
        let f1 = make_file(
            "part_1.parquet",
            vec![RowGroupAccess::Scan, RowGroupAccess::Scan],
            vec![10, 10],
        );

        let groups = repartition_groups(
            vec![FileGroup::new(vec![f0]), FileGroup::new(vec![f1])],
            4,
        )
        .unwrap();
        assert_eq!(
            selected_counts(&groups),
            vec![vec![10], vec![10], vec![10], vec![10]]
        );
        // Split by row group access plans, not by byte ranges.
        assert!(
            groups
                .iter()
                .flat_map(FileGroup::iter)
                .all(|file| file.range.is_none())
        );
    }

    #[test]
    fn repartitioned_does_not_byte_split_when_rgs_do_not_exceed_groups() {
        let f0 = make_file("part_0.parquet", vec![RowGroupAccess::Scan], vec![10]);
        let f1 = make_file("part_1.parquet", vec![RowGroupAccess::Scan], vec![10]);

        let groups = repartition_groups(
            vec![FileGroup::new(vec![f0]), FileGroup::new(vec![f1])],
            4,
        );
        assert!(groups.is_none());
    }

    fn repartition_groups(
        file_groups: Vec<FileGroup>,
        target_partitions: usize,
    ) -> Option<Vec<FileGroup>> {
        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::ParquetSource;
        use datafusion::datasource::table_schema::TableSchema;

        let source = Arc::new(ParquetSource::new(TableSchema::from(Arc::new(
            Schema::empty(),
        ))));
        let scan_config = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("memory:///").unwrap(),
            source,
        )
        .with_file_groups(file_groups)
        .build();
        let scan = ParquetQuadScanExec::try_new(
            QuadPattern::all_quads(),
            Arc::new(DataSourceExec::new(Arc::new(scan_config))),
            ExecutionPlanMetricsSet::new(),
            None,
        )
        .unwrap();

        let mut config = ConfigOptions::new();
        config.optimizer.repartition_file_min_size = 1;
        let repartitioned = scan.repartitioned(target_partitions, &config).unwrap()?;
        let scan = repartitioned.downcast_ref::<ParquetQuadScanExec>().unwrap();
        let scan_config = scan
            .inner_scan()
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap();
        Some(scan_config.file_groups.clone())
    }
}
