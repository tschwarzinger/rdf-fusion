//! The wrapper of the host around a [`Scan`] of another library.
//!
//! `FFI_ExecutionPlan` does not forward the pushdown of filters, limits, and orderings. This node
//! implements the pushdown on the side of the host, keeps the filters, and passes them to the scan
//! when it is executed.

use crate::filter::{
    FfiFilterSnapshot, FilterFormat, FilterSupport, LiveFilter, find_dynamic_filters,
};
use crate::scan::{BoundScan, ForeignScan, Pushdown, Scan, SortKey};
use arrow::array::BooleanArray;
use arrow::compute::filter_record_batch;
use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Statistics, exec_datafusion_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, SchedulingType,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase,
    FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{Count, Metric, MetricValue, MetricsSet, Time};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, PhysicalExpr,
    PlanProperties, StatisticsArgs,
};
use futures::{StreamExt, TryStreamExt};
use rdf_fusion_common::DFResult;
use std::fmt::Formatter;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::OnceCell;

/// How the host pushes filters into the scan of an extension (the workarounds of phase 3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterMode {
    /// The filters are ignored, as with `FFI_ExecutionPlan`.
    Ignore,
    /// (b) The host evaluates the filters on the returned batches.
    Host,
    /// (a) and (c) The extension gets a handle and fetches a new snapshot after each change.
    Live(FilterFormat),
    /// (d) The extension only gets the filters that are known on the first poll.
    Late(FilterFormat),
}

/// What the host uses of the [`Scan`] interface. Disabling parts allows measuring their effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanOptions {
    pub filters: FilterMode,
    pub limit: bool,
    pub sort: bool,
    pub statistics: bool,
}

impl Default for ScanOptions {
    fn default() -> Self {
        Self {
            filters: FilterMode::Late(FilterFormat::Columns),
            limit: true,
            sort: true,
            statistics: true,
        }
    }
}

#[derive(Debug)]
pub struct ExtensionScanExec {
    scan: Arc<dyn Scan>,
    options: ScanOptions,
    filters: Vec<Arc<dyn PhysicalExpr>>,
    fetch: Option<usize>,
    sort: Vec<SortKey>,
    properties: Arc<PlanProperties>,
    /// Shared by all partitions. The scan is bound on the first poll of any partition.
    bound: Arc<OnceCell<Bound>>,
    bind_time: Time,
}

#[derive(Debug)]
struct Bound {
    scan: Arc<dyn BoundScan>,
    filters: Vec<Arc<LiveFilter>>,
}

impl ExtensionScanExec {
    pub fn new(scan: Arc<dyn Scan>, options: ScanOptions) -> Self {
        Self::create(scan, options, Vec::new(), None, Vec::new())
    }

    fn create(
        scan: Arc<dyn Scan>,
        options: ScanOptions,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        fetch: Option<usize>,
        sort: Vec<SortKey>,
    ) -> Self {
        let schema = scan.schema();
        let to_exprs = |keys: &[SortKey]| {
            keys.iter()
                .map(|key| {
                    let idx = key.column as usize;
                    PhysicalSortExpr::new(
                        Arc::new(Column::new(schema.field(idx).name(), idx)),
                        arrow::compute::SortOptions {
                            descending: key.descending,
                            nulls_first: key.nulls_first,
                        },
                    )
                })
                .collect::<Vec<_>>()
        };
        let orderings = match sort.is_empty() {
            true => scan.orderings(),
            false => vec![sort.clone()],
        };
        let equivalences = EquivalenceProperties::new_with_orderings(
            Arc::clone(&schema),
            orderings.iter().map(|ordering| to_exprs(ordering)),
        );
        // The streams of the extension are cooperative if their plans are. As the budget of Tokio is
        // a thread-local of each copy of Tokio, the host must not rely on this.
        let properties = PlanProperties::new(
            equivalences,
            Partitioning::UnknownPartitioning(scan.num_partitions()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::NonCooperative);
        Self {
            scan,
            options,
            filters,
            fetch,
            sort,
            properties: Arc::new(properties),
            bound: Arc::new(OnceCell::new()),
            bind_time: Time::new(),
        }
    }

    pub fn scan(&self) -> &Arc<dyn Scan> {
        &self.scan
    }

    /// The number of times that the extension fetched a changed filter.
    pub fn fetched_snapshots(&self) -> u64 {
        self.bound.get().map_or(0, |bound| {
            bound
                .filters
                .iter()
                .map(|filter| filter.snapshots.load(Ordering::Relaxed))
                .sum()
        })
    }

    /// Creates the executable scan. Must not wait for filters: they are complete if they come from a
    /// hash join, and waiting for other filters (e.g., of a TopK) is a deadlock.
    async fn bind(&self) -> DFResult<Bound> {
        let timer = self.bind_time.timer();
        let (format, live) = match self.options.filters {
            FilterMode::Live(format) => (format, true),
            FilterMode::Late(format) => (format, false),
            FilterMode::Host | FilterMode::Ignore => (FilterFormat::Columns, false),
        };
        let filters = match self.options.filters {
            FilterMode::Host | FilterMode::Ignore => Vec::new(),
            _ => self
                .filters
                .iter()
                .map(|filter| Arc::new(LiveFilter::new(Arc::clone(filter), format)))
                .collect(),
        };
        // The scan must not limit the rows if the host removes some of them afterward.
        let evaluates =
            self.options.filters == FilterMode::Host && !self.filters.is_empty();
        let fetch = self.fetch.filter(|_| !evaluates);

        let foreign =
            (self.scan.as_ref() as &dyn std::any::Any).downcast_ref::<ForeignScan>();
        let scan = match foreign {
            Some(foreign) => foreign.bind_live(&filters, live, fetch, &self.sort).await?,
            None => {
                let filters = filters
                    .iter()
                    .map(|filter| filter.as_local())
                    .collect::<Vec<_>>();
                let pushdown = Pushdown {
                    filters,
                    fetch,
                    sort: self.sort.clone(),
                };
                self.scan.bind(pushdown).await?
            }
        };
        timer.done();
        Ok(Bound { scan, filters })
    }

    fn clone_with(&self, change: impl FnOnce(&mut Parts)) -> Arc<dyn ExecutionPlan> {
        let mut parts = Parts {
            scan: Arc::clone(&self.scan),
            filters: self.filters.clone(),
            fetch: self.fetch,
            sort: self.sort.clone(),
        };
        change(&mut parts);
        Arc::new(Self::create(
            parts.scan,
            self.options,
            parts.filters,
            parts.fetch,
            parts.sort,
        ))
    }
}

struct Parts {
    scan: Arc<dyn Scan>,
    filters: Vec<Arc<dyn PhysicalExpr>>,
    fetch: Option<usize>,
    sort: Vec<SortKey>,
}

impl DisplayAs for ExtensionScanExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> std::fmt::Result {
        let bound = self.bound.get().and_then(|bound| bound.scan.description());
        let description = bound.unwrap_or_else(|| self.scan.description());
        write!(f, "ExtensionScanExec: [{description}]")?;
        if !self.filters.is_empty() {
            write!(f, ", filters={}", self.filters.len())?;
        }
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={fetch}")?;
        }
        if !self.sort.is_empty() {
            write!(f, ", sort={:?}", self.sort)?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ExtensionScanExec {
    fn name(&self) -> &str {
        "ExtensionScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    /// A hash join only computes its dynamic filter if it finds the filter in the probe side.
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        for filter in &self.filters {
            if f(filter)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self.clone_with(|_| {}))
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        _: &ConfigOptions,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let scan = self.scan.repartitioned(target_partitions)?;
        Ok(scan.map(|scan| self.clone_with(|parts| parts.scan = scan)))
    }

    fn execute(
        &self,
        partition: usize,
        _: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let schema = self.schema();
        // `with_new_children` and `reset_state` guarantee that a node is only executed once.
        let this = Self {
            scan: Arc::clone(&self.scan),
            options: self.options,
            filters: self.filters.clone(),
            fetch: self.fetch,
            sort: self.sort.clone(),
            properties: Arc::clone(&self.properties),
            bound: Arc::clone(&self.bound),
            bind_time: self.bind_time.clone(),
        };
        let filters = match self.options.filters {
            FilterMode::Host => self.filters.clone(),
            _ => Vec::new(),
        };
        let fetch = self.fetch;
        let empty = Arc::clone(&schema);
        let stream = futures::stream::once(async move {
            let bound = this.bound.get_or_try_init(|| Box::pin(this.bind())).await?;
            if partition >= bound.scan.num_partitions() {
                return Ok(Box::pin(EmptyRecordBatchStream::new(empty))
                    as SendableRecordBatchStream);
            }
            bound.scan.execute(partition)
        })
        .try_flatten()
        .map(move |batch| evaluate_filters(batch?, &filters));

        let stream = match fetch {
            None => stream.boxed(),
            Some(fetch) => stream
                .scan(fetch, |remaining, batch| {
                    let batch = match batch {
                        Ok(_) if *remaining == 0 => return futures::future::ready(None),
                        Ok(batch) => {
                            let batch = batch.slice(0, batch.num_rows().min(*remaining));
                            *remaining -= batch.num_rows();
                            Ok(batch)
                        }
                        Err(error) => Err(error),
                    };
                    futures::future::ready(Some(batch))
                })
                .boxed(),
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let mut metrics = MetricsSet::new();
        let mut add = |name: String, value: u64| {
            let count = Count::new();
            count.add(value as usize);
            let value = match name.as_str() {
                "output_rows" => MetricValue::OutputRows(count),
                _ => MetricValue::Count {
                    name: name.into(),
                    count,
                },
            };
            metrics.push(Arc::new(Metric::new(value, None)));
        };
        if let Some(bound) = self.bound.get() {
            for (name, value) in bound.scan.metrics() {
                add(name, value);
            }
            add("filter_snapshots".to_owned(), self.fetched_snapshots());
        }
        let time = MetricValue::Time {
            name: "bind_time".into(),
            time: self.bind_time.clone(),
        };
        metrics.push(Arc::new(Metric::new(time, None)));
        Some(metrics)
    }

    fn partition_statistics(
        &self,
        partition: Option<usize>,
    ) -> DFResult<Arc<Statistics>> {
        self.statistics_from_inputs(&[], &StatisticsArgs::new().with_partition(partition))
    }

    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        if !self.options.statistics || args.partition().is_some() {
            return Ok(Arc::new(Statistics::new_unknown(&self.schema())));
        }
        let statistics = self.scan.statistics()?;
        if self.filters.is_empty() && self.fetch.is_none() {
            return Ok(Arc::new(statistics));
        }
        let mut statistics = statistics.to_inexact();
        if self.fetch.is_some() {
            statistics = statistics.with_fetch(self.fetch, 0, 1)?;
        }
        Ok(Arc::new(statistics))
    }

    fn with_fetch(&self, fetch: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        self.options
            .limit
            .then(|| self.clone_with(|parts| parts.fetch = fetch))
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        if !self.filters.is_empty() || !self.sort.is_empty() {
            return Ok(None);
        }
        let schema = self.schema();
        let columns = projection
            .expr()
            .iter()
            .map(|expr| {
                let column = expr.expr.downcast_ref::<Column>()?;
                // Renaming is not part of the interface.
                (schema.field(column.index()).name() == &expr.alias)
                    .then_some(column.index())
            })
            .collect::<Option<Vec<_>>>();
        let Some(columns) = columns else {
            return Ok(None);
        };
        let scan = self.scan.projected(&columns)?;
        Ok(scan.map(|scan| self.clone_with(|parts| parts.scan = scan)))
    }

    fn gather_filters_for_pushdown(
        &self,
        _: FilterPushdownPhase,
        _: Vec<Arc<dyn PhysicalExpr>>,
        _: &ConfigOptions,
    ) -> DFResult<FilterDescription> {
        Ok(FilterDescription::new())
    }

    fn handle_child_pushdown_result(
        &self,
        _: FilterPushdownPhase,
        result: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if self.fetch.is_some() {
            // The limit applies to the rows before the filter. A scan that evaluates the filter
            // first would return other rows.
            return Ok(FilterPushdownPropagation::if_all(result));
        }
        let mut filters = self.filters.clone();
        let mut answers = Vec::new();
        for filter in &result.parent_filters {
            let filter = &filter.filter;
            if !find_dynamic_filters(filter).is_empty() {
                // The producer of a dynamic filter never relies on it. The answer `No` is therefore
                // correct, even if the extension ignores the filter.
                if self.options.filters != FilterMode::Ignore {
                    filters.push(Arc::clone(filter));
                }
                answers.push(PushedDown::No);
                continue;
            }
            let format = match self.options.filters {
                FilterMode::Live(format) | FilterMode::Late(format) => format,
                _ => {
                    answers.push(PushedDown::No);
                    continue;
                }
            };
            match self.support(filter, format) {
                FilterSupport::Unsupported => answers.push(PushedDown::No),
                FilterSupport::Pruning => {
                    filters.push(Arc::clone(filter));
                    answers.push(PushedDown::No);
                }
                FilterSupport::Exact => {
                    filters.push(Arc::clone(filter));
                    answers.push(PushedDown::Yes);
                }
            }
        }
        let changed = filters.len() != self.filters.len();
        Ok(FilterPushdownPropagation {
            filters: answers,
            updated_node: changed
                .then(|| self.clone_with(|parts| parts.filters = filters)),
        })
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DFResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        let keys = order
            .iter()
            .map(|sort| {
                Some(SortKey {
                    column: sort.expr.downcast_ref::<Column>()?.index() as u32,
                    descending: sort.options.descending,
                    nulls_first: sort.options.nulls_first,
                })
            })
            .collect::<Option<Vec<_>>>();
        match keys {
            Some(keys) if self.options.sort && self.scan.supports_sort(&keys) => {
                Ok(SortOrderPushdownResult::Exact {
                    inner: self.clone_with(|parts| parts.sort = keys),
                })
            }
            _ => Ok(SortOrderPushdownResult::Unsupported),
        }
    }
}

impl ExtensionScanExec {
    fn support(
        &self,
        filter: &Arc<dyn PhysicalExpr>,
        format: FilterFormat,
    ) -> FilterSupport {
        let Ok(snapshot) = FfiFilterSnapshot::try_new(filter, format) else {
            return FilterSupport::Unsupported;
        };
        let is_exact = match &snapshot {
            FfiFilterSnapshot::Protobuf(_) => true,
            FfiFilterSnapshot::Columns { exact, .. } => *exact,
        };
        let foreign =
            (self.scan.as_ref() as &dyn std::any::Any).downcast_ref::<ForeignScan>();
        let support = match foreign {
            Some(foreign) => foreign.snapshot_support(snapshot),
            None => self.scan.filter_support(filter),
        };
        match support {
            // The extension has only seen a weaker filter.
            FilterSupport::Exact if !is_exact => FilterSupport::Pruning,
            support => support,
        }
    }
}

fn evaluate_filters(
    mut batch: RecordBatch,
    filters: &[Arc<dyn PhysicalExpr>],
) -> DFResult<RecordBatch> {
    for filter in filters {
        let mask = filter.evaluate(&batch)?.into_array(batch.num_rows())?;
        let mask = mask
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| exec_datafusion_err!("The filter is not a boolean"))?;
        if mask.true_count() < batch.num_rows() {
            batch = filter_record_batch(&batch, mask)?;
        }
    }
    Ok(batch)
}
