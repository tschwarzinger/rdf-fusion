//! Exposes any DataFusion [`ExecutionPlan`] of an extension as a [`Scan`].
//!
//! The pushdown is replayed inside the extension with the rules of DataFusion. Hence, existing
//! scans (e.g., the Parquet quad scan) can be used without any changes.

use crate::filter::{FilterMirror, FilterSupport, ScanFilter};
use crate::scan::{BoundScan, Pushdown, Scan, SortKey};
use arrow::compute::SortOptions;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Statistics, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase,
    FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PhysicalExpr,
    PlanProperties, StatisticsArgs, StatisticsContext,
};
use futures::StreamExt;
use rdf_fusion_common::DFResult;
use std::collections::BTreeMap;
use std::fmt::Formatter;
use std::sync::{Arc, Mutex};

#[derive(Debug)]
pub struct PlanScan {
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
}

impl PlanScan {
    pub fn new(plan: Arc<dyn ExecutionPlan>, context: Arc<TaskContext>) -> Self {
        Self { plan, context }
    }

    fn sort_exprs(&self, sort: &[SortKey]) -> Vec<PhysicalSortExpr> {
        let schema = self.plan.schema();
        sort.iter()
            .map(|key| {
                let idx = key.column as usize;
                PhysicalSortExpr {
                    expr: Arc::new(Column::new(schema.field(idx).name(), idx)),
                    options: SortOptions {
                        descending: key.descending,
                        nulls_first: key.nulls_first,
                    },
                }
            })
            .collect()
    }
}

#[async_trait]
impl Scan for PlanScan {
    fn description(&self) -> String {
        display(&self.plan)
    }

    fn schema(&self) -> SchemaRef {
        self.plan.schema()
    }

    fn num_partitions(&self) -> usize {
        self.plan.output_partitioning().partition_count()
    }

    fn orderings(&self) -> Vec<Vec<SortKey>> {
        self.plan
            .properties()
            .eq_properties
            .oeq_class()
            .iter()
            .map(|ordering| {
                ordering
                    .iter()
                    .map_while(|sort| {
                        Some(SortKey {
                            column: sort.expr.downcast_ref::<Column>()?.index() as u32,
                            descending: sort.options.descending,
                            nulls_first: sort.options.nulls_first,
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .filter(|ordering| !ordering.is_empty())
            .collect()
    }

    fn statistics(&self) -> DFResult<Statistics> {
        let statistics = StatisticsContext::new()
            .compute(self.plan.as_ref(), &StatisticsArgs::new())?;
        Ok(statistics.as_ref().clone())
    }

    fn repartitioned(&self, target_partitions: usize) -> DFResult<Option<Arc<dyn Scan>>> {
        let config = self.context.session_config().options();
        let plan = self.plan.repartitioned(target_partitions, config)?;
        Ok(plan.map(|plan| {
            Arc::new(PlanScan::new(plan, Arc::clone(&self.context))) as Arc<dyn Scan>
        }))
    }

    fn projected(&self, columns: &[usize]) -> DFResult<Option<Arc<dyn Scan>>> {
        let schema = self.plan.schema();
        let columns = columns
            .iter()
            .map(|idx| {
                let name = schema.field(*idx).name().clone();
                (
                    Arc::new(Column::new(&name, *idx)) as Arc<dyn PhysicalExpr>,
                    name,
                )
            })
            .collect::<Vec<_>>();
        let projection = ProjectionExec::try_new(columns, Arc::clone(&self.plan))?;
        let plan = self.plan.try_swapping_with_projection(&projection)?;
        Ok(plan.map(|plan| {
            Arc::new(PlanScan::new(plan, Arc::clone(&self.context))) as Arc<dyn Scan>
        }))
    }

    fn filter_support(&self, filter: &Arc<dyn PhysicalExpr>) -> FilterSupport {
        let config = self.context.session_config().options();
        match push_filters(&self.plan, vec![Arc::clone(filter)], config) {
            Ok((_, exact)) if exact.first() == Some(&true) => FilterSupport::Exact,
            Ok((plan, _)) if !Arc::ptr_eq(&plan, &self.plan) => FilterSupport::Pruning,
            _ => FilterSupport::Unsupported,
        }
    }

    fn supports_sort(&self, sort: &[SortKey]) -> bool {
        matches!(
            self.plan.try_pushdown_sort(&self.sort_exprs(sort)),
            Ok(SortOrderPushdownResult::Exact { .. })
        )
    }

    async fn bind(&self, pushdown: Pushdown) -> DFResult<Arc<dyn BoundScan>> {
        let config = self.context.session_config().options();
        let Pushdown {
            filters,
            fetch,
            sort,
        } = pushdown;

        let mut plan = self.plan.reset_state_if_supported()?;
        if !sort.is_empty() {
            match plan.try_pushdown_sort(&self.sort_exprs(&sort))? {
                SortOrderPushdownResult::Exact { inner } => plan = inner,
                _ => return internal_err!("The scan cannot fulfill the requested order"),
            }
        }
        let live = filters
            .iter()
            .filter_map(|filter| filter.live.clone())
            .collect::<Vec<_>>();
        for filter in &live {
            filter.refresh();
        }
        if !filters.is_empty() {
            let exprs = filters.into_iter().map(|ScanFilter { expr, .. }| expr);
            plan = push_filters(&plan, exprs.collect(), config)?.0;
        }
        if let Some(limited) = fetch.and_then(|fetch| plan.with_fetch(Some(fetch))) {
            plan = limited;
        }
        if plan.output_partitioning().partition_count() > self.num_partitions() {
            return internal_err!("The bound scan has more partitions than the scan");
        }
        Ok(Arc::new(BoundPlanScan {
            plan,
            context: Arc::clone(&self.context),
            live,
        }))
    }
}

trait ResetState {
    fn reset_state_if_supported(&self) -> DFResult<Arc<dyn ExecutionPlan>>;
}

impl ResetState for Arc<dyn ExecutionPlan> {
    /// A scan may be bound multiple times, but the state of a plan must not be shared.
    fn reset_state_if_supported(&self) -> DFResult<Arc<dyn ExecutionPlan>> {
        datafusion::physical_plan::execution_plan::reset_plan_states(Arc::clone(self))
    }
}

fn display(plan: &Arc<dyn ExecutionPlan>) -> String {
    let display = DisplayableExecutionPlan::new(plan.as_ref());
    if plan.children().is_empty() {
        return display.one_line().to_string().trim_end().to_owned();
    }
    display
        .indent(false)
        .to_string()
        .lines()
        .map(str::trim)
        .collect::<Vec<_>>()
        .join(" <- ")
}

/// Pushes the `filters` into the `plan`. Returns the new plan and for each filter, whether it is
/// guaranteed that all rows match.
fn push_filters(
    plan: &Arc<dyn ExecutionPlan>,
    filters: Vec<Arc<dyn PhysicalExpr>>,
    config: &ConfigOptions,
) -> DFResult<(Arc<dyn ExecutionPlan>, Vec<bool>)> {
    let result = Arc::new(Mutex::new(vec![false; filters.len()]));
    let producer = Arc::new(FilterProducer {
        input: Arc::clone(plan),
        filters,
        result: Arc::clone(&result),
    });
    // The post-optimization phase is the one of dynamic filters. Scans treat static filters in the
    // same way in both phases.
    let rule = FilterPushdown::new_post_optimization();
    let optimized = rule.optimize(producer, config)?;
    let plan = Arc::clone(optimized.children()[0]);
    let exact = result.lock().expect("Not poisoned").clone();
    Ok((plan, exact))
}

/// A temporary node that pushes the filters of the host into its input.
#[derive(Debug)]
struct FilterProducer {
    input: Arc<dyn ExecutionPlan>,
    filters: Vec<Arc<dyn PhysicalExpr>>,
    result: Arc<Mutex<Vec<bool>>>,
}

impl DisplayAs for FilterProducer {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str("FilterProducer")
    }
}

impl ExecutionPlan for FilterProducer {
    fn name(&self) -> &str {
        "FilterProducer"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        for filter in &self.filters {
            f(filter)?;
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.remove(0),
            filters: self.filters.clone(),
            result: Arc::clone(&self.result),
        }))
    }

    fn execute(
        &self,
        _: usize,
        _: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        internal_err!("FilterProducer is only used for pushing down filters")
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _: &ConfigOptions,
    ) -> DFResult<FilterDescription> {
        let mut description =
            ChildFilterDescription::from_child(&parent_filters, &self.input)?;
        if phase == FilterPushdownPhase::Post {
            description = description.with_self_filters(self.filters.clone());
        }
        Ok(FilterDescription::new().with_child(description))
    }

    fn handle_child_pushdown_result(
        &self,
        _: FilterPushdownPhase,
        result: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if let Some(filters) = result.self_filters.first() {
            *self.result.lock().expect("Not poisoned") = filters
                .iter()
                .map(|filter| matches!(filter.discriminant, PushedDown::Yes))
                .collect();
        }
        Ok(FilterPushdownPropagation::if_all(result))
    }
}

#[derive(Debug)]
struct BoundPlanScan {
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    live: Vec<Arc<FilterMirror>>,
}

impl BoundScan for BoundPlanScan {
    fn execute(&self, partition: usize) -> DFResult<SendableRecordBatchStream> {
        let mut stream = self.plan.execute(partition, Arc::clone(&self.context))?;
        if self.live.is_empty() {
            return Ok(stream);
        }
        let live = self.live.clone();
        let schema = stream.schema();
        let refreshing = futures::stream::poll_fn(move |cx| {
            for filter in &live {
                filter.refresh();
            }
            stream.poll_next_unpin(cx)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, refreshing)))
    }

    fn num_partitions(&self) -> usize {
        self.plan.output_partitioning().partition_count()
    }

    fn metrics(&self) -> Vec<(String, u64)> {
        let mut metrics = BTreeMap::new();
        collect_metrics(&self.plan, &mut metrics);
        metrics.into_iter().collect()
    }

    fn description(&self) -> Option<String> {
        Some(display(&self.plan))
    }
}

fn collect_metrics(plan: &Arc<dyn ExecutionPlan>, metrics: &mut BTreeMap<String, u64>) {
    for metric in plan.metrics().unwrap_or_default().iter() {
        let value = metric.value();
        *metrics.entry(value.name().to_owned()).or_default() += value.as_usize() as u64;
    }
    for child in plan.children() {
        collect_metrics(child, metrics);
    }
}
