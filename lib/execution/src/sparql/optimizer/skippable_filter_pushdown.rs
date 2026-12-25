use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use rdf_fusion_common::DFResult;
use rdf_fusion_physical::quad_pattern::MaterializedQuadPatternExec;
use std::sync::Arc;

/// Wraps DataFusion's [`FilterPushdown`] rule and skips it when a read-only traversal proves it
/// cannot change the plan.
///
/// - In the pre-optimization phase, only [`FilterExec`] introduces self-filters. If no
///   [`FilterExec`] exists, or if every operator below each [`FilterExec`] is known to never
///   absorb, merge, or relocate parent filters in the pre-optimization phase, the pass is a no-op.
/// - In the post-optimization phase, only dynamic-filter producers ([`HashJoinExec`], top-k
///   [`SortExec`], and [`AggregateExec`]) introduce self-filters. If none are present (or enabled
///   in `config`), the pass is a no-op.
///
/// In addition, the post-optimization phase removes dynamic filters that can block the query (see
/// [`remove_blocking_dynamic_filters`]).
#[derive(Debug)]
pub struct SkippableFilterPushdown {
    inner: FilterPushdown,
    is_post: bool,
}

impl SkippableFilterPushdown {
    /// Creates a pre-optimization [`SkippableFilterPushdown`] rule.
    pub fn new() -> Self {
        Self {
            inner: FilterPushdown::new(),
            is_post: false,
        }
    }

    /// Creates a post-optimization [`SkippableFilterPushdown`] rule.
    pub fn new_post_optimization() -> Self {
        Self {
            inner: FilterPushdown::new_post_optimization(),
            is_post: true,
        }
    }

    fn can_skip(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DFResult<bool> {
        if !self.is_post {
            return can_skip_pre_filter_pushdown(plan, false);
        }

        let mut has_producer = false;
        plan.apply(|node| {
            if node.is::<HashJoinExec>() {
                if config.optimizer.enable_dynamic_filter_pushdown {
                    has_producer = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
            } else if let Some(sort) = node.downcast_ref::<SortExec>() {
                if config.optimizer.enable_topk_dynamic_filter_pushdown
                    && sort.fetch().is_some()
                {
                    has_producer = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
            } else if node.is::<AggregateExec>()
                && config.optimizer.enable_aggregate_dynamic_filter_pushdown
            {
                has_producer = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(!has_producer)
    }
}

impl Default for SkippableFilterPushdown {
    fn default() -> Self {
        Self::new()
    }
}

/// Removes the dynamic filters of joins that may wait forever.
///
/// Before reading its probe side, a [`HashJoinExec`] with [`PartitionMode::CollectLeft`] waits until
/// all output partitions have reported their build side. This does not consider partitions that are
/// never polled. A [`HashJoinExec`] with [`PartitionMode::Partitioned`] does not poll its probe side
/// for partitions with an empty build side, while the other partitions wait.
///
/// `may_skip_partitions` is true if an ancestor may only read some partitions of `plan`.
fn remove_blocking_dynamic_filters(
    plan: Arc<dyn ExecutionPlan>,
    may_skip_partitions: bool,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let join = plan.downcast_ref::<HashJoinExec>();
    let is_partitioned_join =
        join.is_some_and(|join| *join.partition_mode() == PartitionMode::Partitioned);
    // These operators read all partitions of their input.
    let reads_all_partitions = plan.is::<RepartitionExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<SortPreservingMergeExec>();

    let old_children = plan.children();
    let mut children = Vec::with_capacity(old_children.len());
    let mut has_changed = false;
    for (idx, child) in old_children.into_iter().enumerate() {
        let is_probe_side = is_partitioned_join && idx == 1;
        let new_child = remove_blocking_dynamic_filters(
            Arc::clone(child),
            is_probe_side || (may_skip_partitions && !reads_all_partitions),
        )?;
        has_changed |= !Arc::ptr_eq(child, &new_child);
        children.push(new_child);
    }

    let is_blocking = may_skip_partitions
        && plan.output_partitioning().partition_count() > 1
        && join.is_some_and(|join| {
            *join.partition_mode() == PartitionMode::CollectLeft
                && join.dynamic_filter_expr().is_some()
        });
    let plan = if has_changed {
        plan.with_new_children(children)?
    } else {
        plan
    };
    match plan.downcast_ref::<HashJoinExec>() {
        Some(join) if is_blocking => Ok(Arc::new(join.builder().reset_state().build()?)),
        _ => Ok(plan),
    }
}

/// Returns whether a subtree is guaranteed to have no pre-optimization filter pushdown effect.
///
/// `under_filter` is true once an enclosing [`FilterExec`] has been visited.
fn can_skip_pre_filter_pushdown(
    plan: &Arc<dyn ExecutionPlan>,
    under_filter: bool,
) -> DFResult<bool> {
    if plan.is::<FilterExec>() {
        // Stacked `FilterExec`s can merge in the pre-optimization phase.
        if under_filter {
            return Ok(false);
        }
        for child in plan.children() {
            if !can_skip_pre_filter_pushdown(child, true)? {
                return Ok(false);
            }
        }
        return Ok(true);
    }

    if under_filter && !is_known_non_absorbing_pre_filter_op(plan) {
        return Ok(false);
    }

    for child in plan.children() {
        if !can_skip_pre_filter_pushdown(child, under_filter)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Operators that never absorb, eliminate, or relocate parent filters in `FilterPushdownPhase::Pre`.
fn is_known_non_absorbing_pre_filter_op(node: &Arc<dyn ExecutionPlan>) -> bool {
    node.is::<HashJoinExec>()
        || node.is::<NestedLoopJoinExec>()
        || node.is::<CrossJoinExec>()
        || node.is::<ProjectionExec>()
        || node.is::<UnionExec>()
        || node.is::<AggregateExec>()
        || node.is::<GlobalLimitExec>()
        || node.is::<LocalLimitExec>()
        || node.is::<CoalescePartitionsExec>()
        || node.is::<RepartitionExec>()
        || node.is::<MaterializedQuadPatternExec>()
        || node.is::<EmptyExec>()
        || node.is::<PlaceholderRowExec>()
        || matches!(node.name(), "MemoryQuadScanExec" | "DecodeObjectIdsExec")
}

impl PhysicalOptimizerRule for SkippableFilterPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if self.can_skip(&plan, context.config_options())? {
            return Ok(plan);
        }
        let plan = self.inner.optimize_with_context(plan, context)?;
        if self.is_post {
            remove_blocking_dynamic_filters(plan, false)
        } else {
            Ok(plan)
        }
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema_check(&self) -> bool {
        self.inner.schema_check()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sparql::optimizer::test_utils::{
        plan_str, single_col_schema, single_partition_config,
    };
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
    use datafusion::physical_plan::empty::EmptyExec;

    #[test]
    fn skippable_filter_pushdown_skips_when_no_filter_or_producer() {
        let config = single_partition_config(false);
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(single_col_schema("a")));

        let pre = SkippableFilterPushdown::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        assert!(Arc::ptr_eq(&plan, &pre));

        let post = SkippableFilterPushdown::new_post_optimization()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        assert!(Arc::ptr_eq(&plan, &post));
    }

    #[test]
    fn skippable_filter_pushdown_delegates_for_stacked_filters() {
        let config = single_partition_config(false);
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(single_col_schema("a")));
        let pred1 = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));
        let pred2 = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
        ));
        let inner: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(pred1, scan).unwrap());
        let outer: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(pred2, inner).unwrap());

        let optimized = SkippableFilterPushdown::new()
            .optimize(Arc::clone(&outer), &config)
            .unwrap();
        let reference = FilterPushdown::new().optimize(outer, &config).unwrap();
        assert_eq!(plan_str(&optimized), plan_str(&reference));
    }
}
