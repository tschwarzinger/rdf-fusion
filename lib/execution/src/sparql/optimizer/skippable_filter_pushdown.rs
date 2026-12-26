use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, exec_datafusion_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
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
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    replace_children_if_necessary,
};
use rdf_fusion_common::DFResult;
use rdf_fusion_physical::quad_pattern::MaterializedQuadPatternExec;
use std::fmt::Formatter;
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
/// [`remove_blocking_dynamic_filters`]). Both phases ensure that filters are not pushed to the wrong
/// columns (see [`rename_conflicting_columns`] and [`FilterPushdownBarrier`]).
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

/// Renames the columns of the side of a semi join that is not part of its output if the names conflict
/// with the join keys.
///
/// [`FilterPushdown`] pushes filters on join keys to both sides of a semi join, as the keys are equal.
/// However, it finds the column on the other side by the name of the key and not by the join condition.
/// For example, a filter on `a` is pushed to the wrong column for the condition `lhs.a = rhs.b AND
/// lhs.b = rhs.a`. The property path `^:p` creates such a condition.
fn rename_conflicting_columns(
    plan: Arc<dyn ExecutionPlan>,
) -> DFResult<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(Transformed::no(plan));
    };
    let is_left = match join.join_type() {
        JoinType::LeftSemi => true,
        JoinType::RightSemi => false,
        _ => return Ok(Transformed::no(plan)),
    };
    let other = if is_left { join.right() } else { join.left() };
    let other_schema = other.schema();

    let has_conflict = join.on().iter().any(|(left, right)| {
        let (key, other_key) = if is_left {
            (left, right)
        } else {
            (right, left)
        };
        key.downcast_ref::<Column>().is_some_and(|key| {
            other_schema.index_of(key.name()).is_ok_and(|index| {
                other_key
                    .downcast_ref::<Column>()
                    .is_none_or(|other_key| other_key.index() != index)
            })
        })
    });
    if !has_conflict {
        return Ok(Transformed::no(plan));
    }

    let new_name = |index: usize| format!("__semi_join_{index}");
    let columns = other_schema.fields().iter().enumerate().map(|(i, field)| {
        let column = Arc::new(Column::new(field.name(), i)) as Arc<dyn PhysicalExpr>;
        (column, new_name(i))
    });
    let renamed: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        columns.collect::<Vec<_>>(),
        Arc::clone(other),
    )?);
    let rename_key = |key: &Arc<dyn PhysicalExpr>| {
        Arc::clone(key)
            .transform(|expr| {
                Ok(match expr.downcast_ref::<Column>() {
                    Some(column) => {
                        let index = column.index();
                        let column = Column::new(&new_name(index), index);
                        Transformed::yes(Arc::new(column) as Arc<dyn PhysicalExpr>)
                    }
                    None => Transformed::no(expr),
                })
            })
            .map(|key| key.data)
    };

    let mut on = Vec::with_capacity(join.on().len());
    for (left, right) in join.on() {
        on.push(if is_left {
            (Arc::clone(left), rename_key(right)?)
        } else {
            (rename_key(left)?, Arc::clone(right))
        });
    }
    let children = if is_left {
        vec![Arc::clone(join.left()), renamed]
    } else {
        vec![renamed, Arc::clone(join.right())]
    };
    let join = join
        .builder()
        .with_new_children(children)?
        .with_on(on)
        .recompute_properties()
        .build_exec()?;
    Ok(Transformed::yes(join))
}

/// Prevents that filters are pushed into the wrapped plan. It only exists while [`FilterPushdown`] runs.
///
/// Aggregates and unions pass filters to their inputs by the names of the columns. The result is wrong
/// if the input has another column with this name. For example, a filter on the group `f(a) AS a` is
/// evaluated on the input column `a`.
#[derive(Debug)]
struct FilterPushdownBarrier {
    plan: Arc<dyn ExecutionPlan>,
}

/// Wraps a plan with a [`FilterPushdownBarrier`] if it would push filters to the wrong columns.
fn add_barrier(
    plan: Arc<dyn ExecutionPlan>,
) -> DFResult<Transformed<Arc<dyn ExecutionPlan>>> {
    let has_conflict = if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        let input = aggregate.input().schema();
        aggregate.group_expr().expr().iter().any(|(expr, name)| {
            input.index_of(name).is_ok_and(|index| {
                expr.downcast_ref::<Column>()
                    .is_none_or(|column| column.index() != index)
            })
        })
    } else if let Some(union) = plan.downcast_ref::<UnionExec>() {
        let schema = union.schema();
        union.inputs().iter().any(|input| {
            let input = input.schema();
            let mut names = schema.fields().iter().map(|field| field.name()).enumerate();
            names.any(|(i, name)| input.index_of(name).is_ok_and(|index| index != i))
        })
    } else {
        false
    };
    Ok(if has_conflict {
        Transformed::yes(Arc::new(FilterPushdownBarrier { plan }))
    } else {
        Transformed::no(plan)
    })
}

fn remove_barrier(
    plan: Arc<dyn ExecutionPlan>,
) -> DFResult<Transformed<Arc<dyn ExecutionPlan>>> {
    Ok(match plan.downcast_ref::<FilterPushdownBarrier>() {
        Some(barrier) => Transformed::yes(Arc::clone(&barrier.plan)),
        None => Transformed::no(plan),
    })
}

impl DisplayAs for FilterPushdownBarrier {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for FilterPushdownBarrier {
    fn name(&self) -> &str {
        "FilterPushdownBarrier"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.plan.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.plan]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let [plan] = children.try_into().map_err(|_| {
            exec_datafusion_err!("FilterPushdownBarrier must have one child")
        })?;
        Ok(Arc::new(Self { plan }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        self.plan.execute(partition, context)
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
    for (idx, child) in old_children.into_iter().enumerate() {
        let is_probe_side = is_partitioned_join && idx == 1;
        let new_child = remove_blocking_dynamic_filters(
            Arc::clone(child),
            is_probe_side || (may_skip_partitions && !reads_all_partitions),
        )?;
        children.push(new_child);
    }

    let is_blocking = may_skip_partitions
        && plan.output_partitioning().partition_count() > 1
        && join.is_some_and(|join| {
            *join.partition_mode() == PartitionMode::CollectLeft
                && !join.dynamic_expressions_produced().is_empty()
        });
    let plan = replace_children_if_necessary(plan, children)?;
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
        let plan = plan
            .transform_up(rename_conflicting_columns)?
            .transform_data(|plan| plan.transform_up(add_barrier))?;
        let has_barriers = plan.transformed;
        let mut plan = self.inner.optimize_with_context(plan.data, context)?;
        if has_barriers {
            plan = plan.transform_up(remove_barrier)?.data;
        }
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
    use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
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
