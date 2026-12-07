use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_optimizer::join_selection::JoinSelection;
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// Wraps DataFusion's [`JoinSelection`] rule to avoid unnecessary rebuilds when join reordering is
/// disabled.
///
/// Even when `join_reordering` is `false`, DataFusion's [`JoinSelection`] rebuilds every
/// [`PartitionMode::CollectLeft`] [`HashJoinExec`] (and its ancestors via `transform_up`), which is
/// a semantic no-op.
///
/// When `!config.optimizer.join_reordering` and every [`HashJoinExec`] has bounded inputs:
/// - If no [`HashJoinExec`] uses [`PartitionMode::Auto`], the plan is returned unchanged.
/// - If `target_partitions == 1` and every [`PartitionMode::Auto`] join has single-partition
///   inputs, those joins are converted directly to [`PartitionMode::CollectLeft`] without
///   rebuilding already-resolved joins or computing statistics.
/// - Otherwise, the call is delegated to [`JoinSelection`].
#[derive(Debug, Default)]
pub struct FastJoinSelection(JoinSelection);

impl FastJoinSelection {
    /// Creates a new [`FastJoinSelection`] rule.
    pub fn new() -> Self {
        Self(JoinSelection::new())
    }

    fn classify(
        plan: &Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DFResult<JoinAction> {
        if config.optimizer.join_reordering {
            return Ok(JoinAction::Delegate);
        }

        let mut action = JoinAction::Skip;
        plan.apply(|node| {
            let Some(hash_join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(TreeNodeRecursion::Continue);
            };
            if hash_join.left().boundedness().is_unbounded()
                || hash_join.right().boundedness().is_unbounded()
            {
                action = JoinAction::Delegate;
                return Ok(TreeNodeRecursion::Stop);
            }
            if *hash_join.partition_mode() == PartitionMode::Auto {
                let single_partition = config.execution.target_partitions == 1
                    && hash_join.left().output_partitioning().partition_count() <= 1
                    && hash_join.right().output_partitioning().partition_count() <= 1;
                if single_partition {
                    action = JoinAction::ResolveAutoCollectLeft;
                } else {
                    action = JoinAction::Delegate;
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(action)
    }
}

enum JoinAction {
    Skip,
    ResolveAutoCollectLeft,
    Delegate,
}

/// Converts [`PartitionMode::Auto`] [`HashJoinExec`] nodes to [`PartitionMode::CollectLeft`] in a
/// single bottom-up pass, avoiding double rebuilds of stacked joins and leaving already-resolved
/// joins untouched.
fn resolve_auto_hash_joins(
    plan: Arc<dyn ExecutionPlan>,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    let mut changed = false;
    let mut new_children = Vec::with_capacity(children.len());
    for child in &children {
        let new_child = resolve_auto_hash_joins(Arc::clone(child))?;
        changed |= !Arc::ptr_eq(child, &new_child);
        new_children.push(new_child);
    }

    if let Some(hash_join) = plan.downcast_ref::<HashJoinExec>()
        && *hash_join.partition_mode() == PartitionMode::Auto
    {
        let mut builder = hash_join
            .builder()
            .with_partition_mode(PartitionMode::CollectLeft);
        if changed {
            builder = builder.with_new_children(new_children)?;
        }
        return builder.build_exec();
    }

    if changed {
        replace_children_if_necessary(plan, new_children)
    } else {
        Ok(plan)
    }
}

impl PhysicalOptimizerRule for FastJoinSelection {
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
        match Self::classify(&plan, context.config_options())? {
            JoinAction::Skip => Ok(plan),
            JoinAction::ResolveAutoCollectLeft => resolve_auto_hash_joins(plan),
            JoinAction::Delegate => self.0.optimize_with_context(plan, context),
        }
    }

    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sparql::optimizer::test_utils::{
        mem_exec, plan_str, single_partition_config,
    };
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::physical_expr::expressions::Column;

    fn hash_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
        projection: Option<Vec<usize>>,
        mode: PartitionMode,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                vec![(Arc::new(Column::new("a", 0)), Arc::new(Column::new("a", 0)))],
                None,
                &join_type,
                projection,
                mode,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    #[test]
    fn fast_join_selection_skips_collect_left_when_reordering_disabled() {
        let join = hash_join(
            mem_exec("a", vec![1, 2, 3, 4]),
            mem_exec("a", vec![1]),
            JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
        );

        let config = single_partition_config(false);
        let optimized = FastJoinSelection::new()
            .optimize(Arc::clone(&join), &config)
            .unwrap();

        assert!(Arc::ptr_eq(&join, &optimized));
    }

    #[test]
    fn fast_join_selection_resolves_auto_without_rebuilding_child_collect_left() {
        let inner = hash_join(
            mem_exec("a", vec![1, 2]),
            mem_exec("a", vec![2, 3]),
            JoinType::Inner,
            Some(vec![0]),
            PartitionMode::CollectLeft,
        );
        let outer = hash_join(
            Arc::clone(&inner),
            mem_exec("a", vec![2]),
            JoinType::Left,
            None,
            PartitionMode::Auto,
        );

        let config = single_partition_config(false);
        let optimized = FastJoinSelection::new()
            .optimize(Arc::clone(&outer), &config)
            .unwrap();
        let reference = JoinSelection::new()
            .optimize(Arc::clone(&outer), &config)
            .unwrap();

        assert_eq!(plan_str(&optimized), plan_str(&reference));
        let resolved_outer = optimized.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*resolved_outer.partition_mode(), PartitionMode::CollectLeft);
        // The already-resolved CollectLeft child must not be rebuilt.
        assert!(Arc::ptr_eq(resolved_outer.left(), &inner));
    }

    #[test]
    fn fast_join_selection_delegates_when_reordering_enabled() {
        let join = hash_join(
            mem_exec("a", vec![1, 2, 3, 4, 5, 6]),
            mem_exec("a", vec![1]),
            JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
        );

        let config = single_partition_config(true);
        let optimized = FastJoinSelection::new()
            .optimize(Arc::clone(&join), &config)
            .unwrap();
        let reference = JoinSelection::new().optimize(join, &config).unwrap();

        assert_eq!(plan_str(&optimized), plan_str(&reference));
    }
}
