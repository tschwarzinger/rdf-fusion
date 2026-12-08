use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::update_aggr_exprs::OptimizeAggregateOrder;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateInputMode};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// Wraps DataFusion's [`OptimizeAggregateOrder`] rule and skips it when no [`AggregateExec`] can
/// benefit from input ordering.
///
/// DataFusion's [`OptimizeAggregateOrder`] unconditionally returns `Transformed::yes` for every
/// non-partial [`AggregateExec`] (rebuilding the aggregate and all its ancestors) even when its
/// input is unordered and has no constants.
#[derive(Debug, Default)]
pub struct SkippableOptimizeAggregateOrder(OptimizeAggregateOrder);

impl SkippableOptimizeAggregateOrder {
    /// Creates a new [`SkippableOptimizeAggregateOrder`] rule.
    pub fn new() -> Self {
        Self(OptimizeAggregateOrder::new())
    }

    fn can_skip(plan: &Arc<dyn ExecutionPlan>) -> DFResult<bool> {
        let mut needs_run = false;
        plan.apply(|node| {
            let Some(aggr) = node.downcast_ref::<AggregateExec>() else {
                return Ok(TreeNodeRecursion::Continue);
            };
            if aggr.mode().input_mode() == AggregateInputMode::Partial {
                return Ok(TreeNodeRecursion::Continue);
            }
            let has_beneficial_ordered = aggr.aggr_expr().iter().any(|expr| {
                expr.order_sensitivity().is_beneficial() && !expr.order_bys().is_empty()
            });
            if !has_beneficial_ordered {
                return Ok(TreeNodeRecursion::Continue);
            }
            let input = aggr.input();
            if input.output_ordering().is_some()
                || !input.equivalence_properties().constants().is_empty()
            {
                needs_run = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(!needs_run)
    }
}

impl PhysicalOptimizerRule for SkippableOptimizeAggregateOrder {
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
        if Self::can_skip(&plan)? {
            return Ok(plan);
        }
        self.0.optimize_with_context(plan, context)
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
        single_col_schema, single_partition_config,
    };
    use datafusion::physical_plan::empty::EmptyExec;

    #[test]
    fn skips_when_no_aggregate_present() {
        let config = single_partition_config(false);
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(single_col_schema("a")));

        let optimized = SkippableOptimizeAggregateOrder::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        assert!(Arc::ptr_eq(&plan, &optimized));
    }
}
