use super::has_node;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNode;
use datafusion::physical_optimizer::aggregate_statistics::AggregateStatistics;
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// Wraps [`AggregateStatistics`] and skips it when the plan contains no [`AggregateExec`].
///
/// The rule is also skipped for distinct aggregates. According to the statistics of DataFusion, a
/// constant always has one distinct value, even if there are no rows. Hence, the rule replaces
/// `COUNT(DISTINCT 1)` by 1 for an empty input.
#[derive(Debug, Default)]
pub struct SkippableAggregateStatistics(AggregateStatistics);

impl SkippableAggregateStatistics {
    /// Creates a new [`SkippableAggregateStatistics`] rule.
    pub fn new() -> Self {
        Self(AggregateStatistics::new())
    }
}

impl PhysicalOptimizerRule for SkippableAggregateStatistics {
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
        if !has_node::<AggregateExec>(&plan)? || has_distinct_aggregate(&plan)? {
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

fn has_distinct_aggregate(plan: &Arc<dyn ExecutionPlan>) -> DFResult<bool> {
    plan.exists(|plan| {
        Ok(plan
            .downcast_ref::<AggregateExec>()
            .is_some_and(|aggregate| {
                aggregate.aggr_expr().iter().any(|expr| expr.is_distinct())
            }))
    })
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

        let optimized = SkippableAggregateStatistics::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        assert!(Arc::ptr_eq(&plan, &optimized));
    }
}
