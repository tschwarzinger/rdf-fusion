use super::has_node;
use datafusion::common::config::ConfigOptions;
use datafusion::physical_optimizer::limited_distinct_aggregation::LimitedDistinctAggregation;
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// Wraps [`LimitedDistinctAggregation`] and skips it when the plan contains no [`AggregateExec`].
#[derive(Debug, Default)]
pub struct SkippableLimitedDistinctAggregation(LimitedDistinctAggregation);

impl SkippableLimitedDistinctAggregation {
    /// Creates a new [`SkippableLimitedDistinctAggregation`] rule.
    pub fn new() -> Self {
        Self(LimitedDistinctAggregation::new())
    }
}

impl PhysicalOptimizerRule for SkippableLimitedDistinctAggregation {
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
        if !has_node::<AggregateExec>(&plan)? {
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

        let optimized = SkippableLimitedDistinctAggregation::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        assert!(Arc::ptr_eq(&plan, &optimized));
    }
}
