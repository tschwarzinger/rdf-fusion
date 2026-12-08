use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_optimizer::limit_pushdown::LimitPushdown;
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// Wraps [`LimitPushdown`] and skips it when the plan contains neither [`GlobalLimitExec`] nor
/// [`LocalLimitExec`].
#[derive(Debug, Default)]
pub struct SkippableLimitPushdown(LimitPushdown);

impl SkippableLimitPushdown {
    /// Creates a new [`SkippableLimitPushdown`] rule.
    pub fn new() -> Self {
        Self(LimitPushdown::new())
    }
}

impl PhysicalOptimizerRule for SkippableLimitPushdown {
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
        let mut has_limit = false;
        plan.apply(|node| {
            if node.is::<GlobalLimitExec>() || node.is::<LocalLimitExec>() {
                has_limit = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if !has_limit {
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
    fn skips_when_no_limit_present() {
        let config = single_partition_config(false);
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(single_col_schema("a")));

        let optimized = SkippableLimitPushdown::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        assert!(Arc::ptr_eq(&plan, &optimized));
    }
}
