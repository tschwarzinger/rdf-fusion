use super::has_node;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_optimizer::aggregate_statistics::AggregateStatistics;
use datafusion::physical_optimizer::limit_pushdown::LimitPushdown;
use datafusion::physical_optimizer::limited_distinct_aggregation::LimitedDistinctAggregation;
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::pushdown_sort::PushdownSort;
use datafusion::physical_optimizer::update_aggr_exprs::OptimizeAggregateOrder;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateInputMode};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use rdf_fusion_common::DFResult;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

/// Wraps a [`PhysicalOptimizerRule`] and skips it when a cheap plan predicate indicates the rule
/// cannot apply.
pub struct SkippableRule<R> {
    inner: R,
    should_run: fn(&Arc<dyn ExecutionPlan>) -> DFResult<bool>,
}

impl<R: Debug> Debug for SkippableRule<R> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SkippableRule").field(&self.inner).finish()
    }
}

impl<R: PhysicalOptimizerRule> SkippableRule<R> {
    /// Creates a new [`SkippableRule`] that runs `inner` only when `should_run` returns `true`.
    pub fn new(
        inner: R,
        should_run: fn(&Arc<dyn ExecutionPlan>) -> DFResult<bool>,
    ) -> Self {
        Self { inner, should_run }
    }

    /// Creates a [`SkippableRule`] that runs `inner` only when the plan contains an operator of
    /// type `T`.
    pub fn when_has_node<T: ExecutionPlan + 'static>(inner: R) -> Self {
        Self::new(inner, has_node::<T>)
    }
}

impl SkippableRule<AggregateStatistics> {
    /// Wraps [`AggregateStatistics`] and skips it when the plan contains no [`AggregateExec`].
    pub fn aggregate_statistics() -> Self {
        Self::when_has_node::<AggregateExec>(AggregateStatistics::new())
    }
}

impl SkippableRule<LimitedDistinctAggregation> {
    /// Wraps [`LimitedDistinctAggregation`] and skips it when the plan contains no
    /// [`AggregateExec`].
    pub fn limited_distinct_aggregation() -> Self {
        Self::when_has_node::<AggregateExec>(LimitedDistinctAggregation::new())
    }
}

impl SkippableRule<LimitPushdown> {
    /// Wraps [`LimitPushdown`] and skips it when the plan contains neither [`GlobalLimitExec`] nor
    /// [`LocalLimitExec`].
    pub fn limit_pushdown() -> Self {
        Self::new(LimitPushdown::new(), |plan| {
            let mut has_limit = false;
            plan.apply(|node| {
                if node.is::<GlobalLimitExec>() || node.is::<LocalLimitExec>() {
                    has_limit = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(has_limit)
        })
    }
}

impl SkippableRule<OptimizeAggregateOrder> {
    /// Wraps [`OptimizeAggregateOrder`] and skips it when no [`AggregateExec`] can benefit from
    /// input ordering.
    ///
    /// DataFusion's [`OptimizeAggregateOrder`] unconditionally returns `Transformed::yes` for every
    /// non-partial [`AggregateExec`] (rebuilding the aggregate and all its ancestors) even when its
    /// input is unordered and has no constants.
    pub fn optimize_aggregate_order() -> Self {
        Self::new(OptimizeAggregateOrder::new(), |plan| {
            let mut needs_run = false;
            plan.apply(|node| {
                let Some(aggr) = node.downcast_ref::<AggregateExec>() else {
                    return Ok(TreeNodeRecursion::Continue);
                };
                if aggr.mode().input_mode() == AggregateInputMode::Partial {
                    return Ok(TreeNodeRecursion::Continue);
                }
                let has_beneficial_ordered = aggr.aggr_expr().iter().any(|expr| {
                    expr.order_sensitivity().is_beneficial()
                        && !expr.order_bys().is_empty()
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
            Ok(needs_run)
        })
    }
}

impl SkippableRule<PushdownSort> {
    /// Wraps [`PushdownSort`] and skips it when the plan contains no [`SortExec`].
    pub fn pushdown_sort() -> Self {
        Self::when_has_node::<SortExec>(PushdownSort::new())
    }
}

impl<R: PhysicalOptimizerRule> PhysicalOptimizerRule for SkippableRule<R> {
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
        if !(self.should_run)(&plan)? {
            return Ok(plan);
        }
        self.inner.optimize_with_context(plan, context)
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
        single_col_schema, single_partition_config,
    };
    use datafusion::physical_plan::empty::EmptyExec;

    #[test]
    fn skips_when_predicate_does_not_match() {
        let config = single_partition_config(false);
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(single_col_schema("a")));

        let rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> = vec![
            Arc::new(SkippableRule::aggregate_statistics()),
            Arc::new(SkippableRule::limited_distinct_aggregation()),
            Arc::new(SkippableRule::limit_pushdown()),
            Arc::new(SkippableRule::optimize_aggregate_order()),
            Arc::new(SkippableRule::pushdown_sort()),
        ];

        for rule in rules {
            let optimized = rule.optimize(Arc::clone(&plan), &config).unwrap();
            assert!(
                Arc::ptr_eq(&plan, &optimized),
                "expected {} to skip empty plan",
                rule.name()
            );
        }
    }
}
