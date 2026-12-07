use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::projection_pushdown::ProjectionPushdown;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// Wraps DataFusion's [`ProjectionPushdown`] so that a single pass after `LimitPushdown` produces
/// the same plan as running [`ProjectionPushdown`] both before and after `LimitPushdown`.
///
/// DataFusion's [`ProjectionPushdown`] uses `transform_down(remove_unnecessary_projections)`.
/// When `remove_unnecessary_projections` eliminates a no-op identity [`ProjectionExec`] directly
/// above another [`ProjectionExec`], `transform_down` skips revisiting the inner projection,
/// leaving it for a second pass. Stripping such stacked identity projections first ensures the
/// inner projection is pushed down in a single pass.
#[derive(Debug, Default)]
pub struct SinglePassProjectionPushdown(ProjectionPushdown);

impl SinglePassProjectionPushdown {
    /// Creates a new [`SinglePassProjectionPushdown`] rule.
    pub fn new() -> Self {
        Self(ProjectionPushdown::new())
    }
}

/// Returns whether `projection` is a no-op identity projection that DataFusion's
/// `remove_unnecessary_projections` removes directly.
fn is_projection_removable(projection: &ProjectionExec) -> bool {
    let exprs = projection.expr();
    exprs.len() == projection.input().schema().fields().len()
        && projection.schema() == projection.input().schema()
        && exprs.iter().enumerate().all(|(idx, proj_expr)| {
            proj_expr
                .expr
                .downcast_ref::<Column>()
                .is_some_and(|col| col.name() == proj_expr.alias && col.index() == idx)
        })
}

fn is_stacked_removable_projection(node: &Arc<dyn ExecutionPlan>) -> bool {
    node.downcast_ref::<ProjectionExec>().is_some_and(|proj| {
        proj.input().is::<ProjectionExec>() && is_projection_removable(proj)
    })
}

fn strip_stacked_removable_projections(
    plan: Arc<dyn ExecutionPlan>,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let mut found = false;
    plan.apply(|node| {
        if is_stacked_removable_projection(node) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if !found {
        return Ok(plan);
    }

    plan.transform_down(|mut node| {
        let mut stripped = false;
        while let Some(proj) = node.downcast_ref::<ProjectionExec>()
            && proj.input().is::<ProjectionExec>()
            && is_projection_removable(proj)
        {
            node = Arc::clone(proj.input());
            stripped = true;
        }
        Ok(Transformed::new_transformed(node, stripped))
    })
    .data()
}

impl PhysicalOptimizerRule for SinglePassProjectionPushdown {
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
        let plan = strip_stacked_removable_projections(plan)?;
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
        mem_exec, plan_str, single_partition_config, two_col_schema,
    };
    use datafusion::common::{JoinType, NullEquality, ScalarValue};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
    use datafusion::physical_optimizer::limit_pushdown::LimitPushdown;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::projection::ProjectionExpr;

    #[test]
    fn strips_stacked_identity_projection_and_pushes_inner_into_filter() {
        let config = single_partition_config(false);
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(two_col_schema("a", "b")));
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, scan).unwrap());
        let inner_proj: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![ProjectionExpr::new(Arc::new(Column::new("b", 1)), "x")],
                filter,
            )
            .unwrap(),
        );
        let identity_proj: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![ProjectionExpr::new(Arc::new(Column::new("x", 0)), "x")],
                inner_proj,
            )
            .unwrap(),
        );

        let optimized = SinglePassProjectionPushdown::new()
            .optimize(Arc::clone(&identity_proj), &config)
            .unwrap();
        let after_first = ProjectionPushdown::new()
            .optimize(identity_proj, &config)
            .unwrap();
        let reference = ProjectionPushdown::new()
            .optimize(after_first, &config)
            .unwrap();

        assert_eq!(plan_str(&optimized), plan_str(&reference));
    }

    #[test]
    fn limit_then_single_pass_projection_embeds_projection_into_hash_join() {
        let config = single_partition_config(false);
        let left = mem_exec("a", vec![1, 2]);
        let right = mem_exec("a", vec![2, 3]);
        let join: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                vec![(Arc::new(Column::new("a", 0)), Arc::new(Column::new("a", 0)))],
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        );
        let limit: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(join, 0, Some(5)));
        let proj: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a")],
                limit,
            )
            .unwrap(),
        );

        let after_limit = LimitPushdown::new()
            .optimize(Arc::clone(&proj), &config)
            .unwrap();
        let optimized = SinglePassProjectionPushdown::new()
            .optimize(after_limit, &config)
            .unwrap();

        let ref_after_first = ProjectionPushdown::new().optimize(proj, &config).unwrap();
        let ref_after_limit = LimitPushdown::new()
            .optimize(ref_after_first, &config)
            .unwrap();
        let reference = ProjectionPushdown::new()
            .optimize(ref_after_limit, &config)
            .unwrap();

        assert_eq!(plan_str(&optimized), plan_str(&reference));
        assert!(optimized.is::<HashJoinExec>());
    }
}
