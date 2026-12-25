use datafusion::common::JoinType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::optimize_projections::OptimizeProjections;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use rdf_fusion_common::DFResult;

/// Runs DataFusion's [`OptimizeProjections`] and updates the schemas of all joins.
///
/// If [`OptimizeProjections`] removes unused aggregates without changing the input of the
/// aggregation, it does not report the change. Then, the schema of a join above this aggregation
/// still contains the removed columns, and the next execution of the rule panics.
#[derive(Debug, Default)]
pub struct SchemaPreservingOptimizeProjections(OptimizeProjections);

impl SchemaPreservingOptimizeProjections {
    /// Creates a new [`SchemaPreservingOptimizeProjections`].
    pub fn new() -> Self {
        Self::default()
    }
}

impl OptimizerRule for SchemaPreservingOptimizeProjections {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        self.0.rewrite(plan, config)?.transform_data(|plan| {
            if !plan.exists(|plan| Ok(has_outdated_schema(plan)))? {
                return Ok(Transformed::no(plan));
            }
            plan.transform_up_with_subqueries(|plan| {
                if has_outdated_schema(&plan) {
                    plan.recompute_schema().map(Transformed::yes)
                } else {
                    Ok(Transformed::no(plan))
                }
            })
        })
    }
}

/// Returns whether `plan` is a join whose schema does not match the schemas of its inputs.
fn has_outdated_schema(plan: &LogicalPlan) -> bool {
    let LogicalPlan::Join(join) = plan else {
        return false;
    };
    let left = join.left.schema().fields().len();
    let right = join.right.schema().fields().len();
    let expected = match join.join_type {
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
            left + right
        }
        JoinType::LeftSemi | JoinType::LeftAnti => left,
        JoinType::RightSemi | JoinType::RightAnti => right,
        JoinType::LeftMark => left + 1,
        JoinType::RightMark => right + 1,
    };
    join.schema.fields().len() != expected
}
