use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// Removes all sorts whose input has no columns (e.g., `ORDER BY RAND()` if only the number of
/// solutions is used).
///
/// All rows of the input are equal. Hence, the order does not matter. In addition, [`SortExec`] does
/// not support inputs without columns.
#[derive(Debug, Default)]
pub struct RemoveSortsWithoutColumns;

impl RemoveSortsWithoutColumns {
    /// Creates a new [`RemoveSortsWithoutColumns`].
    pub fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for RemoveSortsWithoutColumns {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(sort) = node
                .downcast_ref::<SortExec>()
                .filter(|sort| sort.input().schema().fields().is_empty())
            else {
                return Ok(Transformed::no(node));
            };
            let input = Arc::clone(sort.input());
            Ok(Transformed::yes(match sort.fetch() {
                None => input,
                fetch => Arc::new(GlobalLimitExec::new(input, 0, fetch)),
            }))
        })
        .data()
    }

    fn name(&self) -> &str {
        "RemoveSortsWithoutColumns"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
