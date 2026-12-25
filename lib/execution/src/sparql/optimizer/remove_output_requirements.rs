use datafusion::common::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::output_requirements::{
    OutputRequirementExec, OutputRequirements,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// Removes the [`OutputRequirementExec`] that [`OutputRequirements`] has added and ensures that the
/// result of a query with an `ORDER BY` is sorted.
///
/// DataFusion only ensures that the input of the [`OutputRequirementExec`] is sorted. This operator
/// is added directly above the sort. However, RDF Fusion's plans contain additional operators above
/// it (e.g., for converting the result to the plain term encoding). DataFusion repartitions the
/// input of these operators to evaluate them in parallel, which loses the order as soon as the
/// partitions are combined. Hence, this rule removes these repartitionings.
#[derive(Debug)]
pub struct RemoveOutputRequirements(OutputRequirements);

impl RemoveOutputRequirements {
    /// Creates a new [`RemoveOutputRequirements`] rule.
    pub fn new() -> Self {
        Self(OutputRequirements::new_remove_mode())
    }
}

impl Default for RemoveOutputRequirements {
    fn default() -> Self {
        Self::new()
    }
}

impl PhysicalOptimizerRule for RemoveOutputRequirements {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let plan = match remove_repartitioning(&plan)? {
            Some(new_plan) => new_plan,
            None => plan,
        };
        self.0.optimize(plan, config)
    }

    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

/// Removes all [`RepartitionExec`]s between `plan` and the [`OutputRequirementExec`]. Returns
/// [`None`] if the result does not have to be sorted.
fn remove_repartitioning(
    plan: &Arc<dyn ExecutionPlan>,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    if plan.is::<OutputRequirementExec>() {
        let is_sorted = plan.required_input_ordering().iter().any(Option::is_some);
        return Ok(is_sorted.then(|| Arc::clone(plan)));
    }

    // `OutputRequirements` only searches for the sort in the first child.
    let mut children = plan.children().into_iter().cloned().collect::<Vec<_>>();
    let Some(first) = children.first_mut() else {
        return Ok(None);
    };
    let Some(new_child) = remove_repartitioning(first)? else {
        return Ok(None);
    };
    if plan.is::<RepartitionExec>() {
        return Ok(Some(new_child));
    }
    *first = new_child;
    replace_children_if_necessary(Arc::clone(plan), children).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sparql::optimizer::test_utils::{mem_exec, plan_str};
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{Distribution, LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
    use datafusion::physical_plan::sorts::sort::SortExec;

    /// Creates a projection above a repartitioned [`OutputRequirementExec`].
    fn plan(is_sorted: bool) -> Arc<dyn ExecutionPlan> {
        let column = || Arc::new(Column::new("a", 0));
        let ordering =
            LexOrdering::new([PhysicalSortExpr::new_default(column())]).unwrap();
        let sort = Arc::new(SortExec::new(ordering.clone(), mem_exec("a", vec![2, 1])));
        let requirement = Arc::new(OutputRequirementExec::new(
            sort,
            is_sorted.then(|| ordering.into()),
            Distribution::SinglePartition,
            None,
        ));
        let repartition =
            RepartitionExec::try_new(requirement, Partitioning::RoundRobinBatch(4))
                .unwrap();
        let expressions = [ProjectionExpr::new(column(), "b")];
        Arc::new(ProjectionExec::try_new(expressions, Arc::new(repartition)).unwrap())
    }

    #[test]
    fn removes_repartitioning_above_required_order() {
        let optimized = RemoveOutputRequirements::new()
            .optimize(plan(true), &ConfigOptions::new())
            .unwrap();
        insta::assert_snapshot!(plan_str(&optimized), @"
        ProjectionExec: expr=[a@0 as b]
          SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
            DataSourceExec: partitions=1, partition_sizes=[1]
        ");
    }

    #[test]
    fn keeps_repartitioning_without_required_order() {
        let optimized = RemoveOutputRequirements::new()
            .optimize(plan(false), &ConfigOptions::new())
            .unwrap();
        insta::assert_snapshot!(plan_str(&optimized), @"
        ProjectionExec: expr=[a@0 as b]
          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1, maintains_sort_order=true
            SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
              DataSourceExec: partitions=1, partition_sizes=[1]
        ");
    }
}
