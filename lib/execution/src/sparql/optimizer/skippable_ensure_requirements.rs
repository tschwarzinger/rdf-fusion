use crate::sparql::optimizer::has_node;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// Wraps DataFusion's [`EnsureRequirements`] rule and skips it if a read-only traversal proves
/// that it cannot change the plan.
///
/// The rule inserts repartitioning and sorts where the distribution and ordering requirements of
/// an operator are not satisfied by its input, reorders partitioned join keys, and rewrites sorts
/// (e.g., removing redundant sorts, pushing sorts down, or converting to partial sorts). Hence,
/// when `target_partitions == 1`, it is skipped if:
///
/// - Every operator has a single output partition (so all distribution requirements are satisfied).
/// - No operator is a distribution, window, or partitioned-join operator that the rule may rewrite
///   or eliminate (`CoalescePartitionsExec`, `RepartitionExec`, `SortPreservingMergeExec`,
///   `SortMergeJoinExec`, `WindowAggExec`, `BoundedWindowAggExec`, or a partitioned `HashJoinExec`).
/// - The ordering requirements of every operator are satisfied by its inputs.
/// - Every [`SortExec`] is a necessary top-k sort whose input is unordered and cannot absorb the
///   sort via sort pushdown.
///
/// [`UnionExec`] does not know that two columns are equal in an input. If the rule sorts this input,
/// the order can be expressed with the column that is not equal in the other inputs. Then, the order
/// of the union is unknown, and the plan is invalid. In this case, the result of the union is sorted.
#[derive(Debug, Default)]
pub struct SkippableEnsureRequirements(EnsureRequirements);

impl SkippableEnsureRequirements {
    /// Creates a new [`SkippableEnsureRequirements`] rule.
    pub fn new() -> Self {
        Self(EnsureRequirements::new())
    }

    fn can_skip(plan: &Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> DFResult<bool> {
        if config.execution.target_partitions != 1 {
            return Ok(false);
        }

        let mut can_skip = true;
        plan.apply(|node| {
            can_skip = node.output_partitioning().partition_count() == 1
                && !is_rewritable_distribution_or_window_op(node)
                && requirements_are_satisfied(node)?
                && !is_rewritable_sort(node)?;
            Ok(if can_skip {
                TreeNodeRecursion::Continue
            } else {
                TreeNodeRecursion::Stop
            })
        })?;
        Ok(can_skip)
    }
}

/// Returns whether `node` is an operator that [`EnsureRequirements`] may rewrite, eliminate, or
/// reorder join keys on even in a single-partition plan.
fn is_rewritable_distribution_or_window_op(node: &Arc<dyn ExecutionPlan>) -> bool {
    node.is::<CoalescePartitionsExec>()
        || node.is::<RepartitionExec>()
        || node.is::<SortPreservingMergeExec>()
        || node.is::<SortMergeJoinExec>()
        || node.is::<WindowAggExec>()
        || node.is::<BoundedWindowAggExec>()
        || node
            .downcast_ref::<HashJoinExec>()
            .is_some_and(|join| *join.partition_mode() == PartitionMode::Partitioned)
}

/// Returns whether the ordering requirements of `node` are satisfied by its children.
fn requirements_are_satisfied(node: &Arc<dyn ExecutionPlan>) -> DFResult<bool> {
    for (child, requirement) in node.children().iter().zip(node.required_input_ordering())
    {
        let Some(requirement) = requirement else {
            continue;
        };
        if !child
            .equivalence_properties()
            .ordering_satisfy_requirement(requirement.into_single())?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Returns whether the ordering requirements of all operators in `plan` are satisfied.
fn all_requirements_are_satisfied(plan: &Arc<dyn ExecutionPlan>) -> DFResult<bool> {
    let is_violated = plan.exists(|node| Ok(!requirements_are_satisfied(node)?))?;
    Ok(!is_violated)
}

/// Returns whether `node` is a [`SortExec`] that [`EnsureRequirements`] may rewrite, remove, or
/// push down.
///
/// Only necessary top-k sorts (with `fetch.is_some()` and `preserve_partitioning == false`) whose
/// input is unordered, cannot accept sort pushdown, has no constant sort keys, and does not
/// already satisfy the sort ordering are kept as-is.
fn is_rewritable_sort(node: &Arc<dyn ExecutionPlan>) -> DFResult<bool> {
    let Some(sort) = node.downcast_ref::<SortExec>() else {
        return Ok(false);
    };
    if sort.fetch().is_none() || sort.preserve_partitioning() {
        return Ok(true);
    }
    let input = sort.input();
    if input.output_ordering().is_some() {
        return Ok(true);
    }
    // Check whether `pushdown_sorts` could push this top-k sort into its input.
    if input.supports_limit_pushdown()
        && matches!(input.cardinality_effect(), CardinalityEffect::Equal)
    {
        // `pushdown_sorts` only pushes through a `ProjectionExec` when every sort key is a plain
        // `Column` (see `remap_lex_requirement_through_projection`) and, when the projection has no
        // fetch, every projection expression is a plain `Column` (see `handle_projection_pushdown`).
        let blocked_by_projection =
            input
                .downcast_ref::<ProjectionExec>()
                .is_some_and(|projection| {
                    sort.expr()
                        .iter()
                        .any(|sort_expr| !sort_expr.expr.is::<Column>())
                        || (projection.fetch().is_none()
                            && projection
                                .expr()
                                .iter()
                                .any(|expr| !expr.expr.is::<Column>()))
                });
        if !blocked_by_projection {
            return Ok(true);
        }
    }
    let properties = input.equivalence_properties();
    let has_constant_key = sort
        .expr()
        .iter()
        .any(|sort_expr| properties.is_expr_constant(&sort_expr.expr).is_some());
    Ok(has_constant_key || properties.ordering_satisfy(sort.expr().clone())?)
}

impl PhysicalOptimizerRule for SkippableEnsureRequirements {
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
        if Self::can_skip(&plan, context.config_options())? {
            return Ok(plan);
        }

        let result = self.0.optimize_with_context(Arc::clone(&plan), context)?;
        if !has_node::<UnionExec>(&result)? || all_requirements_are_satisfied(&result)? {
            return Ok(result);
        }
        let mut config = context.config_options().clone();
        config.optimizer.repartition_sorts = false;
        self.0
            .optimize_with_context(plan, &ConfigOnlyContext::new(&config))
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
        plan_str, single_col_schema, single_partition_config, two_col_schema,
    };
    use datafusion::arrow::compute::SortOptions;
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_optimizer::output_requirements::OutputRequirements;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::projection::ProjectionExpr;

    #[test]
    fn skippable_ensure_requirements_skips_satisfied_single_partition_topk() {
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(single_col_schema("a")));
        let computed = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Plus,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));
        let proj: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![
                    ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
                    ProjectionExpr::new(computed, "k"),
                ],
                scan,
            )
            .unwrap(),
        );
        let sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                LexOrdering::new(vec![PhysicalSortExpr::new(
                    Arc::new(Column::new("k", 1)),
                    SortOptions::default(),
                )])
                .unwrap(),
                proj,
            )
            .with_fetch(Some(10)),
        );

        let config = single_partition_config(false);
        let plan = OutputRequirements::new_add_mode()
            .optimize(sort, &config)
            .unwrap();

        let optimized = SkippableEnsureRequirements::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        let reference = EnsureRequirements::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();

        assert!(Arc::ptr_eq(&plan, &optimized));
        assert_eq!(plan_str(&optimized), plan_str(&reference));
    }

    #[test]
    fn skippable_ensure_requirements_delegates_for_non_topk_sort_and_union() {
        let config = single_partition_config(false);

        // Non-top-k sort (fetch = None) under a pure-column projection must not be skipped.
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(two_col_schema("a", "b")));
        let proj: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![
                    ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
                    ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
                ],
                scan,
            )
            .unwrap(),
        );
        let sort: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(
            LexOrdering::new(vec![PhysicalSortExpr::new(
                Arc::new(Column::new("a", 1)),
                SortOptions::default(),
            )])
            .unwrap(),
            proj,
        ));
        let plan = OutputRequirements::new_add_mode()
            .optimize(sort, &config)
            .unwrap();
        assert!(!SkippableEnsureRequirements::can_skip(&plan, &config).unwrap());
        let optimized = SkippableEnsureRequirements::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        let reference = EnsureRequirements::new().optimize(plan, &config).unwrap();
        assert_eq!(plan_str(&optimized), plan_str(&reference));

        // Multi-partition union must not be skipped.
        let union = UnionExec::try_new(vec![
            Arc::new(EmptyExec::new(single_col_schema("a"))),
            Arc::new(EmptyExec::new(single_col_schema("a"))),
        ])
        .unwrap();
        assert!(!SkippableEnsureRequirements::can_skip(&union, &config).unwrap());
    }

    #[test]
    fn skippable_ensure_requirements_delegates_for_topk_over_pure_column_projection() {
        let config = single_partition_config(false);
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(two_col_schema("a", "b")));
        let proj: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![
                    ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
                    ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
                ],
                scan,
            )
            .unwrap(),
        );
        let sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                LexOrdering::new(vec![PhysicalSortExpr::new(
                    Arc::new(Column::new("a", 1)),
                    SortOptions::default(),
                )])
                .unwrap(),
                proj,
            )
            .with_fetch(Some(5)),
        );
        let plan = OutputRequirements::new_add_mode()
            .optimize(sort, &config)
            .unwrap();

        assert!(!SkippableEnsureRequirements::can_skip(&plan, &config).unwrap());
        let optimized = SkippableEnsureRequirements::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        let reference = EnsureRequirements::new().optimize(plan, &config).unwrap();
        assert_eq!(plan_str(&optimized), plan_str(&reference));
    }

    #[test]
    fn skippable_ensure_requirements_skips_computed_topk_over_pure_column_projection() {
        let config = single_partition_config(false);
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(two_col_schema("a", "b")));
        let proj: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![
                    ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
                    ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
                ],
                scan,
            )
            .unwrap(),
        );
        let sort_key = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 1)),
            Operator::Plus,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));
        let sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                LexOrdering::new(vec![PhysicalSortExpr::new(
                    sort_key,
                    SortOptions::default(),
                )])
                .unwrap(),
                proj,
            )
            .with_fetch(Some(10)),
        );
        let plan = OutputRequirements::new_add_mode()
            .optimize(sort, &config)
            .unwrap();

        let optimized = SkippableEnsureRequirements::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        let reference = EnsureRequirements::new()
            .optimize(Arc::clone(&plan), &config)
            .unwrap();

        assert!(Arc::ptr_eq(&plan, &optimized));
        assert_eq!(plan_str(&optimized), plan_str(&reference));
    }
}
