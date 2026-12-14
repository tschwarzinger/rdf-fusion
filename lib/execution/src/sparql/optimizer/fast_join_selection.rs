use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, Statistics};
use datafusion::physical_optimizer::join_selection::JoinSelection;
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, PartitionMode};
use datafusion::physical_plan::operator_statistics::StatisticsRegistry;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// Wraps DataFusion's [`JoinSelection`] rule to only swap the inputs of non-inner joins and to
/// avoid unnecessary rebuilds when join reordering is disabled.
///
/// If `config.optimizer.join_reordering` is enabled, the call is delegated to [`JoinSelection`],
/// which swaps the inputs of all joins based on their statistics.
///
/// Otherwise, only the inputs of non-inner joins (e.g., from `OPTIONAL`, `MINUS`, or
/// `FILTER (NOT) EXISTS`) are swapped such that the smaller input becomes the build side (see
/// [`FastJoinSelection::swap_non_inner_joins`]). Inner joins keep their order, as the BGP planner
/// has already ordered them and chosen their build sides.
///
/// Even when `join_reordering` is `false`, DataFusion's [`JoinSelection`] rebuilds every
/// [`PartitionMode::CollectLeft`] [`HashJoinExec`] (and its ancestors via `transform_up`), which is
/// a semantic no-op. Therefore, after swapping the non-inner joins, when every [`HashJoinExec`] has
/// bounded inputs:
/// - If no [`HashJoinExec`] uses [`PartitionMode::Auto`], the plan is returned unchanged.
/// - If `target_partitions == 1` and every [`PartitionMode::Auto`] join has single-partition
///   inputs, those joins are converted directly to [`PartitionMode::CollectLeft`] without
///   rebuilding already-resolved joins or computing statistics.
/// - Otherwise, the call is delegated to [`JoinSelection`].
#[derive(Debug, Default)]
pub struct FastJoinSelection(JoinSelection);

impl FastJoinSelection {
    /// Creates a new [`FastJoinSelection`] rule.
    pub fn new() -> Self {
        Self(JoinSelection::new())
    }

    /// Swaps the inputs of non-inner joins if their left (build) input is larger than their right
    /// (probe) input, using the same statistics and criteria as DataFusion's [`JoinSelection`].
    ///
    /// The partition mode of the joins is kept, such that it can be resolved afterward.
    pub fn swap_non_inner_joins(
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let config = context.config_options();
        let mut default_registry = None;
        let registry = if config.optimizer.use_statistics_registry {
            Some(context.statistics_registry().unwrap_or_else(|| {
                default_registry
                    .insert(StatisticsRegistry::default_with_builtin_providers())
            }))
        } else {
            None
        };

        plan.transform_up(|node| {
            if let Some(hash_join) = node.downcast_ref::<HashJoinExec>()
                && is_swappable_non_inner(hash_join.join_type())
                // Null-aware anti joins have specific side requirements.
                && !hash_join.null_aware
                && is_left_larger(hash_join.left(), hash_join.right(), registry)?
            {
                let mode = *hash_join.partition_mode();
                return Ok(Transformed::yes(hash_join.swap_inputs(mode)?));
            }
            if let Some(nl_join) = node.downcast_ref::<NestedLoopJoinExec>()
                && is_swappable_non_inner(nl_join.join_type())
                && is_left_larger(nl_join.left(), nl_join.right(), registry)?
            {
                return Ok(Transformed::yes(nl_join.swap_inputs()?));
            }
            Ok(Transformed::no(node))
        })
        .map(|transformed| transformed.data)
    }

    fn classify(
        plan: &Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DFResult<JoinAction> {
        let mut action = JoinAction::Skip;
        plan.apply(|node| {
            let Some(hash_join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(TreeNodeRecursion::Continue);
            };
            if hash_join.left().boundedness().is_unbounded()
                || hash_join.right().boundedness().is_unbounded()
            {
                action = JoinAction::Delegate;
                return Ok(TreeNodeRecursion::Stop);
            }
            if *hash_join.partition_mode() == PartitionMode::Auto {
                let single_partition = config.execution.target_partitions == 1
                    && hash_join.left().output_partitioning().partition_count() <= 1
                    && hash_join.right().output_partitioning().partition_count() <= 1;
                if single_partition {
                    action = JoinAction::ResolveAutoCollectLeft;
                } else {
                    action = JoinAction::Delegate;
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(action)
    }
}

fn is_swappable_non_inner(join_type: &JoinType) -> bool {
    *join_type != JoinType::Inner && join_type.supports_swap()
}

/// Returns whether the left input is larger than the right input. Compares the byte sizes and
/// falls back to the row counts, like DataFusion's [`JoinSelection`].
fn is_left_larger(
    left: &Arc<dyn ExecutionPlan>,
    right: &Arc<dyn ExecutionPlan>,
    registry: Option<&StatisticsRegistry>,
) -> DFResult<bool> {
    let left = statistics(left.as_ref(), registry)?;
    let right = statistics(right.as_ref(), registry)?;
    Ok(
        match (
            left.total_byte_size.get_value(),
            right.total_byte_size.get_value(),
        ) {
            (Some(l), Some(r)) => l > r,
            _ => match (left.num_rows.get_value(), right.num_rows.get_value()) {
                (Some(l), Some(r)) => l > r,
                _ => false,
            },
        },
    )
}

fn statistics(
    plan: &dyn ExecutionPlan,
    registry: Option<&StatisticsRegistry>,
) -> DFResult<Arc<Statistics>> {
    match registry {
        Some(registry) => Ok(Arc::clone(registry.compute(plan)?.base_arc())),
        None => StatisticsContext::new().compute(plan, &StatisticsArgs::new()),
    }
}

enum JoinAction {
    Skip,
    ResolveAutoCollectLeft,
    Delegate,
}

/// Converts [`PartitionMode::Auto`] [`HashJoinExec`] nodes to [`PartitionMode::CollectLeft`] in a
/// single bottom-up pass, avoiding double rebuilds of stacked joins and leaving already-resolved
/// joins untouched.
fn resolve_auto_hash_joins(
    plan: Arc<dyn ExecutionPlan>,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    let mut changed = false;
    let mut new_children = Vec::with_capacity(children.len());
    for child in &children {
        let new_child = resolve_auto_hash_joins(Arc::clone(child))?;
        changed |= !Arc::ptr_eq(child, &new_child);
        new_children.push(new_child);
    }

    if let Some(hash_join) = plan.downcast_ref::<HashJoinExec>()
        && *hash_join.partition_mode() == PartitionMode::Auto
    {
        let mut builder = hash_join
            .builder()
            .with_partition_mode(PartitionMode::CollectLeft);
        if changed {
            builder = builder.with_new_children(new_children)?;
        }
        return builder.build_exec();
    }

    if changed {
        replace_children_if_necessary(plan, new_children)
    } else {
        Ok(plan)
    }
}

impl PhysicalOptimizerRule for FastJoinSelection {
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
        if context.config_options().optimizer.join_reordering {
            return self.0.optimize_with_context(plan, context);
        }

        let plan = Self::swap_non_inner_joins(plan, context)?;
        match Self::classify(&plan, context.config_options())? {
            JoinAction::Skip => Ok(plan),
            JoinAction::ResolveAutoCollectLeft => resolve_auto_hash_joins(plan),
            JoinAction::Delegate => self.0.optimize_with_context(plan, context),
        }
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
        mem_exec, plan_str, single_partition_config,
    };
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::physical_expr::expressions::Column;

    fn hash_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
        projection: Option<Vec<usize>>,
        mode: PartitionMode,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                vec![(Arc::new(Column::new("a", 0)), Arc::new(Column::new("a", 0)))],
                None,
                &join_type,
                projection,
                mode,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    #[test]
    fn fast_join_selection_skips_collect_left_when_reordering_disabled() {
        let join = hash_join(
            mem_exec("a", vec![1, 2, 3, 4]),
            mem_exec("a", vec![1]),
            JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
        );

        let config = single_partition_config(false);
        let optimized = FastJoinSelection::new()
            .optimize(Arc::clone(&join), &config)
            .unwrap();

        assert!(Arc::ptr_eq(&join, &optimized));
    }

    #[test]
    fn fast_join_selection_resolves_auto_without_rebuilding_child_collect_left() {
        let inner = hash_join(
            mem_exec("a", vec![1, 2]),
            mem_exec("a", vec![2, 3]),
            JoinType::Inner,
            Some(vec![0]),
            PartitionMode::CollectLeft,
        );
        // The right input is larger, such that the left join is not swapped.
        let outer = hash_join(
            Arc::clone(&inner),
            mem_exec("a", (0..100).collect()),
            JoinType::Left,
            None,
            PartitionMode::Auto,
        );

        let config = single_partition_config(false);
        let optimized = FastJoinSelection::new()
            .optimize(Arc::clone(&outer), &config)
            .unwrap();
        let reference = JoinSelection::new()
            .optimize(Arc::clone(&outer), &config)
            .unwrap();

        assert_eq!(plan_str(&optimized), plan_str(&reference));
        let resolved_outer = optimized.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*resolved_outer.partition_mode(), PartitionMode::CollectLeft);
        // The already-resolved CollectLeft child must not be rebuilt.
        assert!(Arc::ptr_eq(resolved_outer.left(), &inner));
    }

    #[test]
    fn fast_join_selection_swaps_non_inner_join_with_larger_left() {
        let join = hash_join(
            mem_exec("a", vec![1, 2, 3, 4, 5, 6]),
            mem_exec("a", vec![1]),
            JoinType::LeftAnti,
            None,
            PartitionMode::Auto,
        );

        let config = single_partition_config(false);
        let optimized = FastJoinSelection::new().optimize(join, &config).unwrap();

        let swapped = optimized.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*swapped.join_type(), JoinType::RightAnti);
        assert_eq!(*swapped.partition_mode(), PartitionMode::CollectLeft);
    }

    #[test]
    fn fast_join_selection_keeps_inner_join_with_larger_left() {
        let join = hash_join(
            mem_exec("a", vec![1, 2, 3, 4, 5, 6]),
            mem_exec("a", vec![1]),
            JoinType::Inner,
            None,
            PartitionMode::Auto,
        );

        let config = single_partition_config(false);
        let optimized = FastJoinSelection::new()
            .optimize(Arc::clone(&join), &config)
            .unwrap();

        let resolved = optimized.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*resolved.join_type(), JoinType::Inner);
        assert!(Arc::ptr_eq(
            resolved.left(),
            join.downcast_ref::<HashJoinExec>().unwrap().left()
        ));
    }

    #[test]
    fn fast_join_selection_delegates_when_reordering_enabled() {
        let join = hash_join(
            mem_exec("a", vec![1, 2, 3, 4, 5, 6]),
            mem_exec("a", vec![1]),
            JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
        );

        let config = single_partition_config(true);
        let optimized = FastJoinSelection::new()
            .optimize(Arc::clone(&join), &config)
            .unwrap();
        let reference = JoinSelection::new().optimize(join, &config).unwrap();

        assert_eq!(plan_str(&optimized), plan_str(&reference));
    }

    #[test]
    fn fast_join_selection_keeps_smaller_side_as_build_side_through_decode_exec() {
        let join = hash_join(
            decode_passthrough_exec(mem_exec("a", (0..100).collect()), "a"),
            mem_exec("a", vec![1, 2]),
            JoinType::LeftAnti,
            None,
            PartitionMode::Auto,
        );

        let config = single_partition_config(false);
        let optimized = FastJoinSelection::new().optimize(join, &config).unwrap();

        let swapped = optimized.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*swapped.join_type(), JoinType::RightAnti);
        assert_eq!(*swapped.partition_mode(), PartitionMode::CollectLeft);
    }

    fn decode_passthrough_exec(
        input: Arc<dyn ExecutionPlan>,
        column: &str,
    ) -> Arc<dyn ExecutionPlan> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::logical_expr::{
            ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
            Volatility,
        };
        use rdf_fusion_encoding::TermEncoding;
        use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
        use rdf_fusion_physical::object_id::exec::{
            DecodeObjectIdsExec, ObjectIdDecodingExecProjection,
        };

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct DummyDecodeUdf {
            signature: Signature,
        }

        impl ScalarUDFImpl for DummyDecodeUdf {
            fn name(&self) -> &str {
                "dummy_decode"
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
                Ok(PLAIN_TERM_ENCODING.data_type().clone())
            }

            fn invoke_with_args(
                &self,
                _args: ScalarFunctionArgs,
            ) -> DFResult<ColumnarValue> {
                unreachable!("not invoked in optimizer test")
            }
        }

        let udf = Arc::new(ScalarUDF::from(DummyDecodeUdf {
            signature: Signature::any(1, Volatility::Immutable),
        }));
        Arc::new(
            DecodeObjectIdsExec::try_new(
                input,
                vec![ObjectIdDecodingExecProjection::Column {
                    source_column: column.to_owned(),
                    target_column: column.to_owned(),
                }],
                udf,
            )
            .unwrap(),
        )
    }
}
