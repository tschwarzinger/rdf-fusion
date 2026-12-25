mod fast_join_selection;
mod remove_output_requirements;
mod remove_sorts_without_columns;
mod schema_preserving_optimize_projections;
mod single_pass_projection_pushdown;
mod skippable_aggregate_statistics;
mod skippable_ensure_requirements;
mod skippable_filter_pushdown;
mod skippable_limit_pushdown;
mod skippable_limited_distinct_aggregation;
mod skippable_optimize_aggregate_order;
mod skippable_pushdown_sort;

pub use fast_join_selection::FastJoinSelection;
pub use remove_output_requirements::RemoveOutputRequirements;
pub use remove_sorts_without_columns::RemoveSortsWithoutColumns;
pub use schema_preserving_optimize_projections::SchemaPreservingOptimizeProjections;
pub use single_pass_projection_pushdown::SinglePassProjectionPushdown;
pub use skippable_aggregate_statistics::SkippableAggregateStatistics;
pub use skippable_ensure_requirements::SkippableEnsureRequirements;
pub use skippable_filter_pushdown::SkippableFilterPushdown;
pub use skippable_limit_pushdown::SkippableLimitPushdown;
pub use skippable_limited_distinct_aggregation::SkippableLimitedDistinctAggregation;
pub use skippable_optimize_aggregate_order::SkippableOptimizeAggregateOrder;
pub use skippable_pushdown_sort::SkippablePushdownSort;

use crate::sparql::OptimizationLevel;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::optimizer::decorrelate_predicate_subquery::DecorrelatePredicateSubquery;
use datafusion::optimizer::eliminate_cross_join::EliminateCrossJoin;
use datafusion::optimizer::eliminate_filter::EliminateFilter;
use datafusion::optimizer::eliminate_group_by_constant::EliminateGroupByConstant;
use datafusion::optimizer::eliminate_join::EliminateJoin;
use datafusion::optimizer::eliminate_limit::EliminateLimit;
use datafusion::optimizer::extract_equijoin_predicate::ExtractEquijoinPredicate;
use datafusion::optimizer::optimize_unions::OptimizeUnions;
use datafusion::optimizer::propagate_empty_relation::PropagateEmptyRelation;
use datafusion::optimizer::push_down_filter::PushDownFilter;
use datafusion::optimizer::push_down_limit::PushDownLimit;
use datafusion::optimizer::replace_distinct_aggregate::ReplaceDistinctWithAggregate;
use datafusion::optimizer::scalar_subquery_to_join::ScalarSubqueryToJoin;
use datafusion::optimizer::simplify_expressions::SimplifyExpressions;
use datafusion::optimizer::{Optimizer, OptimizerRule};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::combine_partial_final_agg::CombinePartialFinalAggregate;
use datafusion::physical_optimizer::ensure_coop::EnsureCooperative;
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::physical_optimizer::output_requirements::OutputRequirements;
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::ExecutionPlan;
use rdf_fusion_common::DFResult;
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_logical::bgp::BgpPushdownRule;
use rdf_fusion_logical::expr::SimplifySparqlExpressionsRule;
use rdf_fusion_logical::lowering::RdfFusionLoweringRule;
use std::sync::Arc;

type OptimizerRuleRef = Arc<dyn OptimizerRule + Send + Sync>;
type PhysicalOptimizerRuleRef = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

/// Creates a list of optimizer rules based on the given `optimization_level`.
///
/// All levels start with the rules that lower the SPARQL-specific logical plan nodes into
/// DataFusion nodes. The levels differ in the DataFusion optimizer rules that run afterward:
///
/// - [`OptimizationLevel::None`] only runs the rules that are necessary for executing a query.
/// - [`OptimizationLevel::Default`] runs the subset of DataFusion's rules that changes plans
///   created for SPARQL queries.
/// - [`OptimizationLevel::Full`] runs all of DataFusion's rules ([`Optimizer::new`]), except for
///   one rule that is replaced to avoid a bug.
pub fn create_optimizer_rules(
    context: RdfFusionContextView,
    optimization_level: OptimizationLevel,
) -> Vec<OptimizerRuleRef> {
    let simplify_sparql_expressions = || -> OptimizerRuleRef {
        Arc::new(SimplifySparqlExpressionsRule::new(
            context.encodings().clone(),
            Arc::clone(context.functions()),
        ))
    };

    let mut rules: Vec<OptimizerRuleRef> = vec![
        Arc::new(RdfFusionLoweringRule::new(context.clone())),
        Arc::new(BgpPushdownRule),
    ];

    match optimization_level {
        OptimizationLevel::None => {
            rules.extend(create_essential_datafusion_optimizers());
        }
        OptimizationLevel::Default => {
            rules.push(simplify_sparql_expressions());
            rules.extend(create_default_datafusion_optimizers());
            rules.push(simplify_sparql_expressions());
        }
        OptimizationLevel::Full => {
            rules.push(simplify_sparql_expressions());
            rules.extend(Optimizer::new().rules.into_iter().map(|rule| {
                // The replacement avoids a bug of DataFusion's rule.
                let replacement = SchemaPreservingOptimizeProjections::new();
                if rule.name() == replacement.name() {
                    Arc::new(replacement)
                } else {
                    rule
                }
            }));
            rules.push(simplify_sparql_expressions());
        }
    }

    rules
}

/// The DataFusion optimizer rules that are necessary for executing the plans created for SPARQL
/// queries.
fn create_essential_datafusion_optimizers() -> Vec<OptimizerRuleRef> {
    vec![
        Arc::new(SimplifyExpressions::new()),
        Arc::new(ReplaceDistinctWithAggregate::new()),
        Arc::new(DecorrelatePredicateSubquery::new()),
        Arc::new(ScalarSubqueryToJoin::new()),
        Arc::new(EliminateLimit::new()),
    ]
}

/// The DataFusion optimizer rules that are used by [`OptimizationLevel::Default`].
///
/// The list is DataFusion's default list ([`Optimizer::new`]) in the same order, without the
/// rules that never change the plans created for SPARQL queries or that do not pay off for them.
/// Each rule has a fixed cost, as it traverses the entire plan in each optimizer pass.
fn create_default_datafusion_optimizers() -> Vec<OptimizerRuleRef> {
    vec![
        Arc::new(OptimizeUnions::new()),
        Arc::new(SimplifyExpressions::new()),
        Arc::new(ReplaceDistinctWithAggregate::new()),
        Arc::new(EliminateJoin::new()),
        Arc::new(DecorrelatePredicateSubquery::new()),
        Arc::new(ScalarSubqueryToJoin::new()),
        Arc::new(ExtractEquijoinPredicate::new()),
        Arc::new(EliminateFilter::new()),
        Arc::new(EliminateCrossJoin::new()),
        Arc::new(EliminateLimit::new()),
        Arc::new(PropagateEmptyRelation::new()),
        // Filters can't be pushed down past Limits, we should do PushDownFilter after PushDownLimit
        Arc::new(PushDownLimit::new()),
        Arc::new(PushDownFilter::new()),
        Arc::new(EliminateGroupByConstant::new()),
        Arc::new(SchemaPreservingOptimizeProjections::new()),
    ]
}

/// Creates a list of physical optimizer rules based on the given `optimization_level`.
///
/// All lists are subsets of DataFusion's default list ([`PhysicalOptimizer::new`]) in the same
/// order. In addition, all lists start with [`RemoveSortsWithoutColumns`].
///
/// - [`OptimizationLevel::None`] only runs the rules that are necessary for executing a query and
///   the sanity check.
/// - [`OptimizationLevel::Default`] runs the subset of DataFusion's rules that can apply to the
///   plans created for SPARQL queries.
/// - [`OptimizationLevel::Full`] runs all of DataFusion's rules ([`PhysicalOptimizer::new`]), except
///   for four rules that are replaced to avoid bugs.
pub fn create_pyhsical_optimizer_rules(
    optimization_level: OptimizationLevel,
) -> Vec<PhysicalOptimizerRuleRef> {
    match optimization_level {
        OptimizationLevel::None => create_essential_physical_optimizers(),
        OptimizationLevel::Default => create_default_physical_optimizers(),
        OptimizationLevel::Full => {
            let mut rules = PhysicalOptimizer::new().rules;
            rules.insert(0, Arc::new(RemoveSortsWithoutColumns::new()));
            // These replacements avoid bugs of DataFusion's rules.
            let replacements: [PhysicalOptimizerRuleRef; 3] = [
                Arc::new(SkippableFilterPushdown::new_post_optimization()),
                Arc::new(SkippableAggregateStatistics::new()),
                Arc::new(SkippableEnsureRequirements::new()),
            ];
            for replacement in replacements {
                let name = replacement.name().to_owned();
                if let Some(rule) = rules.iter_mut().find(|rule| rule.name() == name) {
                    *rule = replacement;
                }
            }
            // The first rule with this name adds the requirements and the last one removes them.
            let name = OutputRequirements::new_remove_mode().name().to_owned();
            if let Some(rule) = rules.iter_mut().rfind(|rule| rule.name() == name) {
                *rule = Arc::new(RemoveOutputRequirements::new());
            }
            rules
        }
    }
}

/// The physical optimizer rules that are necessary for executing a query.
///
/// - [`OutputRequirements`] and [`RemoveOutputRequirements`] preserve the ordering and distribution
///   of the query's result (e.g., for `ORDER BY`).
/// - [`FastJoinSelection`] resolves the partition mode of hash joins. Hash joins in the `Auto`
///   mode cannot be executed.
/// - [`SkippableEnsureRequirements`] inserts the repartitioning and sorting that operators require
///   (e.g., hash partitioning for a partitioned aggregation).
/// - [`EnsureCooperative`] makes long-running operators yield to the runtime, such that queries can
///   be cancelled.
/// - [`SanityCheckPlan`] does not change the plan but rejects plans that violate the ordering or
///   distribution requirements of their operators (see [`create_default_physical_optimizers`]).
fn create_essential_physical_optimizers() -> Vec<PhysicalOptimizerRuleRef> {
    vec![
        Arc::new(RemoveSortsWithoutColumns::new()),
        Arc::new(OutputRequirements::new_add_mode()),
        Arc::new(FastJoinSelection::new()),
        Arc::new(SkippableEnsureRequirements::new()),
        Arc::new(RemoveOutputRequirements::new()),
        Arc::new(EnsureCooperative::new()),
        Arc::new(SanityCheckPlan::new()),
    ]
}

/// The physical optimizer rules that are used by [`OptimizationLevel::Default`].
///
/// The list is DataFusion's default list ([`PhysicalOptimizer::new`]) in the same order, without
/// the rules that cannot apply to the plans created for SPARQL queries. Running a rule has a fixed
/// cost, which is significant for small queries:
///
/// - SPARQL queries do not produce window functions (`WindowTopN`, `LimitPushPastWindows`).
/// - `HashJoinBuffering` is a no-op unless `hash_join_buffering_capacity` is configured.
/// - `TopKAggregation` (`LimitAggregation`) and `TopKRepartition` require a sort on a plain
///   column. SPARQL's `ORDER BY` always sorts by an expression that computes a sortable encoding
///   of the terms.
///
/// [`SanityCheckPlan`] is kept, although it only validates the plan. It turns bugs in the planning
/// (e.g., in custom operators that misreport their requirements) into errors instead of silently
/// wrong results. For example, a partitioned aggregation without the required hash partitioning
/// returns duplicate groups. The check is cheap (tens of microseconds for BSBM queries).
///
/// Rules that did not change the plans of the evaluated queries (BSBM, W3C test suite) but
/// can apply to SPARQL queries are kept. For example, [`SkippableLimitPushdown`] and
/// [`SkippablePushdownSort`] apply to the Parquet quad scans, which support limits and sort orders.
///
/// [`SinglePassProjectionPushdown`] runs once after [`SkippableLimitPushdown`] rather than before
/// and after it (as in [`PhysicalOptimizer::new`]), since the intermediate rules between
/// DataFusion's two projection pushdown passes are omitted here and `LimitPushdown` passes through
/// projections.
fn create_default_physical_optimizers() -> Vec<PhysicalOptimizerRuleRef> {
    vec![
        Arc::new(RemoveSortsWithoutColumns::new()),
        Arc::new(OutputRequirements::new_add_mode()),
        Arc::new(SkippableAggregateStatistics::new()),
        Arc::new(FastJoinSelection::new()),
        Arc::new(SkippableLimitedDistinctAggregation::new()),
        Arc::new(SkippableFilterPushdown::new()),
        Arc::new(SkippableEnsureRequirements::new()),
        Arc::new(CombinePartialFinalAggregate::new()),
        Arc::new(SkippableOptimizeAggregateOrder::new()),
        Arc::new(RemoveOutputRequirements::new()),
        Arc::new(SkippableLimitPushdown::new()),
        Arc::new(SinglePassProjectionPushdown::new()),
        Arc::new(SkippablePushdownSort::new()),
        Arc::new(EnsureCooperative::new()),
        Arc::new(SkippableFilterPushdown::new_post_optimization()),
        Arc::new(SanityCheckPlan::new()),
    ]
}

/// Returns whether the physical plan contains any operator of type `T`.
pub(super) fn has_node<T: ExecutionPlan + 'static>(
    plan: &Arc<dyn ExecutionPlan>,
) -> DFResult<bool> {
    let mut found = false;
    plan.apply(|node| {
        if node.is::<T>() {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

#[cfg(test)]
mod test_utils {
    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::config::ConfigOptions;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::{ExecutionPlan, displayable};
    use std::sync::Arc;

    pub(super) fn single_col_schema(name: &str) -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new(name, DataType::Int32, false)]))
    }

    pub(super) fn two_col_schema(a: &str, b: &str) -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new(a, DataType::Int32, false),
            Field::new(b, DataType::Int32, false),
        ]))
    }

    pub(super) fn mem_exec(name: &str, values: Vec<i32>) -> Arc<dyn ExecutionPlan> {
        let schema = single_col_schema(name);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(values))],
        )
        .unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).unwrap()
    }

    pub(super) fn single_partition_config(join_reordering: bool) -> ConfigOptions {
        let mut config = ConfigOptions::new();
        config.execution.target_partitions = 1;
        config.optimizer.join_reordering = join_reordering;
        config
    }

    pub(super) fn plan_str(plan: &Arc<dyn ExecutionPlan>) -> String {
        displayable(plan.as_ref()).indent(true).to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_ordered_subsequence(needle: &[&str], haystack: &[&str]) -> bool {
        let mut haystack_iter = haystack.iter();
        needle
            .iter()
            .all(|item| haystack_iter.any(|candidate| candidate == item))
    }

    #[test]
    fn logical_optimizer_levels_are_ordered_subsets() {
        let none = create_essential_datafusion_optimizers();
        let default = create_default_datafusion_optimizers();
        let full = Optimizer::new().rules;

        let none_names = none.iter().map(|rule| rule.name()).collect::<Vec<_>>();
        let default_names = default.iter().map(|rule| rule.name()).collect::<Vec<_>>();
        let full_names = full.iter().map(|rule| rule.name()).collect::<Vec<_>>();

        assert!(is_ordered_subsequence(&none_names, &default_names));
        assert!(is_ordered_subsequence(&default_names, &full_names));
        assert!(none.len() < default.len() && default.len() < full.len());
    }

    #[test]
    fn physical_optimizer_levels_are_ordered_subsets() {
        let none = create_pyhsical_optimizer_rules(OptimizationLevel::None);
        let default = create_pyhsical_optimizer_rules(OptimizationLevel::Default);
        let full = create_pyhsical_optimizer_rules(OptimizationLevel::Full);

        let none_names = none.iter().map(|rule| rule.name()).collect::<Vec<_>>();
        let default_names = default.iter().map(|rule| rule.name()).collect::<Vec<_>>();
        let full_names = full.iter().map(|rule| rule.name()).collect::<Vec<_>>();

        assert!(is_ordered_subsequence(&none_names, &default_names));
        assert!(is_ordered_subsequence(&default_names, &full_names));
        assert!(none.len() < default.len() && default.len() < full.len());
    }
}
