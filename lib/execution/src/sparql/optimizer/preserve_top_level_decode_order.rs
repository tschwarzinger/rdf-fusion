use datafusion::common::config::ConfigOptions;
use datafusion::physical_expr::OrderingRequirements;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use rdf_fusion_common::DFResult;
use rdf_fusion_physical::object_id::exec::DecodeObjectIdsExec;
use std::sync::Arc;

/// Marks top-level [`DecodeObjectIdsExec`] operators that sit above the query's global sort so
/// that DataFusion's `OutputRequirements` and `EnsureRequirements` preserve that sort order.
///
/// By default, [`DecodeObjectIdsExec`] reports `maintains_input_order() == [false]` because
/// DataFusion's `handle_custom_pushdown` blindly pushes a parent [`SortExec`] through any custom
/// operator that reports `maintains_input_order() == [true]` without checking whether the operator
/// changes the sort key's type or value.
///
/// This rule runs before `OutputRequirements` and walks down from the plan root only until it
/// reaches the first [`SortExec`] or [`SortPreservingMergeExec`]. Any [`DecodeObjectIdsExec`]
/// encountered *above* that top-level sort has no parent [`SortExec`], so marking it with
/// `maintains_input_order = true` lets `OutputRequirements` and `EnsureRequirements` keep the
/// global sort without ever allowing sort pushdown across a decode boundary.
///
/// Operators with a hard `required_input_ordering()` (such as `SortedDistinctExec`) stop the walk,
/// matching `OutputRequirements`, so internal storage sorts are never treated as the query's
/// global output ordering.
#[derive(Debug, Default)]
pub struct PreserveTopLevelDecodeOrder;

impl PreserveTopLevelDecodeOrder {
    /// Creates a new [`PreserveTopLevelDecodeOrder`] rule.
    pub fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for PreserveTopLevelDecodeOrder {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let (plan, _) = mark_top_level_decode_order(plan)?;
        Ok(plan)
    }

    fn name(&self) -> &str {
        "PreserveTopLevelDecodeOrder"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Walks down the single-child chain from the plan root and marks any [`DecodeObjectIdsExec`]
/// above the query's global sort originator (`SortExec` / `SortPreservingMergeExec`) with
/// `maintains_input_order = true`.
///
/// Returns `(updated_plan, found_top_level_sort)`.
fn mark_top_level_decode_order(
    plan: Arc<dyn ExecutionPlan>,
) -> DFResult<(Arc<dyn ExecutionPlan>, bool)> {
    if plan.is::<SortExec>() || plan.is::<SortPreservingMergeExec>() {
        return Ok((plan, true));
    }

    let children = plan.children();
    if children.len() != 1 {
        return Ok((plan, false));
    }

    // Operators with a hard input ordering requirement consume the ordering of any sort below
    // them (e.g., `SortedDistinctExec`); that sort is not the query's global output ordering.
    let requires_hard_ordering = plan
        .required_input_ordering()
        .first()
        .and_then(Option::as_ref)
        .is_some_and(|req| !matches!(req, OrderingRequirements::Soft(_)));
    if requires_hard_ordering {
        return Ok((plan, false));
    }

    if let Some(decode) = plan.downcast_ref::<DecodeObjectIdsExec>() {
        let (new_child, has_top_sort) =
            mark_top_level_decode_order(Arc::clone(children[0]))?;
        if has_top_sort {
            let updated = Arc::new(decode.with_maintains_input_order(true))
                as Arc<dyn ExecutionPlan>;
            let updated = replace_children_if_necessary(updated, vec![new_child])?;
            return Ok((updated, true));
        }
        return Ok((plan, false));
    }

    if !plan
        .maintains_input_order()
        .first()
        .copied()
        .unwrap_or(false)
    {
        return Ok((plan, false));
    }

    let (new_child, has_top_sort) = mark_top_level_decode_order(Arc::clone(children[0]))?;
    if !has_top_sort || Arc::ptr_eq(&new_child, children[0]) {
        return Ok((plan, has_top_sort));
    }
    Ok((replace_children_if_necessary(plan, vec![new_child])?, true))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        Volatility,
    };
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{
        LexOrdering, LexRequirement, PhysicalSortExpr, PhysicalSortRequirement,
    };
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
    use rdf_fusion_physical::distinct::SortedDistinctExec;
    use rdf_fusion_physical::object_id::exec::ObjectIdDecodingExecProjection;

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct DummyDecodeUdf {
        signature: Signature,
    }

    impl DummyDecodeUdf {
        fn new_udf() -> Arc<ScalarUDF> {
            Arc::new(ScalarUDF::new_from_impl(Self {
                signature: Signature::exact(vec![DataType::Int32], Volatility::Immutable),
            }))
        }
    }

    impl ScalarUDFImpl for DummyDecodeUdf {
        fn name(&self) -> &str {
            "dummy_decode"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
            Ok(DataType::Utf8)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
            unreachable!("not executed in planner tests")
        }
    }

    fn empty_scan(columns: &[&str]) -> Arc<dyn ExecutionPlan> {
        let fields = columns
            .iter()
            .map(|name| Field::new(*name, DataType::Int32, false))
            .collect::<Vec<_>>();
        Arc::new(EmptyExec::new(Arc::new(Schema::new(fields))))
    }

    fn column_expr(plan: &Arc<dyn ExecutionPlan>, col_name: &str) -> Arc<Column> {
        let idx = plan.schema().index_of(col_name).unwrap();
        Arc::new(Column::new(col_name, idx))
    }

    fn decode(
        input: Arc<dyn ExecutionPlan>,
        col_to_decode: &str,
    ) -> Arc<dyn ExecutionPlan> {
        let projections = input
            .schema()
            .fields()
            .iter()
            .map(|f| {
                let name = f.name().clone();
                if name == col_to_decode {
                    ObjectIdDecodingExecProjection::Decode {
                        source_column: name.clone(),
                        target_column: name,
                    }
                } else {
                    ObjectIdDecodingExecProjection::Column {
                        source_column: name.clone(),
                        target_column: name,
                    }
                }
            })
            .collect();
        Arc::new(
            DecodeObjectIdsExec::try_new(input, projections, DummyDecodeUdf::new_udf())
                .unwrap(),
        )
    }

    fn sort(input: Arc<dyn ExecutionPlan>, col_name: &str) -> Arc<dyn ExecutionPlan> {
        let col = column_expr(&input, col_name);
        Arc::new(SortExec::new(
            LexOrdering::new(vec![PhysicalSortExpr::new(col, SortOptions::default())])
                .unwrap(),
            input,
        ))
    }

    fn limit(input: Arc<dyn ExecutionPlan>, fetch: usize) -> Arc<dyn ExecutionPlan> {
        Arc::new(GlobalLimitExec::new(input, 0, Some(fetch)))
    }

    fn project_all(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let exprs: Vec<_> = input
            .schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(idx, f)| {
                ProjectionExpr::new(Arc::new(Column::new(f.name(), idx)), f.name())
            })
            .collect();
        Arc::new(ProjectionExec::try_new(exprs, input).unwrap())
    }

    fn sorted_distinct(
        input: Arc<dyn ExecutionPlan>,
        col_name: &str,
    ) -> Arc<dyn ExecutionPlan> {
        let col = column_expr(&input, col_name);
        Arc::new(SortedDistinctExec::new(
            input,
            LexRequirement::new(vec![PhysicalSortRequirement::new(
                col,
                Some(SortOptions::default()),
            )])
            .unwrap(),
        ))
    }

    fn optimize(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        PreserveTopLevelDecodeOrder::new()
            .optimize(plan, &ConfigOptions::default())
            .unwrap()
    }

    #[test]
    fn marks_top_level_decode_above_sort() {
        let plan =
            project_all(decode(limit(sort(empty_scan(&["a", "b"]), "b"), 10), "a"));

        let optimized = optimize(plan);
        let decode_node = optimized.children()[0];
        assert_eq!(decode_node.maintains_input_order(), vec![true]);
        assert_eq!(decode_node.benefits_from_input_partitioning(), vec![false]);
    }

    #[test]
    fn does_not_mark_decode_below_sort() {
        let plan = sort(
            decode(sorted_distinct(sort(empty_scan(&["a"]), "a"), "a"), "a"),
            "a",
        );

        let optimized = optimize(plan);
        let decode_node = optimized.children()[0];
        assert_eq!(decode_node.maintains_input_order(), vec![false]);
    }

    #[test]
    fn does_not_mark_decode_above_sorted_distinct() {
        let plan = decode(sorted_distinct(sort(empty_scan(&["a"]), "a"), "a"), "a");

        let optimized = optimize(plan);
        assert_eq!(optimized.maintains_input_order(), vec![false]);
    }

    #[test]
    fn marks_only_outer_decode_when_nested_sorts_exist() {
        let inner = decode(limit(sort(empty_scan(&["a", "b"]), "b"), 5), "a");
        let plan = decode(sort(inner, "a"), "b");

        let optimized = optimize(plan);
        assert_eq!(optimized.maintains_input_order(), vec![true]);
        let inner_decode = optimized.children()[0].children()[0];
        assert_eq!(inner_decode.maintains_input_order(), vec![false]);
    }
}
