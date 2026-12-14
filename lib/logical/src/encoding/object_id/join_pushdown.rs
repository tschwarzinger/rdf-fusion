use crate::bgp::BgpNode;
use crate::encoding::object_id::DecodeObjectIdsNode;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, JoinType};
use datafusion::logical_expr::utils::expr_to_columns;
use datafusion::logical_expr::{
    Expr, Extension, Filter, Join, LogicalPlan, Projection, UserDefinedLogicalNode,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use rdf_fusion_common::DFResult;
use std::collections::HashSet;
use std::sync::Arc;

/// Pushes [`DecodeObjectIdsNode`]s down below cross joins (joins without keys or filters) so that
/// object IDs are decoded before a Cartesian product multiplies the row count.
///
/// For queries without any cross join outside of [`BgpNode`]s, this rule is a no-op so that
/// decoding stays late elsewhere (after filters and selective joins have reduced rows).
///
/// When a [`DecodeObjectIdsNode`] reaches a [`BgpNode`], it is absorbed directly into the BGP.
#[derive(Debug)]
pub struct DecodeJoinPushdownRule;

impl OptimizerRule for DecodeJoinPushdownRule {
    fn name(&self) -> &str {
        "DecodeJoinPushdownRule"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        if !contains_cross_join(&plan)? {
            return Ok(Transformed::no(plan));
        }

        plan.transform_down(|node| {
            if is_bgp_node(&node) {
                return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
            }
            let is_decode = matches!(
                &node,
                LogicalPlan::Extension(Extension { node: ext_node })
                    if ext_node.as_any().is::<DecodeObjectIdsNode>()
            );
            if !is_decode {
                return Ok(Transformed::no(node));
            }

            push_decode_down(node)
        })
    }
}

fn push_decode_down(plan: LogicalPlan) -> DFResult<Transformed<LogicalPlan>> {
    let decode_node = {
        let LogicalPlan::Extension(Extension { node }) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let Some(decode_node) = node.as_any().downcast_ref::<DecodeObjectIdsNode>()
        else {
            return Ok(Transformed::no(plan));
        };
        decode_node.clone()
    };

    let inputs = decode_node.inputs();
    let input = *inputs
        .first()
        .expect("DecodeObjectIdsNode should have one child");

    if is_bgp_node(input) {
        return match crate::bgp::pushdown_decode(&plan)? {
            Some(new_bgp) => Ok(Transformed::new(new_bgp, true, TreeNodeRecursion::Jump)),
            None => Ok(Transformed::no(plan)),
        };
    }

    match input {
        LogicalPlan::Join(join) => push_through_join(plan, &decode_node, join),
        LogicalPlan::Filter(filter) => push_through_filter(plan, &decode_node, filter),
        LogicalPlan::Projection(projection) => {
            push_through_projection(plan, &decode_node, projection)
        }
        _ => Ok(Transformed::no(plan)),
    }
}

fn push_through_join(
    plan: LogicalPlan,
    decode_node: &DecodeObjectIdsNode,
    join: &Join,
) -> DFResult<Transformed<LogicalPlan>> {
    let is_cross = is_cross_join(join);
    let left_has_cross = is_cross || contains_cross_join(&join.left)?;
    let right_has_cross = is_cross || contains_cross_join(&join.right)?;

    if !left_has_cross && !right_has_cross {
        return Ok(Transformed::no(plan));
    }

    let mut join_used_cols = HashSet::new();
    for (left_expr, right_expr) in &join.on {
        expr_to_columns(left_expr, &mut join_used_cols)?;
        expr_to_columns(right_expr, &mut join_used_cols)?;
    }
    if let Some(filter) = &join.filter {
        expr_to_columns(filter, &mut join_used_cols)?;
    }

    let mut left_cols = Vec::new();
    let mut right_cols = Vec::new();
    let mut remaining_cols = Vec::new();

    for col in decode_node.columns_to_decode() {
        if column_matches_any(col, &join_used_cols) {
            remaining_cols.push(col.clone());
            continue;
        }

        // Determine unambiguous column ownership based on join type and input schemas.
        // Semi/anti/mark joins only output columns from one side; for inner/outer joins,
        // a column matching both sides (e.g., an unqualified shared name in a filter-only
        // join) is ambiguous and must stay above the join.
        let (left_col, right_col) = match join.join_type {
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                (resolve_column(join.left.schema(), col), None)
            }
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                (None, resolve_column(join.right.schema(), col))
            }
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => (
                resolve_column(join.left.schema(), col),
                resolve_column(join.right.schema(), col),
            ),
        };

        match (left_col, right_col) {
            (Some(lc), None) if left_has_cross => left_cols.push(lc),
            (None, Some(rc)) if right_has_cross => right_cols.push(rc),
            _ => remaining_cols.push(col.clone()),
        }
    }

    if left_cols.is_empty() && right_cols.is_empty() {
        return Ok(Transformed::no(plan));
    }

    let new_left = wrap_with_decode(join.left.as_ref().clone(), left_cols)?;
    let new_right = wrap_with_decode(join.right.as_ref().clone(), right_cols)?;
    let new_join = LogicalPlan::Join(Join::try_new(
        Arc::new(new_left),
        Arc::new(new_right),
        join.on.clone(),
        join.filter.clone(),
        join.join_type,
        join.join_constraint,
        join.null_equality,
        join.null_aware,
    )?);
    let result = wrap_with_decode(new_join, remaining_cols)?;
    Ok(Transformed::yes(result))
}

fn push_through_filter(
    plan: LogicalPlan,
    decode_node: &DecodeObjectIdsNode,
    filter: &Filter,
) -> DFResult<Transformed<LogicalPlan>> {
    if !contains_cross_join(&filter.input)? {
        return Ok(Transformed::no(plan));
    }

    let mut pred_cols = HashSet::new();
    expr_to_columns(&filter.predicate, &mut pred_cols)?;

    let mut pushable = Vec::new();
    let mut remaining = Vec::new();

    for col in decode_node.columns_to_decode() {
        if column_matches_any(col, &pred_cols) {
            remaining.push(col.clone());
        } else if let Some(resolved) = resolve_column(filter.input.schema(), col) {
            pushable.push(resolved);
        } else {
            remaining.push(col.clone());
        }
    }

    if pushable.is_empty() {
        return Ok(Transformed::no(plan));
    }

    let new_input = wrap_with_decode(filter.input.as_ref().clone(), pushable)?;
    let new_filter = LogicalPlan::Filter(Filter::try_new(
        filter.predicate.clone(),
        Arc::new(new_input),
    )?);
    let result = wrap_with_decode(new_filter, remaining)?;
    Ok(Transformed::yes(result))
}

fn push_through_projection(
    plan: LogicalPlan,
    decode_node: &DecodeObjectIdsNode,
    projection: &Projection,
) -> DFResult<Transformed<LogicalPlan>> {
    if !contains_cross_join(&projection.input)? {
        return Ok(Transformed::no(plan));
    }

    // Collect referenced columns per projection expression.
    let expr_cols: Vec<HashSet<Column>> = projection
        .expr
        .iter()
        .map(|expr| {
            let mut cols = HashSet::new();
            expr_to_columns(expr, &mut cols)?;
            Ok(cols)
        })
        .collect::<DFResult<Vec<_>>>()?;

    let mut input_cols = Vec::with_capacity(decode_node.columns_to_decode().len());
    for decode_col in decode_node.columns_to_decode() {
        // Find the unique plain Column pass-through expression producing `decode_col`.
        let mut matched_idx = None;
        let mut matched_input_col = None;

        for (i, expr) in projection.expr.iter().enumerate() {
            let (out_qualifier, out_field) = projection.schema.qualified_field(i);
            let out_col = Column::new(out_qualifier.cloned(), out_field.name());
            let matches_output = out_col.name == decode_col.name
                && (decode_col.relation.is_none()
                    || decode_col.relation == out_col.relation);

            if matches_output {
                let Expr::Column(src_col) = expr else {
                    return Ok(Transformed::no(plan));
                };
                if matched_idx.is_some() {
                    return Ok(Transformed::no(plan));
                }
                let Some(resolved) = resolve_column(projection.input.schema(), src_col)
                else {
                    return Ok(Transformed::no(plan));
                };
                matched_idx = Some(i);
                matched_input_col = Some(resolved);
            }
        }

        let (Some(pass_through_idx), Some(input_col)) = (matched_idx, matched_input_col)
        else {
            return Ok(Transformed::no(plan));
        };

        // Ensure no other expression in the projection references this column.
        for (i, cols) in expr_cols.iter().enumerate() {
            if i != pass_through_idx && column_matches_any(&input_col, cols) {
                return Ok(Transformed::no(plan));
            }
        }

        input_cols.push(input_col);
    }

    if input_cols.is_empty() {
        return Ok(Transformed::no(plan));
    }

    let new_input = wrap_with_decode(projection.input.as_ref().clone(), input_cols)?;
    let new_projection = LogicalPlan::Projection(Projection::try_new(
        projection.expr.clone(),
        Arc::new(new_input),
    )?);
    Ok(Transformed::yes(new_projection))
}

fn wrap_with_decode(plan: LogicalPlan, cols: Vec<Column>) -> DFResult<LogicalPlan> {
    if cols.is_empty() {
        return Ok(plan);
    }

    if let LogicalPlan::Extension(Extension { node }) = &plan
        && let Some(existing) = node.as_any().downcast_ref::<DecodeObjectIdsNode>()
    {
        let mut merged = existing.columns_to_decode().to_vec();
        for col in cols {
            if !merged.contains(&col) {
                merged.push(col);
            }
        }
        let existing_inputs = existing.inputs();
        let inner = (*existing_inputs
            .first()
            .expect("DecodeObjectIdsNode should have one child"))
        .clone();
        return Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(DecodeObjectIdsNode::try_new(inner, merged)?),
        }));
    }

    Ok(LogicalPlan::Extension(Extension {
        node: Arc::new(DecodeObjectIdsNode::try_new(plan, cols)?),
    }))
}

fn resolve_column(schema: &DFSchema, col: &Column) -> Option<Column> {
    let idx = schema.index_of_column(col).ok()?;
    let (qualifier, field) = schema.qualified_field(idx);
    Some(Column::new(qualifier.cloned(), field.name()))
}

fn column_matches_any(col: &Column, set: &HashSet<Column>) -> bool {
    set.iter().any(|used| {
        used.name == col.name
            && (col.relation.is_none()
                || used.relation.is_none()
                || col.relation == used.relation)
    })
}

fn is_bgp_node(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Extension(Extension { node }) if node.as_any().is::<BgpNode>()
    )
}

fn is_cross_join(join: &Join) -> bool {
    join.on.is_empty() && join.filter.is_none()
}

fn contains_cross_join(plan: &LogicalPlan) -> DFResult<bool> {
    let mut found = false;
    plan.apply(|node| {
        if is_bgp_node(node) {
            return Ok(TreeNodeRecursion::Jump);
        }
        if let LogicalPlan::Join(join) = node
            && is_cross_join(join)
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::{JoinConstraint, NullEquality};
    use datafusion::logical_expr::{EmptyRelation, col, lit};
    use datafusion::optimizer::OptimizerContext;
    use insta::assert_snapshot;

    #[test]
    fn pushes_decode_below_cross_join() {
        let plan = decode(
            cross_join(relation(&["feature"]), relation(&["product", "price"])),
            &["price"],
        );

        assert_snapshot!(rewrite(plan), @"
        Cross Join:
          EmptyRelation: rows=0
          DecodeObjectIds: columns=[price]
            EmptyRelation: rows=0
        ");
    }

    #[test]
    fn pushes_decode_through_anti_join_and_cross_join_into_bgp() {
        let cross = cross_join(relation(&["feature"]), bgp(&["product", "price"]));
        let anti = left_anti_join(
            cross,
            relation(&["product", "feature"]),
            &["product", "feature"],
        );
        let plan = decode(anti, &["price"]);

        assert_snapshot!(rewrite(plan), @"
        LeftAnti Join: product = product, feature = feature
          Cross Join:
            EmptyRelation: rows=0
            BasicGraphPattern: projection=[product, price], columns_to_decode=[price], 
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        ");
    }

    #[test]
    fn no_op_without_cross_join() {
        let join = equi_join(
            qualified_relation("l", &["product", "price"]),
            qualified_relation("r", &["product"]),
            ("l", "product"),
            ("r", "product"),
        );
        let plan = decode_cols(join, vec![Column::new(Some("l"), "price")]);

        assert_unchanged(plan);
    }

    #[test]
    fn does_not_push_through_filter_using_decoded_column() {
        let cross = cross_join(relation(&["feature"]), relation(&["price"]));
        let plan = decode(filter(cross, col("price").is_not_null()), &["price"]);

        assert_unchanged(plan);
    }

    #[test]
    fn pushes_through_filter_not_using_decoded_column() {
        let cross = cross_join(relation(&["feature"]), relation(&["price"]));
        let plan = decode(filter(cross, col("feature").is_not_null()), &["price"]);

        assert_snapshot!(rewrite(plan), @"
        Filter: feature IS NOT NULL
          Cross Join:
            EmptyRelation: rows=0
            DecodeObjectIds: columns=[price]
              EmptyRelation: rows=0
        ");
    }

    #[test]
    fn does_not_push_through_projection_using_decoded_column_in_expr() {
        let cross = cross_join(relation(&["feature"]), relation(&["price"]));
        let plan = decode(
            project(
                cross,
                vec![
                    col("price"),
                    (col("price") + lit(1_i64)).alias("price_plus_1"),
                ],
            ),
            &["price"],
        );

        assert_unchanged(plan);
    }

    #[test]
    fn pushes_through_pass_through_projection() {
        let cross = cross_join(relation(&["feature"]), relation(&["product", "price"]));
        let plan = decode(
            project(cross, vec![col("feature"), col("price")]),
            &["price"],
        );

        assert_snapshot!(rewrite(plan), @"
        Projection: feature, price
          Cross Join:
            EmptyRelation: rows=0
            DecodeObjectIds: columns=[price]
              EmptyRelation: rows=0
        ");
    }

    #[test]
    fn pushes_qualified_shared_column_through_filter_only_join() {
        let left_cross = cross_join(
            qualified_relation("l", &["feature"]),
            qualified_relation("l", &["shared", "other"]),
        );
        let right = qualified_relation("r", &["shared", "rhs_col"]);
        let filter_join = filter_only_join(
            left_cross,
            right,
            Expr::Column(Column::new(Some("l"), "other"))
                .eq(Expr::Column(Column::new(Some("r"), "rhs_col"))),
        );
        let plan = decode_cols(filter_join, vec![Column::new(Some("l"), "shared")]);

        assert_snapshot!(rewrite(plan), @"
        Inner Join:  Filter: l.other = r.rhs_col
          Cross Join:
            EmptyRelation: rows=0
            DecodeObjectIds: columns=[l.shared]
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        ");
    }

    #[test]
    fn pushes_shared_column_name_to_left_side_of_left_anti_join() {
        let left_cross =
            cross_join(relation(&["feature"]), relation(&["product", "shared"]));
        let anti =
            left_anti_join(left_cross, relation(&["product", "shared"]), &["product"]);
        let plan = decode(anti, &["shared"]);

        assert_snapshot!(rewrite(plan), @"
        LeftAnti Join: product = product
          Cross Join:
            EmptyRelation: rows=0
            DecodeObjectIds: columns=[shared]
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        ");
    }

    fn rewrite(plan: LogicalPlan) -> LogicalPlan {
        let result = DecodeJoinPushdownRule
            .rewrite(plan, &OptimizerContext::new())
            .unwrap();
        assert!(result.transformed, "expected plan to be transformed");
        result.data
    }

    fn assert_unchanged(plan: LogicalPlan) {
        let result = DecodeJoinPushdownRule
            .rewrite(plan, &OptimizerContext::new())
            .unwrap();
        assert!(
            !result.transformed,
            "expected plan to stay unchanged, got:\n{}",
            result.data.display_indent()
        );
    }

    fn relation(cols: &[&str]) -> LogicalPlan {
        oid_relation(cols.iter().map(|c| (*c, None)).collect())
    }

    fn qualified_relation(qualifier: &str, cols: &[&str]) -> LogicalPlan {
        oid_relation(cols.iter().map(|c| (*c, Some(qualifier))).collect())
    }

    fn oid_relation(cols: Vec<(&str, Option<&str>)>) -> LogicalPlan {
        let fields = cols
            .into_iter()
            .map(|(name, rel)| {
                (
                    rel.map(Into::into),
                    Arc::new(Field::new(name, DataType::Int64, false)),
                )
            })
            .collect();
        let schema = DFSchema::new_with_metadata(fields, Default::default()).unwrap();
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(schema),
        })
    }

    fn bgp(cols: &[&str]) -> LogicalPlan {
        let projection = cols.iter().map(|c| Column::new_unqualified(*c)).collect();
        let node =
            BgpNode::try_new(vec![relation(cols)], vec![], Some(projection), vec![])
                .unwrap();
        LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        })
    }

    fn decode(input: LogicalPlan, cols: &[&str]) -> LogicalPlan {
        decode_cols(
            input,
            cols.iter().map(|c| Column::new_unqualified(*c)).collect(),
        )
    }

    fn decode_cols(input: LogicalPlan, cols: Vec<Column>) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(DecodeObjectIdsNode::try_new(input, cols).unwrap()),
        })
    }

    fn cross_join(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Join(
            Join::try_new(
                Arc::new(left),
                Arc::new(right),
                vec![],
                None,
                JoinType::Inner,
                JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    fn equi_join(
        left: LogicalPlan,
        right: LogicalPlan,
        (l_rel, l_col): (&str, &str),
        (r_rel, r_col): (&str, &str),
    ) -> LogicalPlan {
        LogicalPlan::Join(
            Join::try_new(
                Arc::new(left),
                Arc::new(right),
                vec![(
                    Expr::Column(Column::new(Some(l_rel), l_col)),
                    Expr::Column(Column::new(Some(r_rel), r_col)),
                )],
                None,
                JoinType::Inner,
                JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    fn filter_only_join(
        left: LogicalPlan,
        right: LogicalPlan,
        predicate: Expr,
    ) -> LogicalPlan {
        LogicalPlan::Join(
            Join::try_new(
                Arc::new(left),
                Arc::new(right),
                vec![],
                Some(predicate),
                JoinType::Inner,
                JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    fn left_anti_join(
        left: LogicalPlan,
        right: LogicalPlan,
        keys: &[&str],
    ) -> LogicalPlan {
        let on = keys.iter().map(|k| (col(*k), col(*k))).collect();
        LogicalPlan::Join(
            Join::try_new(
                Arc::new(left),
                Arc::new(right),
                on,
                None,
                JoinType::LeftAnti,
                JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    fn filter(input: LogicalPlan, predicate: Expr) -> LogicalPlan {
        LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(input)).unwrap())
    }

    fn project(input: LogicalPlan, exprs: Vec<Expr>) -> LogicalPlan {
        LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(input)).unwrap())
    }
}
