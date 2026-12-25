use crate::bgp::BgpNode;
use crate::encoding::object_id::DecodeObjectIdsNode;
use crate::quad_pattern::QuadPatternNode;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, Result as DFResult};
use datafusion::logical_expr::utils::{expr_to_columns, split_conjunction};
use datafusion::logical_expr::{
    BinaryExpr, Expr, Extension, LogicalPlan, UserDefinedLogicalNode,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// A rule that pushes filters, projections, and decodings into a [BgpNode] in a single pass.
///
/// Whereas the previous implementation used one rule per candidate, this rule recognizes filter,
/// projection, and decode nodes and pushes them into the underlying [BgpNode] within a single
/// bottom-up pass. Because the children are transformed first, chains of candidates such as
///
/// ```text
/// Filter:
///   Decode:
///     Projection:
///       BGP:
/// ```
///
/// are collected and pushed into the BGP in one go.
#[derive(Debug)]
pub struct BgpPushdownRule;

impl OptimizerRule for BgpPushdownRule {
    fn name(&self) -> &str {
        "BgpPushdownRule"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        if !has_pushdown_candidate(&plan)? {
            return Ok(Transformed::no(plan));
        }

        plan.transform_down_up(
            |plan| {
                if is_bgp_node(&plan) {
                    Ok(Transformed::new(plan, false, TreeNodeRecursion::Jump))
                } else {
                    Ok(Transformed::no(plan))
                }
            },
            |plan| {
                let new_plan = pushdown_decode(&plan)?
                    .or(pushdown_filter(&plan)?)
                    .or(pushdown_projection(&plan)?);
                match new_plan {
                    Some(new_plan) => Ok(Transformed::yes(new_plan)),
                    None => Ok(Transformed::no(plan)),
                }
            },
        )
    }
}

fn is_bgp_node(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Extension(Extension { node }) if node.as_any().is::<BgpNode>()
    )
}

fn is_quad_pattern_node(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Extension(Extension { node }) if node.as_any().is::<QuadPatternNode>()
    )
}

fn has_pushdown_candidate(plan: &LogicalPlan) -> DFResult<bool> {
    let mut found = false;
    plan.apply(|plan| {
        if is_bgp_node(plan) {
            return Ok(TreeNodeRecursion::Jump);
        }
        let is_candidate = match plan {
            LogicalPlan::Filter(filter) => is_bgp_node(&filter.input),
            LogicalPlan::Projection(projection) => {
                is_bgp_node(&projection.input) || is_quad_pattern_node(&projection.input)
            }
            LogicalPlan::Extension(Extension { node }) => node
                .as_any()
                .downcast_ref::<DecodeObjectIdsNode>()
                .is_some_and(|decode| {
                    decode
                        .inputs()
                        .first()
                        .is_some_and(|input| is_bgp_node(input))
                }),
            _ => false,
        };
        if is_candidate {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

/// Absorbs a [DecodeObjectIdsNode] into a [BgpNode].
fn pushdown_decode(plan: &LogicalPlan) -> DFResult<Option<LogicalPlan>> {
    let LogicalPlan::Extension(Extension { node }) = plan else {
        return Ok(None);
    };

    let Some(decode_node) = node.as_any().downcast_ref::<DecodeObjectIdsNode>() else {
        return Ok(None);
    };

    let input_plans = decode_node.inputs();
    let input_plan = input_plans
        .first()
        .expect("DecodeObjectIdsNode should have one child");
    let LogicalPlan::Extension(Extension { node: bgp_node_ext }) = input_plan else {
        return Ok(None);
    };
    let Some(bgp) = bgp_node_ext.as_any().downcast_ref::<BgpNode>() else {
        return Ok(None);
    };

    // Do not absorb a decode for a column that is referenced in `bgp.filters` as an ObjectId
    // (i.e., not already in `bgp.columns_to_decode`). Absorbing it would cause `BgpPlanner` to
    // decode the column before evaluating the ObjectId-typed filter.
    if !bgp.filters.is_empty() {
        let mut filter_cols = HashSet::new();
        for filter in &bgp.filters {
            expr_to_columns(filter, &mut filter_cols)?;
        }
        let conflicts_with_oid_filter = decode_node
            .columns_to_decode()
            .iter()
            .any(|c| filter_cols.contains(c) && !bgp.columns_to_decode.contains(c));
        if conflicts_with_oid_filter {
            return Ok(None);
        }
    }

    let mut new_columns_to_decode = bgp.columns_to_decode.clone();
    for col in decode_node.columns_to_decode() {
        if !new_columns_to_decode.contains(col) {
            new_columns_to_decode.push(col.clone());
        }
    }

    let new_bgp = BgpNode::try_new(
        bgp.patterns.clone(),
        bgp.filters.clone(),
        bgp.projection.clone(),
        new_columns_to_decode,
    )?;

    Ok(Some(LogicalPlan::Extension(Extension {
        node: Arc::new(new_bgp),
    })))
}

/// Absorbs a [LogicalPlan::Filter] into a [BgpNode].
fn pushdown_filter(plan: &LogicalPlan) -> DFResult<Option<LogicalPlan>> {
    let LogicalPlan::Filter(filter) = plan else {
        return Ok(None);
    };
    let LogicalPlan::Extension(Extension { node }) = filter.input.as_ref() else {
        return Ok(None);
    };
    let Some(bgp) = node.as_any().downcast_ref::<BgpNode>() else {
        return Ok(None);
    };

    let predicates = split_conjunction(&filter.predicate);
    let mut pushable = Vec::new();
    let mut remaining = Vec::new();

    for p in predicates {
        if contains_subquery(p) || !is_supported_filter(p, &bgp.columns_to_decode) {
            remaining.push((*p).clone());
        } else {
            pushable.push((*p).clone());
        }
    }

    if pushable.is_empty() {
        return Ok(None);
    }

    let mut new_filters = bgp.filters.clone();
    new_filters.extend(pushable);

    let new_bgp = BgpNode::try_new(
        bgp.patterns.clone(),
        new_filters,
        bgp.projection.clone(),
        bgp.columns_to_decode.clone(),
    )?;

    let new_bgp_plan = LogicalPlan::Extension(Extension {
        node: Arc::new(new_bgp),
    });

    Ok(Some(if remaining.is_empty() {
        new_bgp_plan
    } else {
        let combined_remaining = remaining
            .into_iter()
            .reduce(datafusion::logical_expr::and)
            .expect("At least one remaining");
        LogicalPlan::Filter(datafusion::logical_expr::Filter::try_new(
            combined_remaining,
            Arc::new(new_bgp_plan),
        )?)
    }))
}

/// Pushes a [LogicalPlan::Projection] into a [BgpNode] (and its patterns) or into a standalone
/// [QuadPatternNode].
fn pushdown_projection(plan: &LogicalPlan) -> DFResult<Option<LogicalPlan>> {
    let LogicalPlan::Projection(projection) = plan else {
        return Ok(None);
    };
    let LogicalPlan::Extension(Extension { node }) = projection.input.as_ref() else {
        return Ok(None);
    };
    if let Some(quad_pattern) = node.as_any().downcast_ref::<QuadPatternNode>() {
        return pushdown_projection_into_quad_pattern(projection, quad_pattern);
    }
    let Some(bgp) = node.as_any().downcast_ref::<BgpNode>() else {
        return Ok(None);
    };

    // 1. Determine required columns
    let mut proj_required_columns = HashSet::new();
    for expr in &projection.expr {
        expr_to_columns(expr, &mut proj_required_columns)?;
    }

    let mut required_columns = proj_required_columns.clone();
    for expr in &bgp.filters {
        expr_to_columns(expr, &mut required_columns)?;
    }

    let new_columns_to_decode: Vec<_> = bgp
        .columns_to_decode
        .iter()
        .filter(|c| required_columns.contains(*c))
        .cloned()
        .collect();

    let decoding_changed = new_columns_to_decode.len() != bgp.columns_to_decode.len();

    for col in &new_columns_to_decode {
        required_columns.insert(col.clone());
    }

    // Implicit join keys (columns shared across patterns)
    let mut column_counts: HashMap<
        (Option<&datafusion::common::TableReference>, &str),
        usize,
    > = HashMap::new();
    for pattern in &bgp.patterns {
        for (qualifier, field) in pattern.schema().iter() {
            let key = (qualifier, field.name().as_str());
            *column_counts.entry(key).or_insert(0) += 1;
        }
    }
    for ((qualifier, name), count) in column_counts {
        if count > 1 {
            required_columns.insert(Column::new(qualifier.cloned(), name));
        }
    }

    // 2. Push down to QuadPatternNodes
    let mut new_patterns = Vec::with_capacity(bgp.patterns.len());
    let mut patterns_changed = false;

    for pattern in &bgp.patterns {
        let new_pattern = if let LogicalPlan::Extension(Extension { node }) = pattern {
            if let Some(quad_pattern) = node.as_any().downcast_ref::<QuadPatternNode>() {
                let mut projection_indices = Vec::new();
                let schema = quad_pattern.schema();
                for (i, (qualifier, field)) in schema.iter().enumerate() {
                    let is_required = required_columns.iter().any(|c| {
                        c.name == field.name().as_str()
                            && c.relation.as_ref() == qualifier
                    });
                    if is_required {
                        projection_indices.push(i);
                    }
                }

                if projection_indices.len() < quad_pattern.schema().fields().len() {
                    let new_quad_pattern =
                        quad_pattern.with_projection(projection_indices)?;
                    patterns_changed = true;
                    LogicalPlan::Extension(Extension {
                        node: Arc::new(new_quad_pattern),
                    })
                } else {
                    pattern.clone()
                }
            } else {
                pattern.clone()
            }
        } else {
            pattern.clone()
        };

        new_patterns.push(new_pattern);
    }

    let changed = patterns_changed || decoding_changed;

    // 3. Determine if it's a simple projection that can be absorbed
    let mut can_absorb = true;
    let mut projection_columns = Vec::new();
    for expr in &projection.expr {
        if let Expr::Column(col) = expr {
            projection_columns.push(col.clone());
        } else {
            can_absorb = false;
            break;
        }
    }

    if can_absorb {
        let new_bgp = BgpNode::try_new(
            new_patterns,
            bgp.filters.clone(),
            Some(projection_columns),
            new_columns_to_decode,
        )?;
        return Ok(Some(LogicalPlan::Extension(Extension {
            node: Arc::new(new_bgp),
        })));
    }

    if changed {
        // The patterns may no longer contain columns of the existing projection.
        let existing_projection = bgp.projection.as_ref().map(|columns| {
            columns
                .iter()
                .filter(|column| proj_required_columns.contains(*column))
                .cloned()
                .collect()
        });
        let new_bgp = BgpNode::try_new(
            new_patterns,
            bgp.filters.clone(),
            existing_projection,
            new_columns_to_decode,
        )?;
        // `BgpNode::try_new` decodes the columns of the filters again. Reporting an unchanged node
        // as transformed would make the optimizer run another pass over the entire plan.
        if !patterns_changed && new_bgp.columns_to_decode == bgp.columns_to_decode {
            return Ok(None);
        }
        return Ok(Some(LogicalPlan::Projection(
            datafusion::logical_expr::Projection::try_new(
                projection.expr.clone(),
                Arc::new(LogicalPlan::Extension(Extension {
                    node: Arc::new(new_bgp),
                })),
            )?,
        )));
    }

    Ok(None)
}

/// Pushes a [LogicalPlan::Projection] into a standalone [QuadPatternNode].
///
/// Simple column projections (including the empty projection created for `COUNT(*)`) whose output
/// schema matches the projected [QuadPatternNode] are absorbed completely. Complex projections
/// narrow the [QuadPatternNode] to the columns referenced by the projection expressions.
fn pushdown_projection_into_quad_pattern(
    projection: &datafusion::logical_expr::Projection,
    quad_pattern: &QuadPatternNode,
) -> DFResult<Option<LogicalPlan>> {
    let schema = quad_pattern.schema();

    // 1. Try absorbing a simple column projection (including empty `[]` for `COUNT(*)`).
    let mut absorb_indices = Vec::with_capacity(projection.expr.len());
    let mut seen = HashSet::with_capacity(projection.expr.len());
    let mut can_absorb = true;
    for expr in &projection.expr {
        if let Expr::Column(col) = expr
            && let Ok(idx) = schema.index_of_column(col)
            && seen.insert(idx)
        {
            absorb_indices.push(idx);
        } else {
            can_absorb = false;
            break;
        }
    }
    if can_absorb {
        let is_identity = quad_pattern.projection.is_none()
            && absorb_indices.iter().copied().eq(0..schema.fields().len());
        let new_quad_pattern = if is_identity {
            quad_pattern.clone()
        } else {
            quad_pattern.with_projection(absorb_indices)?
        };
        if new_quad_pattern.schema().as_ref() == projection.schema.as_ref() {
            return Ok(Some(LogicalPlan::Extension(Extension {
                node: Arc::new(new_quad_pattern),
            })));
        }
    }

    // 2. Otherwise narrow the QuadPatternNode to the columns required by the projection.
    let mut required_columns = HashSet::new();
    for expr in &projection.expr {
        expr_to_columns(expr, &mut required_columns)?;
    }

    let mut projection_indices = Vec::new();
    for (i, (qualifier, field)) in schema.iter().enumerate() {
        let is_required = required_columns
            .iter()
            .any(|c| c.name == field.name().as_str() && c.relation.as_ref() == qualifier);
        if is_required {
            projection_indices.push(i);
        }
    }

    if projection_indices.len() < schema.fields().len() {
        let new_quad_pattern = quad_pattern.with_projection(projection_indices)?;
        return Ok(Some(LogicalPlan::Projection(
            datafusion::logical_expr::Projection::try_new(
                projection.expr.clone(),
                Arc::new(LogicalPlan::Extension(Extension {
                    node: Arc::new(new_quad_pattern),
                })),
            )?,
        )));
    }

    Ok(None)
}

/// Helper function to check if an expression contains a subquery.
fn contains_subquery(expr: &Expr) -> bool {
    let mut has_subquery = false;
    expr.apply(|e| {
        if matches!(
            e,
            Expr::Exists(_) | Expr::InSubquery(_) | Expr::ScalarSubquery(_)
        ) {
            has_subquery = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    has_subquery
}

/// Returns whether `expr` can be part of a [BgpNode].
///
/// DataFusion simplifies the filters of a [BgpNode] with the schemas of its inputs. There, the
/// `columns_to_decode` are not decoded yet. If an operand of an expression is simplified to `NULL`,
/// DataFusion computes the type of the other operand. This fails if it compares an object id with a
/// term. Hence, these comparisons are only supported if there is no operand that can be `NULL`.
fn is_supported_filter(expr: &Expr, columns_to_decode: &[Column]) -> bool {
    let compares_decoded_column = expr
        .exists(|expr| {
            Ok(match expr {
                Expr::BinaryExpr(BinaryExpr { left, op, right })
                    if !op.is_logic_operator() =>
                {
                    uses_one_of(left, columns_to_decode)
                        || uses_one_of(right, columns_to_decode)
                }
                _ => false,
            })
        })
        .expect("The closure does not return errors");
    !compares_decoded_column || only_compares_with_constants(expr, columns_to_decode)
}

/// Returns whether `expr` or one of its operands is one of `columns`.
fn uses_one_of(expr: &Expr, columns: &[Column]) -> bool {
    expr.column_refs()
        .into_iter()
        .any(|column| columns.contains(column))
}

/// Returns whether `expr` is a logical combination of comparisons between a column and a constant.
fn only_compares_with_constants(expr: &Expr, columns: &[Column]) -> bool {
    let is_constant =
        |expr: &Expr| matches!(expr, Expr::Literal(value, _) if !value.is_null());
    match expr {
        Expr::Not(inner) => only_compares_with_constants(inner, columns),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if op.is_logic_operator() => {
            only_compares_with_constants(left, columns)
                && only_compares_with_constants(right, columns)
        }
        Expr::BinaryExpr(BinaryExpr { left, right, .. }) => {
            (is_one_of(left, columns) && is_constant(right))
                || (is_constant(left) && is_one_of(right, columns))
        }
        _ => false,
    }
}

fn is_one_of(expr: &Expr, columns: &[Column]) -> bool {
    matches!(expr, Expr::Column(column) if columns.contains(column))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ActiveGraph;
    use datafusion::logical_expr::{Projection, col};
    use datafusion::optimizer::OptimizerContext;
    use rdf_fusion_common::{TriplePattern, Variable};
    use rdf_fusion_encoding::QuadStorageEncoding;

    fn spo_plan() -> LogicalPlan {
        let node = QuadPatternNode::new(
            QuadStorageEncoding::PlainTerm,
            ActiveGraph::DefaultGraph,
            None,
            TriplePattern {
                subject: Variable::new_unchecked("s").into(),
                predicate: Variable::new_unchecked("p").into(),
                object: Variable::new_unchecked("o").into(),
            },
        );
        LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        })
    }

    #[test]
    fn absorbs_empty_projection_into_quad_pattern() {
        let plan = LogicalPlan::Projection(
            Projection::try_new(vec![], Arc::new(spo_plan())).unwrap(),
        );
        let rewritten = BgpPushdownRule
            .rewrite(plan, &OptimizerContext::new())
            .unwrap();
        assert!(rewritten.transformed);
        let LogicalPlan::Extension(Extension { node }) = rewritten.data else {
            panic!("expected QuadPatternNode");
        };
        let quad = node.as_any().downcast_ref::<QuadPatternNode>().unwrap();
        assert_eq!(quad.projection, Some(vec![]));
        assert!(quad.schema().fields().is_empty());
    }

    #[test]
    fn absorbs_reordered_column_projection_into_quad_pattern() {
        let plan = LogicalPlan::Projection(
            Projection::try_new(vec![col("o"), col("s")], Arc::new(spo_plan())).unwrap(),
        );
        let rewritten = BgpPushdownRule
            .rewrite(plan, &OptimizerContext::new())
            .unwrap();
        assert!(rewritten.transformed);
        let LogicalPlan::Extension(Extension { node }) = rewritten.data else {
            panic!("expected QuadPatternNode");
        };
        let quad = node.as_any().downcast_ref::<QuadPatternNode>().unwrap();
        assert_eq!(quad.projection, Some(vec![2, 0]));
    }

    #[test]
    fn narrows_quad_pattern_under_aliased_projection() {
        let plan = LogicalPlan::Projection(
            Projection::try_new(vec![col("p").alias("pred")], Arc::new(spo_plan()))
                .unwrap(),
        );
        let rewritten = BgpPushdownRule
            .rewrite(plan, &OptimizerContext::new())
            .unwrap();
        assert!(rewritten.transformed);
        let LogicalPlan::Projection(proj) = rewritten.data else {
            panic!("expected Projection to remain for alias");
        };
        let LogicalPlan::Extension(Extension { node }) = proj.input.as_ref() else {
            panic!("expected QuadPatternNode below Projection");
        };
        let quad = node.as_any().downcast_ref::<QuadPatternNode>().unwrap();
        assert_eq!(quad.projection, Some(vec![1]));
    }
}
