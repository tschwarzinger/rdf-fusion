//! Support for expressions that DataFusion cannot serialize. See [`crate::operator`] for operators.
//!
//! DataFusion does not support serializing `EXISTS`, `IN (subquery)`, and references to the columns
//! of an outer query. As these expressions can be part of any DataFusion operator, they cannot be
//! handled by an extension codec. Hence, they are replaced with a placeholder function before
//! serializing a plan. The payload of the function contains the actual expression. After
//! deserializing the plan, the placeholder functions are replaced with the actual expressions.

use crate::RdfFusionLogicalCodec;
use crate::convert::{decode_message, required};
use crate::models as pb;
use crate::operator::OperatorNode;
use crate::stack::with_large_stack;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Column, Spans, internal_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::expr::{Exists, InSubquery, ScalarFunction};
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Subquery, Volatility,
};
use datafusion_proto::logical_plan::AsLogicalPlan;
use datafusion_proto::logical_plan::from_proto::{parse_expr, parse_exprs};
use datafusion_proto::logical_plan::to_proto::{serialize_expr, serialize_exprs};
use datafusion_proto::protobuf::LogicalPlanNode;
use prost::Message;
use rdf_fusion_common::DFResult;
use std::any::Any;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// A placeholder for an expression that is not supported by DataFusion.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct UnsupportedExprUdf {
    /// The field of the result of the expression. Operators may validate its type.
    field: FieldRef,
    /// The encoded [`pb::SubqueryExpr`].
    expr: Vec<u8>,
    signature: Signature,
}

impl UnsupportedExprUdf {
    fn new(field: FieldRef, expr: Vec<u8>) -> Self {
        Self {
            field,
            expr,
            signature: Signature::nullary(Volatility::Volatile),
        }
    }

    pub(crate) fn try_from_udf(udf: &ScalarUDF) -> Option<&Self> {
        (udf.inner().as_ref() as &dyn Any).downcast_ref()
    }

    pub(crate) fn to_proto(&self) -> DFResult<pb::UnsupportedExpr> {
        Ok(pb::UnsupportedExpr {
            field: Some(self.field.as_ref().try_into()?),
            expr: self.expr.clone(),
        })
    }

    pub(crate) fn try_from_proto(proto: pb::UnsupportedExpr) -> DFResult<Self> {
        let field = Field::try_from(&required(proto.field, "UnsupportedExpr.field")?)?;
        Ok(Self::new(Arc::new(field), proto.expr))
    }
}

impl Hash for UnsupportedExprUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.expr.hash(state);
    }
}

impl ScalarUDFImpl for UnsupportedExprUdf {
    fn name(&self) -> &str {
        "rdf_fusion_unsupported_expr"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(self.field.data_type().clone())
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> DFResult<FieldRef> {
        Ok(Arc::clone(&self.field))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        internal_err!(
            "The placeholder of a subquery cannot be executed. Use rdf_fusion_proto::logical_plan_from_bytes for deserializing the plan."
        )
    }
}

/// Replaces everything that is not supported by DataFusion with placeholders.
pub(crate) fn replace_unsupported(
    plan: &LogicalPlan,
    codec: &RdfFusionLogicalCodec,
) -> DFResult<LogicalPlan> {
    plan.clone()
        .transform_up(|node| {
            let node = map_exprs(node, &|expr| replace_expr(expr, codec))?;
            OperatorNode::wrap_if_necessary(node).map(Transformed::yes)
        })
        .data()
}

/// Reverts [`replace_unsupported`].
pub(crate) fn restore_unsupported(
    plan: LogicalPlan,
    ctx: &TaskContext,
    codec: &RdfFusionLogicalCodec,
) -> DFResult<LogicalPlan> {
    plan.transform_down(|node| match OperatorNode::try_unwrap(&node) {
        Some(operator) => Ok(Transformed::yes(operator.clone())),
        None => Ok(Transformed::no(node)),
    })
    .data()?
    .transform_up(|node| {
        map_exprs(node, &|expr| restore_expr(expr, ctx, codec)).map(Transformed::yes)
    })
    .data()
}

/// Applies `f` to all (nested) expressions of the `node`, except for the ones in subqueries.
fn map_exprs(
    node: LogicalPlan,
    f: &dyn Fn(Expr) -> DFResult<Transformed<Expr>>,
) -> DFResult<LogicalPlan> {
    let mapped = node.map_expressions(|expr| expr.transform_up(f))?;
    match mapped.data {
        // The schema is retained by the OperatorNode, if necessary.
        node @ (LogicalPlan::Projection(_) | LogicalPlan::Values(_)) => Ok(node),
        // The names of columns can be derived from the expressions.
        node if mapped.transformed => node.recompute_schema(),
        node => Ok(node),
    }
}

fn replace_expr(
    expr: Expr,
    codec: &RdfFusionLogicalCodec,
) -> DFResult<Transformed<Expr>> {
    let (kind, field) = match expr {
        Expr::Exists(Exists { subquery, negated }) => (
            pb::SubqueryExprKind::Exists(pb::Exists {
                subquery: Some(subquery_to_proto(&subquery, codec)?),
                negated,
            }),
            Arc::new(Field::new("exists", DataType::Boolean, false)),
        ),
        Expr::InSubquery(InSubquery {
            expr,
            subquery,
            negated,
        }) => (
            pb::SubqueryExprKind::InSubquery(pb::InSubquery {
                // Nested expressions have already been replaced.
                expr: Some(serialize_expr(&expr, codec)?),
                subquery: Some(subquery_to_proto(&subquery, codec)?),
                negated,
            }),
            Arc::new(Field::new("in_subquery", DataType::Boolean, true)),
        ),
        Expr::OuterReferenceColumn(field, column) => (
            pb::SubqueryExprKind::OuterReferenceColumn(pb::OuterReferenceColumn {
                field: Some(field.as_ref().try_into()?),
                column: Some((&column).into()),
            }),
            field,
        ),
        // DataFusion supports scalar subqueries, but not the expressions within the subquery.
        Expr::ScalarSubquery(subquery) => {
            return Ok(Transformed::yes(Expr::ScalarSubquery(map_subquery(
                &subquery,
                &|plan| replace_unsupported(plan, codec),
                &|expr| replace_expr(expr, codec),
            )?)));
        }
        other => return Ok(Transformed::no(other)),
    };

    let expr = pb::SubqueryExpr { kind: Some(kind) }.encode_to_vec();
    let udf = ScalarUDF::from(UnsupportedExprUdf::new(field, expr));
    Ok(Transformed::yes(udf.call(vec![])))
}

fn restore_expr(
    expr: Expr,
    ctx: &TaskContext,
    codec: &RdfFusionLogicalCodec,
) -> DFResult<Transformed<Expr>> {
    let udf = match &expr {
        Expr::ScalarFunction(ScalarFunction { func, .. }) => {
            UnsupportedExprUdf::try_from_udf(func)
        }
        Expr::ScalarSubquery(subquery) => {
            return Ok(Transformed::yes(Expr::ScalarSubquery(map_subquery(
                subquery,
                &|plan| restore_unsupported(plan.clone(), ctx, codec),
                &|expr| restore_expr(expr, ctx, codec),
            )?)));
        }
        _ => None,
    };
    let Some(udf) = udf else {
        return Ok(Transformed::no(expr));
    };

    let proto = decode_message::<pb::SubqueryExpr>(&udf.expr)?;
    let expr = match required(proto.kind, "SubqueryExpr.kind")? {
        pb::SubqueryExprKind::Exists(proto) => Expr::Exists(Exists::new(
            subquery_from_proto(proto.subquery, ctx, codec)?,
            proto.negated,
        )),
        pb::SubqueryExprKind::InSubquery(proto) => {
            let expr = required(proto.expr, "InSubquery.expr")?;
            let expr = parse_expr(&expr, ctx, codec)?
                .transform_up(|expr| restore_expr(expr, ctx, codec))
                .data()?;
            Expr::InSubquery(InSubquery::new(
                Box::new(expr),
                subquery_from_proto(proto.subquery, ctx, codec)?,
                proto.negated,
            ))
        }
        pb::SubqueryExprKind::OuterReferenceColumn(proto) => {
            let field = required(proto.field, "OuterReferenceColumn.field")?;
            let column = required(proto.column, "OuterReferenceColumn.column")?;
            Expr::OuterReferenceColumn(
                Arc::new(Field::try_from(&field)?),
                Column::from(column),
            )
        }
    };
    Ok(Transformed::yes(expr))
}

fn map_subquery(
    subquery: &Subquery,
    map_plan: &dyn Fn(&LogicalPlan) -> DFResult<LogicalPlan>,
    map_expr: &dyn Fn(Expr) -> DFResult<Transformed<Expr>>,
) -> DFResult<Subquery> {
    let outer_ref_columns = subquery
        .outer_ref_columns
        .iter()
        .map(|expr| expr.clone().transform_up(map_expr).data())
        .collect::<DFResult<_>>()?;
    Ok(Subquery {
        subquery: Arc::new(map_plan(&subquery.subquery)?),
        outer_ref_columns,
        spans: Spans::new(),
    })
}

fn subquery_to_proto(
    subquery: &Subquery,
    codec: &RdfFusionLogicalCodec,
) -> DFResult<pb::Subquery> {
    let subquery = map_subquery(
        subquery,
        &|plan| replace_unsupported(plan, codec),
        &|expr| replace_expr(expr, codec),
    )?;
    Ok(pb::Subquery {
        plan: Some(LogicalPlanNode::try_from_logical_plan(
            &subquery.subquery,
            codec,
        )?),
        outer_ref_columns: serialize_exprs(&subquery.outer_ref_columns, codec)?,
    })
}

fn subquery_from_proto(
    proto: Option<pb::Subquery>,
    ctx: &TaskContext,
    codec: &RdfFusionLogicalCodec,
) -> DFResult<Subquery> {
    let proto = required(proto, "subquery")?;
    let plan = required(proto.plan, "Subquery.plan")?;
    let subquery = Subquery {
        subquery: Arc::new(with_large_stack(|| plan.try_into_logical_plan(ctx, codec))?),
        outer_ref_columns: parse_exprs(&proto.outer_ref_columns, ctx, codec)?,
        spans: Spans::new(),
    };
    map_subquery(
        &subquery,
        &|plan| restore_unsupported(plan.clone(), ctx, codec),
        &|expr| restore_expr(expr, ctx, codec),
    )
}
