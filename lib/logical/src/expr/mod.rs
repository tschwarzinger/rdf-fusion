mod expression_simplifier;
pub(crate) mod scalars;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DFSchema, ExprSchema};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    BinaryExpr, Expr, ExprSchemable, Operator, ReturnFieldArgs,
};
pub use expression_simplifier::*;
use rdf_fusion_common::DFResult;
use rdf_fusion_extensions::functions::BuiltinName;
use std::sync::Arc;

/// Infers the [`DataType`] of `expr` against `schema` without computing [`Expr::qualified_name`].
///
/// DataFusion's [`ExprSchemable::get_type`] delegates to [`ExprSchemable::to_field`] for scalar
/// functions, which recursively formats every subexpression into a string via
/// [`Expr::qualified_name`]. This helper computes only the [`DataType`], falling back to
/// [`ExprSchemable::get_type`] for expression variants it does not handle directly.
pub(crate) fn expr_data_type(expr: &Expr, schema: &DFSchema) -> DFResult<DataType> {
    infer_expr_type::<false>(expr, schema).map(|(dt, _)| dt)
}

/// Infers the [`DataType`] and nullability of `expr` against `schema` without computing
/// [`Expr::qualified_name`].
pub(crate) fn expr_data_type_and_nullable(
    expr: &Expr,
    schema: &DFSchema,
) -> DFResult<(DataType, bool)> {
    infer_expr_type::<true>(expr, schema)
}

fn infer_expr_type<const NEED_NULLABLE: bool>(
    expr: &Expr,
    schema: &DFSchema,
) -> DFResult<(DataType, bool)> {
    match expr {
        Expr::Column(c) => {
            let field = schema.field_from_column(c)?;
            Ok((field.data_type().clone(), field.is_nullable()))
        }
        Expr::Literal(sv, _) => Ok((sv.data_type(), sv.is_null())),
        Expr::Alias(alias) => infer_expr_type::<NEED_NULLABLE>(&alias.expr, schema),
        Expr::Not(inner) => {
            let nullable = if NEED_NULLABLE {
                infer_expr_type::<true>(inner, schema)?.1
            } else {
                true
            };
            Ok((DataType::Boolean, nullable))
        }
        Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_) => Ok((DataType::Boolean, false)),
        Expr::BinaryExpr(BinaryExpr {
            left,
            op:
                Operator::And
                | Operator::Or
                | Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq,
            right,
        }) => {
            let nullable = if NEED_NULLABLE {
                infer_expr_type::<true>(left, schema)?.1
                    || infer_expr_type::<true>(right, schema)?.1
            } else {
                true
            };
            Ok((DataType::Boolean, nullable))
        }
        Expr::ScalarFunction(ScalarFunction { func, args }) if !args.is_empty() => {
            let arg_fields = args
                .iter()
                .map(|arg| {
                    let (dt, nullable) = infer_expr_type::<NEED_NULLABLE>(arg, schema)?;
                    Ok(Arc::new(Field::new("", dt, nullable)))
                })
                .collect::<DFResult<Vec<_>>>()?;
            let scalar_arguments = args
                .iter()
                .map(|arg| match arg {
                    Expr::Literal(sv, _) => Some(sv),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let field = func.return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &scalar_arguments,
            })?;
            Ok((field.data_type().clone(), field.is_nullable()))
        }
        _ if NEED_NULLABLE => {
            let (_, field) = expr.to_field(schema)?;
            Ok((field.data_type().clone(), field.is_nullable()))
        }
        _ => Ok((expr.get_type(schema)?, true)),
    }
}

/// Returns an inner expression by unwrapping all encoding changes.
pub fn unwrap_encoding_changes(expr: &Expr) -> &Expr {
    match expr {
        Expr::ScalarFunction(sf) => {
            let function_name = sf.func.name();
            let Some(function_name) = BuiltinName::try_from(function_name).ok() else {
                return expr;
            };

            match function_name {
                BuiltinName::WithPlainTermEncoding
                | BuiltinName::WithTypedFamilyEncoding
                | BuiltinName::WithSortableEncoding
                | BuiltinName::WithStringEncoding => unwrap_encoding_changes(&sf.args[0]),
                _ => expr,
            }
        }
        _ => expr,
    }
}
