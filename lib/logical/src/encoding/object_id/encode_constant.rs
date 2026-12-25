use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{
    Transformed, TreeNode, TreeNodeRecursion, TreeNodeRewriter,
};
use datafusion::common::{ScalarValue, internal_err};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    BinaryExpr, Case, ColumnarValue, Expr, LogicalPlan, Operator, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility, lit,
};
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::TermEncoding;
use rdf_fusion_encoding::object_id::ObjectIdEncoding;
use rdf_fusion_encoding::plain_term::{PLAIN_TERM_ENCODING, PlainTermScalar};
use std::any::Any;
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// A logical-only placeholder UDF representing the object ID of a constant [`PlainTermScalar`].
///
/// During synchronous logical planning we cannot perform async dictionary lookups, so comparisons
/// like `?product = <Product1>` on `ObjectId`-typed columns emit `product = ENCODE_OID(<Product1>)`.
/// Before optimization/physical planning, [`resolve_object_id_constants`] resolves every
/// `ENCODE_OID(...)` call via [`rdf_fusion_encoding::object_id::ObjectIdDictionary::try_get_object_id`].
#[derive(PartialEq, Eq)]
struct EncodeObjectIdConstantUdf {
    object_id_type: DataType,
    signature: Signature,
}

impl EncodeObjectIdConstantUdf {
    fn new(object_id_type: DataType) -> Self {
        let signature = Signature::exact(
            vec![PLAIN_TERM_ENCODING.data_type().clone()],
            Volatility::Immutable,
        );
        Self {
            object_id_type,
            signature,
        }
    }
}

impl Debug for EncodeObjectIdConstantUdf {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncodeObjectIdConstantUdf")
            .field("object_id_type", &self.object_id_type)
            .finish()
    }
}

impl Hash for EncodeObjectIdConstantUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.object_id_type.hash(state);
    }
}

impl ScalarUDFImpl for EncodeObjectIdConstantUdf {
    fn name(&self) -> &str {
        "ENCODE_OID"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(self.object_id_type.clone())
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        internal_err!("ENCODE_OID placeholder must be resolved before physical execution")
    }
}

/// Creates a logical `ENCODE_OID(scalar)` placeholder expression with return type `object_id_type`.
pub fn encode_object_id_constant(object_id_type: DataType, scalar: ScalarValue) -> Expr {
    encode_object_id_constant_udf(object_id_type).call(vec![lit(scalar)])
}

/// Creates the `ENCODE_OID` placeholder function with return type `object_id_type`.
pub fn encode_object_id_constant_udf(object_id_type: DataType) -> ScalarUDF {
    ScalarUDF::new_from_impl(EncodeObjectIdConstantUdf::new(object_id_type))
}

/// If `udf` is the `ENCODE_OID` placeholder function, returns its object id type.
pub fn encode_object_id_constant_type(udf: &ScalarUDF) -> Option<&DataType> {
    (udf.inner().as_ref() as &dyn Any)
        .downcast_ref::<EncodeObjectIdConstantUdf>()
        .map(|udf| &udf.object_id_type)
}

/// If `expr` is an `ENCODE_OID(<literal>)` placeholder, returns the inner `PlainTerm` scalar.
pub fn try_extract_encode_object_id_constant(expr: &Expr) -> Option<&ScalarValue> {
    let Expr::ScalarFunction(ScalarFunction { func, args }) = expr else {
        return None;
    };
    if !(func.inner().as_ref() as &dyn Any).is::<EncodeObjectIdConstantUdf>()
        || args.len() != 1
    {
        return None;
    }
    match &args[0] {
        Expr::Literal(scalar, _) => Some(scalar),
        _ => None,
    }
}

/// Resolves all `ENCODE_OID(<plain_term_literal>)` placeholder expressions in `plan` using
/// `encoding`'s dictionary.
///
/// - If the term exists in the dictionary with ID `k`, `col = ENCODE_OID(term)` becomes `col = k`
///   (and `col != ENCODE_OID(term)` becomes `col != k`).
/// - If the term does not exist in the dictionary, `col = ENCODE_OID(term)` becomes
///   `CASE WHEN col IS NULL THEN NULL ELSE false END` (and `true` for `!=`), preserving SPARQL
///   three-valued logic for unbound variables.
pub async fn resolve_object_id_constants(
    plan: LogicalPlan,
    encoding: &ObjectIdEncoding,
) -> DFResult<LogicalPlan> {
    let mut terms_to_resolve = Vec::new();
    collect_plan_placeholders(&plan, &mut terms_to_resolve)?;
    if terms_to_resolve.is_empty() {
        return Ok(plan);
    }

    let mut resolved: HashMap<ScalarValue, Option<ScalarValue>> =
        HashMap::with_capacity(terms_to_resolve.len());
    for scalar in terms_to_resolve {
        if resolved.contains_key(&scalar) {
            continue;
        }
        let plain_term = PlainTermScalar::try_new(scalar.clone())?;
        let oid = encoding.mapping().try_get_object_id(&plain_term).await?;
        resolved.insert(scalar, oid);
    }

    rewrite_plan_placeholders(plan, &resolved)
}

fn collect_plan_placeholders(
    plan: &LogicalPlan,
    out: &mut Vec<ScalarValue>,
) -> DFResult<()> {
    plan.apply(|node| {
        node.apply_expressions(|expr| {
            collect_expr_placeholders(expr, out)?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

fn collect_expr_placeholders(expr: &Expr, out: &mut Vec<ScalarValue>) -> DFResult<()> {
    expr.apply(|e| {
        if let Some(scalar) = try_extract_encode_object_id_constant(e) {
            out.push(scalar.clone());
            return Ok(TreeNodeRecursion::Jump);
        }
        match e {
            Expr::Exists(exists) => {
                collect_plan_placeholders(&exists.subquery.subquery, out)?;
            }
            Expr::InSubquery(in_sub) => {
                collect_plan_placeholders(&in_sub.subquery.subquery, out)?;
            }
            Expr::ScalarSubquery(sub) => {
                collect_plan_placeholders(&sub.subquery, out)?;
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

fn rewrite_plan_placeholders(
    plan: LogicalPlan,
    resolved: &HashMap<ScalarValue, Option<ScalarValue>>,
) -> DFResult<LogicalPlan> {
    let transformed = plan.transform_up(|node| {
        node.map_expressions(|expr| {
            let mut rewriter = PlaceholderRewriter { resolved };
            expr.rewrite(&mut rewriter)
        })
    })?;
    Ok(transformed.data)
}

struct PlaceholderRewriter<'a> {
    resolved: &'a HashMap<ScalarValue, Option<ScalarValue>>,
}

impl TreeNodeRewriter for PlaceholderRewriter<'_> {
    type Node = Expr;

    fn f_down(&mut self, expr: Expr) -> DFResult<Transformed<Expr>> {
        match expr {
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: op @ (Operator::Eq | Operator::NotEq),
                right,
            }) => {
                if let Some(scalar) = try_extract_encode_object_id_constant(&right) {
                    return resolve_binary_comparison(
                        *left,
                        op,
                        scalar,
                        false,
                        self.resolved,
                    );
                }
                if let Some(scalar) = try_extract_encode_object_id_constant(&left) {
                    return resolve_binary_comparison(
                        *right,
                        op,
                        scalar,
                        true,
                        self.resolved,
                    );
                }
                Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr::new(
                    left, op, right,
                ))))
            }
            other => Ok(Transformed::no(other)),
        }
    }

    fn f_up(&mut self, expr: Expr) -> DFResult<Transformed<Expr>> {
        match expr {
            Expr::Exists(mut exists) => {
                let sub = rewrite_plan_placeholders(
                    exists.subquery.subquery.as_ref().clone(),
                    self.resolved,
                )?;
                let changed = sub != *exists.subquery.subquery;
                if changed {
                    exists.subquery.subquery = Arc::new(sub);
                }
                Ok(Transformed::new(
                    Expr::Exists(exists),
                    changed,
                    TreeNodeRecursion::Continue,
                ))
            }
            Expr::InSubquery(mut in_sub) => {
                let sub = rewrite_plan_placeholders(
                    in_sub.subquery.subquery.as_ref().clone(),
                    self.resolved,
                )?;
                let changed = sub != *in_sub.subquery.subquery;
                if changed {
                    in_sub.subquery.subquery = Arc::new(sub);
                }
                Ok(Transformed::new(
                    Expr::InSubquery(in_sub),
                    changed,
                    TreeNodeRecursion::Continue,
                ))
            }
            Expr::ScalarSubquery(mut sub) => {
                let inner = rewrite_plan_placeholders(
                    sub.subquery.as_ref().clone(),
                    self.resolved,
                )?;
                let changed = inner != *sub.subquery;
                if changed {
                    sub.subquery = Arc::new(inner);
                }
                Ok(Transformed::new(
                    Expr::ScalarSubquery(sub),
                    changed,
                    TreeNodeRecursion::Continue,
                ))
            }
            other => {
                if let Some(scalar) = try_extract_encode_object_id_constant(&other) {
                    return match self.resolved.get(scalar) {
                        Some(Some(oid)) => Ok(Transformed::yes(lit(oid.clone()))),
                        _ => internal_err!(
                            "ENCODE_OID placeholder for absent term outside equality comparison"
                        ),
                    };
                }
                Ok(Transformed::no(other))
            }
        }
    }
}

fn resolve_binary_comparison(
    other: Expr,
    op: Operator,
    scalar: &ScalarValue,
    placeholder_on_left: bool,
    resolved: &HashMap<ScalarValue, Option<ScalarValue>>,
) -> DFResult<Transformed<Expr>> {
    let Some(lookup) = resolved.get(scalar) else {
        return internal_err!("Missing resolved object ID for ENCODE_OID placeholder");
    };
    match lookup {
        Some(oid) => {
            let oid_lit = lit(oid.clone());
            let (left, right) = if placeholder_on_left {
                (oid_lit, other)
            } else {
                (other, oid_lit)
            };
            Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left),
                op,
                Box::new(right),
            ))))
        }
        None => {
            let result_when_non_null = matches!(op, Operator::NotEq);
            Ok(Transformed::yes(Expr::Case(Case::new(
                None,
                vec![(
                    Box::new(other.is_null()),
                    Box::new(lit(ScalarValue::Boolean(None))),
                )],
                Some(Box::new(lit(result_when_non_null))),
            ))))
        }
    }
}
