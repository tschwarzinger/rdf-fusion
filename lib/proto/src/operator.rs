//! Support for operators of DataFusion that change when they are serialized by DataFusion.

use datafusion::common::{DFSchemaRef, internal_err};
use datafusion::logical_expr::{
    Expr, Extension, Filter, Limit, LogicalPlan, Projection, UserDefinedLogicalNodeCore,
};
use rdf_fusion_common::DFResult;
use std::fmt::Formatter;
use std::sync::Arc;

/// Wraps an operator of DataFusion that would change when it is serialized by DataFusion.
///
/// DataFusion does not serialize the entire operator, or it creates the operator with a
/// [`LogicalPlanBuilder`](datafusion::logical_expr::LogicalPlanBuilder), which may change it. In some
/// cases, this leads to an invalid plan (e.g., because the columns of `VALUES` are renamed).
///
/// The wrapper only exists while serializing and deserializing a plan.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct OperatorNode {
    operator: LogicalPlan,
}

impl OperatorNode {
    /// Creates a new [`OperatorNode`].
    pub(crate) fn new(operator: LogicalPlan) -> Self {
        Self { operator }
    }

    /// Wraps `plan` if it would change when it is serialized by DataFusion.
    pub(crate) fn wrap_if_necessary(plan: LogicalPlan) -> DFResult<LogicalPlan> {
        let is_necessary = match &plan {
            // The schema is lost.
            LogicalPlan::EmptyRelation(plan) => !plan.schema.fields().is_empty(),
            // The names of the columns are lost and an empty list of values is not supported.
            LogicalPlan::Values(_) => true,
            // The schema can differ from the derived one (e.g., the nullability after a union).
            LogicalPlan::Projection(plan) => {
                let derived =
                    Projection::try_new(plan.expr.clone(), Arc::clone(&plan.input))?;
                derived.schema != plan.schema
            }
            // Nested aliases are removed.
            LogicalPlan::Filter(plan) => {
                let derived =
                    Filter::try_new(plan.predicate.clone(), Arc::clone(&plan.input))?;
                derived.predicate != plan.predicate
            }
            // Expressions that are also part of a projection below the sort are replaced.
            LogicalPlan::Sort(_) => true,
            // The schema is lost and a union of more than two inputs becomes a nested union.
            LogicalPlan::Union(_) => true,
            // A missing fetch becomes the maximum value.
            LogicalPlan::Limit(Limit { fetch, .. }) => fetch.is_none(),
            _ => false,
        };
        Ok(match is_necessary {
            true => LogicalPlan::Extension(Extension {
                node: Arc::new(Self::new(plan)),
            }),
            false => plan,
        })
    }

    /// Returns the wrapped operator if `plan` is an [`OperatorNode`].
    pub(crate) fn try_unwrap(plan: &LogicalPlan) -> Option<&LogicalPlan> {
        let LogicalPlan::Extension(Extension { node }) = plan else {
            return None;
        };
        node.as_any().downcast_ref::<Self>().map(Self::operator)
    }

    /// Returns the wrapped operator.
    pub(crate) fn operator(&self) -> &LogicalPlan {
        &self.operator
    }
}

impl UserDefinedLogicalNodeCore for OperatorNode {
    fn name(&self) -> &str {
        "Operator"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.operator.inputs()
    }

    fn schema(&self) -> &DFSchemaRef {
        self.operator.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        self.operator.expressions()
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "Operator: {}", self.operator.display())
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        _inputs: Vec<LogicalPlan>,
    ) -> DFResult<Self> {
        internal_err!(
            "The plan cannot be changed. Use rdf_fusion_proto::logical_plan_from_bytes for deserializing the plan."
        )
    }
}
