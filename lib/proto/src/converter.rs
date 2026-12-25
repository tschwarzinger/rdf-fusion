use crate::models as pb;
use datafusion::arrow::datatypes::Schema;
use datafusion::logical_expr::physical_planning_context::ScalarSubqueryResults;
use datafusion::physical_expr::expressions::CastExpr;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use datafusion_proto::physical_plan::from_proto::parse_physical_expr_with_converter;
use datafusion_proto::physical_plan::to_proto::serialize_physical_expr_with_converter;
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalPlanNodeExt,
    PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::physical_expr_node::ExprType;
use datafusion_proto::protobuf::{
    PhysicalExprNode, PhysicalExtensionExprNode, PhysicalPlanNode,
};
use prost::Message;
use rdf_fusion_common::DFResult;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

/// Converts physical plans and expressions. A converter must only be used for a single plan.
///
/// In contrast to the default converter of DataFusion, this converter:
/// - Retains that expressions are shared between operators (i.e., dynamic filters), like DataFusion's
///   [`DeduplicatingProtoConverter`](datafusion_proto::physical_plan::DeduplicatingProtoConverter).
/// - Retains the nullability and the metadata of [`CastExpr`]s. Otherwise, the schema of the plan can
///   change.
/// - Supports scalar subqueries in plans that are nested in the payload of an operator. A
///   [`PhysicalExtensionCodec`] cannot access the scope of the operator that it decodes.
#[derive(Default)]
pub(crate) struct RdfFusionProtoConverter {
    /// The deserialized expressions by their id.
    exprs: RefCell<HashMap<u64, Arc<dyn PhysicalExpr>>>,
    /// The results of scalar subqueries in the current scope.
    scalar_subquery_results: RefCell<Option<ScalarSubqueryResults>>,
}

impl RdfFusionProtoConverter {
    /// Returns `ctx` with the results of the current scope if it does not have any.
    fn inherit_scope<'ctx>(
        &self,
        ctx: &PhysicalPlanDecodeContext<'ctx>,
    ) -> PhysicalPlanDecodeContext<'ctx> {
        match self.scalar_subquery_results.borrow().as_ref() {
            Some(results) if ctx.scalar_subquery_results().is_none() => {
                ctx.with_scalar_subquery_results(results.clone())
            }
            _ => ctx.clone(),
        }
    }
}

impl PhysicalProtoConverterExtension for RdfFusionProtoConverter {
    fn proto_to_execution_plan(
        &self,
        proto: &PhysicalPlanNode,
        ctx: &PhysicalPlanDecodeContext<'_>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let ctx = self.inherit_scope(ctx);
        let outer_scope = self
            .scalar_subquery_results
            .replace(ctx.scalar_subquery_results().cloned());
        let plan = proto.try_into_physical_plan_with_context(&ctx, self);
        self.scalar_subquery_results.replace(outer_scope);
        plan
    }

    fn execution_plan_to_proto(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> DFResult<PhysicalPlanNode> {
        PhysicalPlanNode::try_from_physical_plan_with_converter(
            Arc::clone(plan),
            codec,
            self,
        )
    }

    fn proto_to_physical_expr(
        &self,
        proto: &PhysicalExprNode,
        input_schema: &Schema,
        ctx: &PhysicalPlanDecodeContext<'_>,
    ) -> DFResult<Arc<dyn PhysicalExpr>> {
        let ctx = self.inherit_scope(ctx);
        let expr = parse_physical_expr_with_converter(proto, input_schema, &ctx, self)?;
        let Some(id) = proto.expr_id else {
            return Ok(expr);
        };

        let shared = self.exprs.borrow().get(&id).cloned();
        match shared {
            Some(shared) => {
                // The children can differ (e.g., if the filter has been pushed through a projection).
                // The new expression still shares its state with the original one.
                let children = expr.children().into_iter().cloned().collect();
                shared.with_new_children(children)
            }
            None => {
                self.exprs.borrow_mut().insert(id, Arc::clone(&expr));
                Ok(expr)
            }
        }
    }

    fn physical_expr_to_proto(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> DFResult<PhysicalExprNode> {
        let Some(cast) = expr
            .downcast_ref::<CastExpr>()
            .filter(|cast| cast.target_nullable().is_some())
        else {
            return serialize_physical_expr_with_converter(expr, codec, self);
        };

        let field = cast.target_field().as_ref().try_into()?;
        let kind = pb::PhysicalExprKind::CastToField(field);
        Ok(PhysicalExprNode {
            expr_id: None,
            expr_type: Some(ExprType::Extension(PhysicalExtensionExprNode {
                expr: pb::PhysicalExpr { kind: Some(kind) }.encode_to_vec(),
                inputs: vec![self.physical_expr_to_proto(cast.expr(), codec)?],
            })),
        })
    }
}
