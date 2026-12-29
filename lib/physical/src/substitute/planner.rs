use crate::substitute::{PhysicalTripleTemplateTerm, SubstituteTripleTemplateExec};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::plan_err;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{LogicalPlan, UserDefinedLogicalNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use rdf_fusion_common::DFResult;
use rdf_fusion_logical::substitute::{SubstituteTripleTemplateNode, TripleTemplateTerm};
use std::sync::Arc;

/// Plans a [`SubstituteTripleTemplateNode`] as a [`SubstituteTripleTemplateExec`].
#[derive(Debug, Default)]
pub struct SubstituteTripleTemplatePlanner;

#[async_trait]
impl ExtensionPlanner for SubstituteTripleTemplatePlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<SubstituteTripleTemplateNode>()
        else {
            return Ok(None);
        };

        let [input] = physical_inputs else {
            return plan_err!(
                "SubstituteTripleTemplate must have exactly one input, got {}.",
                physical_inputs.len()
            );
        };

        let input_schema = node.input().schema();
        let create_term =
            |term: &TripleTemplateTerm| -> DFResult<PhysicalTripleTemplateTerm> {
                match term {
                    TripleTemplateTerm::Expr(expr) => Ok(
                        PhysicalTripleTemplateTerm::Expr(planner.create_physical_expr(
                            expr,
                            input_schema,
                            session,
                            planning_ctx,
                        )?),
                    ),
                    TripleTemplateTerm::BlankNode(bnode) => {
                        Ok(PhysicalTripleTemplateTerm::BlankNode(bnode.clone()))
                    }
                }
            };
        let templates = node
            .templates()
            .iter()
            .map(|[subject, predicate, object]| {
                Ok([
                    create_term(subject)?,
                    create_term(predicate)?,
                    create_term(object)?,
                ])
            })
            .collect::<DFResult<Vec<_>>>()?;

        Ok(Some(Arc::new(SubstituteTripleTemplateExec::try_new(
            Arc::clone(input),
            templates,
        )?)))
    }
}
