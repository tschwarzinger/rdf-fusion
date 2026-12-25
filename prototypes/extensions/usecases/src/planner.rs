//! Use case 5: a physical planner that joins the patterns of a query in their written order.
//!
//! It only supports queries that consist of a projection and one basic graph pattern without
//! filters. The planner of the host plans all other queries.

use async_trait::async_trait;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, NullEquality};
use datafusion::logical_expr::{LogicalPlan, UserDefinedLogicalNode};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use rdf_fusion_common::DFResult;
use rdf_fusion_ext_sdk::context::{HostServices, PlanContext};
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::physical_codec::QuadPatternRefExec;
use rdf_fusion_ext_sdk::rules::{QueryPlannerExtension, as_quad_pattern};
use rdf_fusion_logical::bgp::BgpNode;
use std::sync::Arc;

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    registrar.physical_planners.push((
        "written-order".to_owned(),
        Arc::new(|_| Ok(Arc::new(WrittenOrderPlanner))),
    ));
    Ok(())
}

#[derive(Debug)]
struct WrittenOrderPlanner;

#[async_trait]
impl QueryPlannerExtension for WrittenOrderPlanner {
    async fn plan(
        &self,
        _: &PlanContext,
        plan: &LogicalPlan,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = find_bgp(plan)? else {
            return Ok(None);
        };
        let Some(bgp) = node.as_any().downcast_ref::<BgpNode>() else {
            return Ok(None);
        };
        if !bgp.filters.is_empty() || !bgp.columns_to_decode.is_empty() {
            return Ok(None);
        }
        let mut result: Option<Arc<dyn ExecutionPlan>> = None;
        for pattern in &bgp.patterns {
            let Some(node) = as_quad_pattern(pattern) else {
                return Ok(None);
            };
            let scan = Arc::new(QuadPatternRefExec::new(
                node.quad_pattern().clone(),
                node.projection.clone(),
                Arc::clone(pattern.schema().inner()),
            ));
            result = Some(match result {
                None => scan,
                Some(left) => match join(left, scan)? {
                    None => return Ok(None),
                    Some(join) => join,
                },
            });
        }
        let Some(result) = result else {
            return Ok(None);
        };
        // Returns the columns in the order of the query.
        let schema = result.schema();
        let columns = plan
            .schema()
            .fields()
            .iter()
            .map(|field| {
                let idx = schema.index_of(field.name()).ok()?;
                let column: Arc<dyn PhysicalExpr> =
                    Arc::new(Column::new(field.name(), idx));
                Some((column, field.name().clone()))
            })
            .collect::<Option<Vec<_>>>();
        let Some(columns) = columns else {
            return Ok(None);
        };
        Ok(Some(Arc::new(ProjectionExec::try_new(columns, result)?)))
    }
}

/// Returns the BGP if it is the only node except for projections.
fn find_bgp(plan: &LogicalPlan) -> DFResult<Option<Arc<dyn UserDefinedLogicalNode>>> {
    let mut result = None;
    plan.apply(|node| {
        if let LogicalPlan::Extension(extension) = node
            && extension.node.as_any().is::<BgpNode>()
        {
            result = Some(Arc::clone(&extension.node));
            return Ok(TreeNodeRecursion::Stop);
        }
        let is_projection = matches!(node, LogicalPlan::Projection(projection)
        if projection.expr.iter().all(|expr| matches!(
            expr,
            datafusion::logical_expr::Expr::Column(_)
        )));
        Ok(match is_projection {
            true => TreeNodeRecursion::Continue,
            false => TreeNodeRecursion::Stop,
        })
    })?;
    Ok(result)
}

/// Returns `None` for cross products.
fn join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let (left_schema, right_schema) = (left.schema(), right.schema());
    let on = left_schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(idx, field)| {
            let other = right_schema.index_of(field.name()).ok()?;
            Some((
                Arc::new(Column::new(field.name(), idx)) as _,
                Arc::new(Column::new(field.name(), other)) as _,
            ))
        })
        .collect::<Vec<_>>();
    if on.is_empty() {
        return Ok(None);
    }
    let columns = left_schema.fields().len();
    let projection = (0..columns)
        .chain(
            right_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, field)| left_schema.index_of(field.name()).is_err())
                .map(|(idx, _)| idx + columns),
        )
        .collect();
    Ok(Some(Arc::new(HashJoinExec::try_new(
        Arc::new(CoalescePartitionsExec::new(left)),
        right,
        on,
        None,
        &JoinType::Inner,
        Some(projection),
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        false,
    )?)))
}
