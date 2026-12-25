//! Plans the scans of extensions and runs physical planners of extensions.

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{exec_err, plan_err};
use datafusion::execution::SessionState;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{LogicalPlan, UserDefinedLogicalNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{
    DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner,
};
use rdf_fusion_common::DFResult;
use rdf_fusion_ext_sdk::codec::ExtensionScanNode;
use rdf_fusion_ext_sdk::context::PlanContext;
use rdf_fusion_ext_sdk::object::from_storage_error;
use rdf_fusion_ext_sdk::physical_codec::QuadPatternRefExec;
use rdf_fusion_ext_sdk::rules::QueryPlannerExtension;
use rdf_fusion_ext_sdk::scan::{ScanRequest, ScanSource};
use rdf_fusion_ext_sdk::scan_exec::{ExtensionScanExec, ScanOptions};
use rdf_fusion_extensions::storage::QuadStorageSnapshot;
use std::collections::HashMap;
use std::sync::Arc;

/// The sources of all extensions by their name.
pub type Sources = Arc<HashMap<String, Arc<dyn ScanSource>>>;

/// Plans an [`ExtensionScanNode`] for one snapshot.
#[derive(Debug)]
pub struct ExtensionScanPlanner {
    pub sources: Sources,
    pub version: u64,
    pub options: ScanOptions,
}

#[async_trait]
impl ExtensionPlanner for ExtensionScanPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _: &[&LogicalPlan],
        _: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        _: &PhysicalPlanningContext,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<ExtensionScanNode>() else {
            return Ok(None);
        };
        let scan = match self.sources.get(&node.source) {
            None => None,
            Some(source) => {
                let request = ScanRequest {
                    payload: node.payload.clone(),
                    snapshot_version: Some(self.version),
                    projection: None,
                    target_partitions: session.config().target_partitions(),
                    batch_size: session.config().batch_size(),
                };
                source.plan(request).await?
            }
        };
        let Some(scan) = scan else {
            let Some(fallback) = &node.fallback else {
                return plan_err!(
                    "'{}' cannot answer the query for the current data. Refresh the index or \
                     repeat the query later.",
                    node.source
                );
            };
            // This also runs the physical optimizer on the fallback, which then runs again for the
            // entire plan. The extension planner cannot access the planner without the optimizer.
            return Ok(Some(planner.create_physical_plan(fallback, session).await?));
        };
        let expected = node.schema.as_arrow();
        let actual = scan.schema();
        let matches = expected.fields().len() == actual.fields().len()
            && expected
                .fields()
                .iter()
                .zip(actual.fields())
                .all(|(l, r)| l.name() == r.name() && l.data_type() == r.data_type());
        if !matches {
            return plan_err!(
                "The scan '{}' has the schema {actual}, but {expected} is required",
                node.source
            );
        }
        Ok(Some(Arc::new(ExtensionScanExec::new(scan, self.options))))
    }
}

/// Asks the planner of an extension for a plan. Returns `None` for the fallback.
pub async fn plan_with_extension(
    extension: &dyn QueryPlannerExtension,
    context: &PlanContext,
    plan: &LogicalPlan,
    snapshot: &dyn QuadStorageSnapshot,
    state: &SessionState,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(physical) = extension.plan(context, plan).await? else {
        return Ok(None);
    };
    let physical = bind_quad_patterns(physical, snapshot, state).await?;
    if physical.schema().fields().len() != plan.schema().fields().len() {
        return plan_err!("The planner of the extension changed the schema of the query");
    }
    // The optimizer adds what the extension does not have to care about, e.g., the repartitioning
    // and the pushdown of dynamic filters. The final checks reject invalid plans.
    let planner = DefaultPhysicalPlanner::default();
    Ok(Some(planner.optimize_physical_plan(
        physical,
        state,
        |_, _| {},
    )?))
}

/// Replaces the references to quad patterns by scans of the snapshot.
async fn bind_quad_patterns(
    plan: Arc<dyn ExecutionPlan>,
    snapshot: &dyn QuadStorageSnapshot,
    state: &SessionState,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let mut scans = Vec::new();
    let mut nodes = vec![Arc::clone(&plan)];
    while let Some(node) = nodes.pop() {
        if let Some(node) = node.downcast_ref::<QuadPatternRefExec>() {
            let scan = snapshot
                .scan_quad_pattern(&node.pattern, node.projection.clone(), state)
                .await
                .map_err(from_storage_error)?;
            if scan.schema().fields() != node.schema().fields() {
                return exec_err!("The schema of the quad pattern does not match");
            }
            scans.push(scan);
        }
        nodes.extend(node.children().into_iter().rev().cloned());
    }
    // `transform_down` visits the nodes in the same order.
    let mut scans = scans.into_iter();
    let plan = plan.transform_down(|node| {
        if node.downcast_ref::<QuadPatternRefExec>().is_some() {
            return Ok(Transformed::yes(scans.next().expect("Same order")));
        }
        Ok(Transformed::no(node))
    })?;
    Ok(plan.data)
}
