use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::DataFusionError;
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::{LogicalPlan, ScalarUDF};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{
    DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner,
};
use rdf_fusion_common::{DFResult, StorageError};
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_extensions::functions::{BuiltinName, FunctionName};
use rdf_fusion_extensions::storage::{QuadStorage, QuadStorageSnapshot};
use rdf_fusion_physical::bgp::BgpPlanner;
use rdf_fusion_physical::object_id::DecodeObjectIdsPlanner;
use rdf_fusion_physical::paths::KleenePlusPathPlanner;
use rdf_fusion_physical::quad_pattern::QuadPatternPlanner;
use rdf_fusion_storage::rdf_files::RdfFilePlanner;
use std::fmt::Debug;
use std::sync::Arc;

/// A planner for custom logical nodes.
pub type ExtensionPlannerRef = Arc<dyn ExtensionPlanner + Send + Sync>;

/// A planner that uses the quad storage for planning quad scans.
pub struct RdfFusionPlanner {
    /// The RdfFusion context.
    context: RdfFusionContextView,
    /// The storage that is used to execute the query.
    snapshot: UsedSnapshot,
    /// The planners for the logical nodes of extensions.
    extension_planners: Vec<ExtensionPlannerRef>,
}

impl RdfFusionPlanner {
    /// Creates a new [`RdfFusionPlanner`] that will obtain a new snapshot from the underlying
    /// quad storage.
    pub fn new(context: RdfFusionContextView, storage: Arc<dyn QuadStorage>) -> Self {
        Self {
            context,
            snapshot: UsedSnapshot::Dynamic(storage),
            extension_planners: Vec::new(),
        }
    }

    /// Creates a new [`RdfFusionPlanner`] that always queries the given snapshot.
    pub fn new_with_snapshot(
        context: RdfFusionContextView,
        snapshot: Arc<dyn QuadStorageSnapshot>,
    ) -> Self {
        Self {
            context,
            snapshot: UsedSnapshot::Static(snapshot),
            extension_planners: Vec::new(),
        }
    }

    /// Sets additional planners for the logical nodes of extensions.
    pub fn with_extension_planners(
        mut self,
        extension_planners: Vec<ExtensionPlannerRef>,
    ) -> Self {
        self.extension_planners = extension_planners;
        self
    }
}

impl Debug for RdfFusionPlanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RdfFusionPlanner")
    }
}

#[async_trait]
impl QueryPlanner for RdfFusionPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let snapshot = self
            .snapshot
            .get_snapshot()
            .await
            .map_err(|err| DataFusionError::External(Box::new(err)))?;

        let decoding_udf = self
            .context
            .functions()
            .udf(&FunctionName::Builtin(BuiltinName::DecodeTerm))
            .ok();

        let sn = Arc::clone(&snapshot);
        let mut planners =
            build_extension_planners(decoding_udf, &sn, &self.context).await;
        planners.extend(self.extension_planners.iter().cloned());

        let planner = DefaultPhysicalPlanner::with_extension_planners(planners);
        planner
            .create_physical_plan(logical_plan, session_state)
            .await
    }
}

/// Assembles the extension planners used to create physical plans.
///
/// The list is ordered so that storage-specific planners (returned by the snapshot) are registered
/// *before* the generic [`QuadPatternPlanner`], giving them priority when planning quad patterns.
async fn build_extension_planners(
    decoding_udf: Option<Arc<ScalarUDF>>,
    snapshot: &Arc<dyn QuadStorageSnapshot>,
    context: &RdfFusionContextView,
) -> Vec<ExtensionPlannerRef> {
    let mut quad_pattern_planners = snapshot.planners(context).await;
    quad_pattern_planners.push(Arc::new(QuadPatternPlanner::new(Arc::clone(snapshot))));

    let bgp_planner = BgpPlanner::new(decoding_udf.clone())
        .with_quad_pattern_planners(quad_pattern_planners.clone());
    let mut planners: Vec<ExtensionPlannerRef> = vec![
        Arc::new(bgp_planner),
        Arc::new(KleenePlusPathPlanner),
        Arc::new(RdfFilePlanner),
    ];

    if let Some(decoding_udf) = decoding_udf {
        planners.push(Arc::new(DecodeObjectIdsPlanner::new(decoding_udf)))
    }

    planners.extend(quad_pattern_planners);

    planners
}

/// Stores the type of quad storage snapshot that is used by the [`RdfFusionPlanner`].
pub enum UsedSnapshot {
    /// The snapshot is re-created for each new query.
    Dynamic(Arc<dyn QuadStorage>),
    /// A static snapshot is used.
    Static(Arc<dyn QuadStorageSnapshot>),
}

impl UsedSnapshot {
    /// Gets a snapshot, either using the pre-determined one or creating one from the underlying
    /// storage layer.
    pub async fn get_snapshot(
        &self,
    ) -> Result<Arc<dyn QuadStorageSnapshot>, StorageError> {
        match self {
            UsedSnapshot::Dynamic(storage) => storage.snapshot().await,
            UsedSnapshot::Static(snapshot) => Ok(Arc::clone(snapshot)),
        }
    }
}
