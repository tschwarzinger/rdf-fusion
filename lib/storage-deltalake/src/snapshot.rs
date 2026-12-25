use crate::error::DeltaQuadsStorageError;
use crate::log::{
    DeltaQuadsStorageLog, DeltaQuadsStorageLogChangesetRef, DeltaStorageLogVersionRange,
};
use crate::objectids::DeltaObjectIdDictionary;
use crate::planner::DeltaQuadsStoragePlanner;
use crate::quad_table::DeltaQuadsQuadTableSnapshot;
use crate::scan_plan_builder::DeltaQuadsStorageScanPlanBuilder;
use async_trait::async_trait;
use datafusion::common::Result as DFResult;
use datafusion::common::stats::Precision;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, StatisticsContext};
use datafusion::physical_planner::ExtensionPlanner;
use deltalake::arrow::datatypes::{Field, Schema};
use futures::StreamExt;
use rdf_fusion_common::config::DeltaStorageOptions;
use rdf_fusion_common::quads::COL_GRAPH;
use rdf_fusion_common::{QuadComponent, StorageError};
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_extensions::storage::QuadStorageSnapshot;
use rdf_fusion_extensions::storage::statistics::QuadStatistics;
use rdf_fusion_logical::quad_pattern::QuadPattern;
use rdf_fusion_storage::block_cache::BlockCache;
use rdf_fusion_storage_parquet::pruning::EdgePageCache;
use rdf_fusion_storage_parquet::quad_statistics_score;
use std::sync::Arc;

/// A snapshot of a [`DeltaQuadsStorage`](crate::DeltaQuadsStorage).
#[derive(Clone)]
pub struct DeltaQuadsStorageSnapshot {
    log: Arc<DeltaQuadsStorageLog>,
    quad_tables: Vec<DeltaQuadsQuadTableSnapshot>,
    encoding: QuadStorageEncoding,
    object_id_mapping: Option<Arc<DeltaObjectIdDictionary>>,
    version: u64,
    options: DeltaStorageOptions,
    transactional_changeset: Option<DeltaQuadsStorageLogChangesetRef>,
    cache: Option<Arc<BlockCache>>,
    /// Shared by the scans of the snapshot (see [`EdgePageCache`]).
    edge_page_cache: Arc<EdgePageCache>,
}

impl DeltaQuadsStorageSnapshot {
    /// Creates a new [`DeltaQuadsStorageSnapshot`].
    pub fn new(
        log: Arc<DeltaQuadsStorageLog>,
        quad_tables: Vec<DeltaQuadsQuadTableSnapshot>,
        encoding: QuadStorageEncoding,
        object_id_mapping: Option<Arc<DeltaObjectIdDictionary>>,
        options: DeltaStorageOptions,
        version: u64,
        cache: Option<Arc<BlockCache>>,
    ) -> Self {
        Self {
            log,
            quad_tables,
            encoding,
            object_id_mapping,
            version,
            options,
            transactional_changeset: None,
            cache,
            edge_page_cache: Arc::new(EdgePageCache::new()),
        }
    }

    pub fn log(&self) -> &Arc<DeltaQuadsStorageLog> {
        &self.log
    }

    pub fn quad_tables(&self) -> &[DeltaQuadsQuadTableSnapshot] {
        &self.quad_tables
    }

    pub fn encoding(&self) -> &QuadStorageEncoding {
        &self.encoding
    }

    pub fn options(&self) -> &DeltaStorageOptions {
        &self.options
    }

    pub fn object_id_mapping(&self) -> Option<&Arc<DeltaObjectIdDictionary>> {
        self.object_id_mapping.as_ref()
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn transactional_changeset(&self) -> Option<&DeltaQuadsStorageLogChangesetRef> {
        self.transactional_changeset.as_ref()
    }

    pub fn with_transactional_changeset(
        mut self,
        changeset: DeltaQuadsStorageLogChangesetRef,
    ) -> Self {
        self.transactional_changeset = Some(changeset);
        self
    }

    /// Plans a scan over the quads matching the given [`QuadPattern`].
    pub(crate) async fn plan_quad_pattern_scan(
        &self,
        pattern: &QuadPattern,
        projection: Option<Vec<usize>>,
        session_state: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>, StorageError> {
        let mut builder = DeltaQuadsStorageScanPlanBuilder::new(
            session_state.clone(),
            pattern.clone(),
            self.encoding().clone(),
        )
        .with_cache(self.cache.clone())
        .with_edge_page_cache(Some(Arc::clone(&self.edge_page_cache)))
        .with_best_quad_table(self.quad_tables())
        .map_err(|e| StorageError::Other(Box::new(e)))?
        .with_changeset_for_log(self.log(), Some(self.version))
        .await
        .map_err(|e| StorageError::Other(Box::new(e)))?
        .with_projection_indices(projection);

        if let Some(transactional) = self.transactional_changeset() {
            builder = builder.with_changeset(Arc::clone(transactional));
        }

        let scan_planning_result = builder
            .build()
            .await
            .map_err(|e| StorageError::Other(Box::new(e)))?;

        Ok(scan_planning_result.scan)
    }

    /// Returns statistics about the quads, including the changes that are not in the quad tables.
    async fn quad_statistics(
        &self,
        state: &SessionState,
    ) -> Result<Option<Arc<QuadStatistics>>, DeltaQuadsStorageError> {
        let Some(quad_table) = self
            .quad_tables
            .iter()
            .max_by_key(|table| quad_statistics_score(table.components().inner()))
        else {
            return Ok(None);
        };

        // The transactional changeset already contains the pending changes of the log.
        let changeset = match self.transactional_changeset() {
            Some(changeset) => Some(Arc::clone(changeset)),
            None => {
                let range = DeltaStorageLogVersionRange::try_new(
                    quad_table.log_transaction_version(),
                    self.version,
                );
                match range {
                    Some(range) => Some(self.log.compute_changeset(state, range).await?),
                    None => None,
                }
            }
        };
        quad_table.quad_statistics(state, changeset.as_ref()).await
    }
}

#[async_trait]
impl QuadStorageSnapshot for DeltaQuadsStorageSnapshot {
    async fn planners(
        &self,
        _context: &RdfFusionContextView,
    ) -> Vec<Arc<dyn ExtensionPlanner + Send + Sync>> {
        let snapshot = self.clone();
        let planner = DeltaQuadsStoragePlanner::new(snapshot);
        vec![Arc::new(planner)]
    }

    async fn scan_quad_pattern(
        &self,
        pattern: &QuadPattern,
        projection: Option<Vec<usize>>,
        session_state: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>, StorageError> {
        let plan =
            Box::pin(self.plan_quad_pattern_scan(pattern, projection, session_state))
                .await?;
        Ok(plan)
    }

    async fn named_graphs(
        &self,
        state: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>, StorageError> {
        let range = DeltaStorageLogVersionRange::new_unchecked(0, self.version);
        let changeset = self
            .log
            .compute_changeset(state, range)
            .await
            .map_err(|e| StorageError::Other(Box::new(e)))?;

        let Some(named_graphs) = changeset
            .added_named_graphs(&crate::log::ChangesetContext::default(), state)
            .await?
        else {
            let fields = vec![Field::new(
                COL_GRAPH,
                self.encoding.term_type().clone(),
                true,
            )];
            return Ok(Arc::new(EmptyExec::new(Arc::new(Schema::new(fields)))));
        };

        Ok(named_graphs)
    }

    async fn statistics(
        &self,
        state: &SessionState,
    ) -> Result<Option<Arc<QuadStatistics>>, StorageError> {
        self.quad_statistics(state)
            .await
            .map_err(|e| StorageError::Other(Box::new(e)))
    }

    fn sort_orders(&self) -> Vec<Vec<QuadComponent>> {
        self.quad_tables
            .iter()
            .map(|table| table.components().inner().to_vec())
            .collect()
    }

    async fn len(&self, state: &SessionState) -> Result<usize, StorageError> {
        let mut builder = DeltaQuadsStorageScanPlanBuilder::new(
            state.clone(),
            QuadPattern::all_quads(),
            self.encoding.clone(),
        )
        .with_cache(self.cache.clone())
        .with_edge_page_cache(Some(Arc::clone(&self.edge_page_cache)))
        .with_best_quad_table(&self.quad_tables)
        .map_err(|e| StorageError::Other(Box::new(e)))?
        .with_changeset_for_log(&self.log, Some(self.version))
        .await
        .map_err(|e| StorageError::Other(Box::new(e)))?;

        if let Some(transactional) = &self.transactional_changeset {
            builder = builder.with_changeset(Arc::clone(transactional));
        }

        let scan_planning_result = builder
            .build()
            .await
            .map_err(|e| StorageError::Other(Box::new(e)))?;

        let physical_plan = scan_planning_result.scan;
        let count = count_rows(physical_plan, state.task_ctx())
            .await
            .map_err(|e| StorageError::Other(Box::new(e)))?;

        return Ok(count);

        async fn count_rows(
            plan: Arc<dyn ExecutionPlan>,
            task_ctx: Arc<TaskContext>,
        ) -> DFResult<usize> {
            let stats = StatisticsContext::new()
                .compute(plan.as_ref(), &StatisticsArgs::new())?;
            if let Precision::Exact(exact_count) = stats.num_rows {
                return Ok(exact_count);
            }

            let mut total_count = 0;
            let partition_count =
                plan.properties().output_partitioning().partition_count();

            for partition in 0..partition_count {
                let mut stream = plan.execute(partition, Arc::clone(&task_ctx))?;

                while let Some(batch_result) = stream.next().await {
                    let batch = batch_result?;
                    total_count += batch.num_rows();
                }
            }

            Ok(total_count)
        }
    }
}
