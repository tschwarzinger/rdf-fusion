//! A wrapper around any [`QuadStorage`] that assigns versions to its snapshots and maintains the
//! indexes of extensions.
//!
//! This would be part of the core if `QuadStorageSnapshot` had a version. The wrapper only sees the
//! changes of its own process. A storage with multiple writers (e.g., Delta Lake) must provide the
//! version and the changes itself.

use crate::planner::{ExtensionScanPlanner, Sources};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::common::DataFusionError;
use datafusion::dataframe::DataFrame;
use datafusion::execution::{SendableRecordBatchStream, SessionState};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::physical_planner::ExtensionPlanner;
use rdf_fusion_common::{ActiveGraph, QuadPattern, StorageError};
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_encoding::object_id::ObjectIdDictionary;
use rdf_fusion_ext_sdk::index::IndexMaintainer;
use rdf_fusion_ext_sdk::object::storage_error;
use rdf_fusion_ext_sdk::scan_exec::ScanOptions;
use rdf_fusion_ext_sdk::storage::CommitValidator;
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_extensions::storage::{
    QuadStorage, QuadStorageSnapshot, QuadStorageTransaction,
};
use rdf_fusion_logical::quad_pattern::QuadPatternNode;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::RwLock;

type StorageResult<T> = Result<T, StorageError>;

/// The number of change sets that are kept for indexes that are behind.
const MAX_CHANGE_SETS: usize = 16;

/// When the indexes are updated.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Maintenance {
    /// A commit returns once the indexes are up to date. Queries in the meantime do not use them.
    #[default]
    AfterCommit,
    /// Only [`VersionedStorage::refresh`] updates the indexes.
    Manual,
}

/// The changes between `version - 1` and `version`.
#[derive(Clone, Debug)]
struct ChangeSet {
    version: u64,
    removed: Vec<RecordBatch>,
    inserted: Vec<RecordBatch>,
    /// Whether the change is only described by a full scan (e.g., `CLEAR GRAPH`).
    requires_rebuild: bool,
}

#[derive(Clone)]
pub struct VersionedStorage {
    inner: Arc<dyn QuadStorage>,
    shared: Arc<Shared>,
}

pub struct Shared {
    /// Held exclusively during a commit, such that a snapshot always matches its version.
    version: RwLock<u64>,
    changes: Mutex<VecDeque<ChangeSet>>,
    maintenance_lock: tokio::sync::Mutex<()>,
    pub indexes: Vec<(String, Arc<dyn IndexMaintainer>)>,
    pub sources: Sources,
    pub options: ScanOptions,
    pub maintenance: Maintenance,
    pub validators: Mutex<Vec<(String, Arc<dyn CommitValidator>)>>,
}

/// What happened to an index during a refresh.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefreshOutcome {
    UpToDate,
    Applied(usize),
    Rebuilt,
}

impl VersionedStorage {
    pub fn new(
        inner: Arc<dyn QuadStorage>,
        indexes: Vec<(String, Arc<dyn IndexMaintainer>)>,
        sources: Sources,
        options: ScanOptions,
        maintenance: Maintenance,
    ) -> Self {
        let shared = Shared {
            version: RwLock::new(0),
            changes: Mutex::new(VecDeque::new()),
            maintenance_lock: tokio::sync::Mutex::new(()),
            indexes,
            sources,
            options,
            maintenance,
            validators: Mutex::new(Vec::new()),
        };
        Self {
            inner,
            shared: Arc::new(shared),
        }
    }

    pub fn shared(&self) -> &Shared {
        &self.shared
    }

    async fn versioned_snapshot(&self) -> StorageResult<VersionedSnapshot> {
        let version = self.shared.version.read().await;
        Ok(VersionedSnapshot {
            inner: self.inner.snapshot().await?,
            version: *version,
            shared: Arc::clone(&self.shared),
        })
    }

    /// Updates all indexes to the current version.
    pub async fn refresh(
        &self,
        state: &SessionState,
    ) -> StorageResult<Vec<(String, RefreshOutcome)>> {
        let _guard = self.shared.maintenance_lock.lock().await;
        let mut outcomes = Vec::new();
        for (name, index) in &self.shared.indexes {
            let outcome = self.refresh_index(index.as_ref(), state).await?;
            outcomes.push((name.clone(), outcome));
        }
        Ok(outcomes)
    }

    async fn refresh_index(
        &self,
        index: &dyn IndexMaintainer,
        state: &SessionState,
    ) -> StorageResult<RefreshOutcome> {
        let current = *self.shared.version.read().await;
        let mut applied = 0;
        while let Some(version) = index.version() {
            if version >= current {
                return Ok(match applied {
                    0 => RefreshOutcome::UpToDate,
                    applied => RefreshOutcome::Applied(applied),
                });
            }
            let change = {
                let changes = self.shared.changes.lock().expect("Not poisoned");
                changes
                    .iter()
                    .find(|change| change.version == version + 1)
                    .filter(|change| !change.requires_rebuild)
                    .cloned()
            };
            let Some(change) = change else {
                break;
            };
            let schema = self.inner.encoding().quad_schema();
            let schema = schema.inner();
            let removed = stream(schema, change.removed);
            let inserted = stream(schema, change.inserted);
            let is_applied = index
                .apply(change.version, removed, inserted)
                .await
                .map_err(storage_error)?;
            if !is_applied {
                break;
            }
            applied += 1;
        }

        let snapshot = self.versioned_snapshot().await?;
        let pattern =
            QuadPatternNode::new_all_quads(self.inner.encoding(), ActiveGraph::AllGraphs);
        let plan = snapshot
            .scan_quad_pattern(pattern.quad_pattern(), None, state)
            .await?;
        let quads = execute_stream(plan, state.task_ctx()).map_err(storage_error)?;
        index
            .rebuild(snapshot.version, quads)
            .await
            .map_err(storage_error)?;
        Ok(RefreshOutcome::Rebuilt)
    }
}

fn stream(
    schema: &arrow::datatypes::SchemaRef,
    batches: Vec<RecordBatch>,
) -> SendableRecordBatchStream {
    let schema = batches
        .first()
        .map_or_else(|| Arc::clone(schema), |batch| batch.schema());
    let batches = futures::stream::iter(batches.into_iter().map(Ok));
    Box::pin(RecordBatchStreamAdapter::new(schema, batches))
}

#[async_trait]
impl QuadStorage for VersionedStorage {
    fn encoding(&self) -> QuadStorageEncoding {
        self.inner.encoding()
    }

    fn object_id_mapping(&self) -> Option<Arc<dyn ObjectIdDictionary>> {
        self.inner.object_id_mapping()
    }

    async fn snapshot(&self) -> StorageResult<Arc<dyn QuadStorageSnapshot>> {
        Ok(Arc::new(self.versioned_snapshot().await?))
    }

    async fn begin_transaction(
        &self,
        session: &SessionState,
    ) -> StorageResult<Box<dyn QuadStorageTransaction>> {
        Ok(Box::new(VersionedTransaction {
            inner: self.inner.begin_transaction(session).await?,
            storage: self.clone(),
            state: session.clone(),
            recorded: Mutex::new(ChangeSet {
                version: 0,
                removed: Vec::new(),
                inserted: Vec::new(),
                requires_rebuild: false,
            }),
        }))
    }

    async fn optimize(&self, state: &SessionState) -> StorageResult<()> {
        // Compaction does not change the quads and therefore not the version either.
        self.inner.optimize(state).await
    }

    async fn validate(&self, state: &SessionState) -> StorageResult<()> {
        self.inner.validate(state).await
    }
}

pub struct VersionedSnapshot {
    inner: Arc<dyn QuadStorageSnapshot>,
    version: u64,
    shared: Arc<Shared>,
}

#[async_trait]
impl QuadStorageSnapshot for VersionedSnapshot {
    async fn planners(
        &self,
        context: &RdfFusionContextView,
    ) -> Vec<Arc<dyn ExtensionPlanner + Send + Sync>> {
        let mut planners = self.inner.planners(context).await;
        planners.push(Arc::new(ExtensionScanPlanner {
            sources: Arc::clone(&self.shared.sources),
            version: self.version,
            options: self.shared.options,
        }));
        planners
    }

    async fn scan_quad_pattern(
        &self,
        pattern: &QuadPattern,
        projection: Option<Vec<usize>>,
        session_state: &SessionState,
    ) -> StorageResult<Arc<dyn ExecutionPlan>> {
        self.inner
            .scan_quad_pattern(pattern, projection, session_state)
            .await
    }

    async fn named_graphs(
        &self,
        state: &SessionState,
    ) -> StorageResult<Arc<dyn ExecutionPlan>> {
        self.inner.named_graphs(state).await
    }

    async fn len(&self, state: &SessionState) -> StorageResult<usize> {
        self.inner.len(state).await
    }
}

struct VersionedTransaction {
    inner: Box<dyn QuadStorageTransaction>,
    storage: VersionedStorage,
    state: SessionState,
    recorded: Mutex<ChangeSet>,
}

impl VersionedTransaction {
    fn records(&self) -> bool {
        let shared = &self.storage.shared;
        !shared.indexes.is_empty()
            || !shared.validators.lock().expect("Not poisoned").is_empty()
    }

    /// Materializes the quads, as they are required twice.
    async fn record(
        &self,
        quads: DataFrame,
        is_insert: bool,
    ) -> StorageResult<DataFrame> {
        if !self.records() {
            return Ok(quads);
        }
        let quads = quads.cache().await.map_err(storage_error)?;
        let batches = quads.clone().collect().await.map_err(storage_error)?;
        let mut recorded = self.recorded.lock().expect("Not poisoned");
        if is_insert {
            recorded.inserted.extend(batches);
        } else {
            // The indexes apply removals before insertions.
            if !recorded.inserted.is_empty() {
                recorded.requires_rebuild = true;
            }
            recorded.removed.extend(batches);
        }
        Ok(quads)
    }

    fn require_rebuild(&self) {
        self.recorded.lock().expect("Not poisoned").requires_rebuild = true;
    }
}

#[async_trait]
impl QuadStorageTransaction for VersionedTransaction {
    async fn snapshot(&self) -> StorageResult<Arc<dyn QuadStorageSnapshot>> {
        // The indexes do not contain uncommitted changes.
        Ok(Arc::new(VersionedSnapshot {
            inner: self.inner.snapshot().await?,
            version: u64::MAX,
            shared: Arc::clone(&self.storage.shared),
        }))
    }

    async fn insert(&self, quads: DataFrame) -> StorageResult<Option<usize>> {
        self.inner.insert(self.record(quads, true).await?).await
    }

    async fn remove(&self, quads: DataFrame) -> StorageResult<Option<bool>> {
        self.inner.remove(self.record(quads, false).await?).await
    }

    async fn create_named_graph(&self, graphs: DataFrame) -> StorageResult<Option<bool>> {
        self.inner.create_named_graph(graphs).await
    }

    async fn clear_graph(&self, graphs: DataFrame) -> StorageResult<()> {
        self.require_rebuild();
        self.inner.clear_graph(graphs).await
    }

    async fn drop_graph(&self, graphs: DataFrame) -> StorageResult<()> {
        self.require_rebuild();
        self.inner.drop_graph(graphs).await
    }

    async fn len(&self, state: &SessionState) -> StorageResult<usize> {
        self.inner.len(state).await
    }

    async fn commit(self: Box<Self>) -> StorageResult<()> {
        let Self {
            inner,
            storage,
            state,
            recorded,
        } = *self;
        let mut change = recorded.into_inner().expect("Not poisoned");

        let validators = storage
            .shared
            .validators
            .lock()
            .expect("Not poisoned")
            .clone();
        for (name, validator) in validators {
            let schema = storage.inner.encoding().quad_schema();
            let inserted = stream(schema.inner(), change.inserted.clone());
            validator
                .validate(inner.snapshot().await?, storage.inner.encoding(), inserted)
                .await
                .map_err(|error| {
                    storage_error(DataFusionError::Execution(format!(
                        "The transaction has been rejected by '{name}': {}",
                        error.strip_backtrace()
                    )))
                })?;
        }

        {
            let mut version = storage.shared.version.write().await;
            inner.commit().await?;
            *version += 1;
            change.version = *version;
            if !storage.shared.indexes.is_empty() {
                let mut changes = storage.shared.changes.lock().expect("Not poisoned");
                changes.push_back(change);
                if changes.len() > MAX_CHANGE_SETS {
                    changes.pop_front();
                }
            }
        }
        // The quads are committed, so an error of an index must not fail the transaction.
        if storage.shared.maintenance == Maintenance::AfterCommit
            && let Err(error) = storage.refresh(&state).await
        {
            tracing::warn!("The indexes could not be updated: {error}");
        }
        Ok(())
    }
}
