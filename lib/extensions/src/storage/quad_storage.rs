use crate::storage::{QuadStorageSnapshot, QuadStorageTransaction};
use async_trait::async_trait;
use datafusion::execution::SessionState;
use rdf_fusion_common::StorageError;
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_encoding::object_id::ObjectIdDictionary;
use std::sync::Arc;

/// Controls how [`QuadStorage::optimize`] optimizes the underlying storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OptimizeMode {
    /// Automatically chooses an appropriate optimization strategy based on the current state of
    /// the storage (for example, updating derived structures and running incremental compaction
    /// when thresholds are reached).
    #[default]
    Auto,
    /// Performs a full optimization of the storage (for example, updating derived structures and
    /// compacting all files into a minimal set of well-packed files regardless of thresholds).
    Full,
}

#[async_trait]
pub trait QuadStorage: Send + Sync {
    /// Returns the quad storage encoding.
    fn encoding(&self) -> QuadStorageEncoding;

    /// Returns a reference to the used [ObjectIdDictionary].
    fn object_id_mapping(&self) -> Option<Arc<dyn ObjectIdDictionary>>;

    /// Returns a snapshot reflecting the current version of this storage.
    async fn snapshot(&self) -> Result<Arc<dyn QuadStorageSnapshot>, StorageError>;

    /// Starts a new transaction against the current version of this quad storage.
    async fn begin_transaction(
        &self,
        session: &SessionState,
    ) -> Result<Box<dyn QuadStorageTransaction>, StorageError>;

    /// Optimizes the storage (e.g., building indices and compacting files).
    async fn optimize(
        &self,
        state: &SessionState,
        mode: OptimizeMode,
    ) -> Result<(), StorageError>;

    /// Validates invariants in the store
    async fn validate(&self, state: &SessionState) -> Result<(), StorageError>;
}
