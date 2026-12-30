use crate::storage::{QuadStorageSnapshot, QuadStorageTransaction};
use async_trait::async_trait;
use datafusion::execution::SessionState;
use rdf_fusion_common::StorageError;
use rdf_fusion_encoding::QuadStorageEncoding;
use std::sync::Arc;

/// Static properties describing a [`QuadStorage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RdfStorageProperties {
    encoding: QuadStorageEncoding,
    read_only: bool,
}

impl RdfStorageProperties {
    /// Creates a new [`RdfStorageProperties`] with the given [`QuadStorageEncoding`].
    ///
    /// By default, the storage is writable (`read_only` is `false`).
    pub fn new(encoding: QuadStorageEncoding) -> Self {
        Self {
            encoding,
            read_only: false,
        }
    }

    /// Sets whether this storage is read-only and does not accept write transactions.
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Returns the quad storage encoding.
    pub fn encoding(&self) -> &QuadStorageEncoding {
        &self.encoding
    }

    /// Returns whether this storage is read-only and does not accept write transactions.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }
}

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
    /// Returns the properties of this quad storage.
    fn properties(&self) -> RdfStorageProperties;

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
