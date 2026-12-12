use crate::local_object_ids::redb::blocks::DEFAULT_TARGET_BLOCK_SIZE;
use crate::local_object_ids::redb::cache::RedbObjectIdCache;
use crate::local_object_ids::redb::dictionary::BlockStorageConfig;
use crate::local_object_ids::{
    LocalObjectIdError, ObjectIdClaimer, RedbLocalObjectIdDictionary,
};
use redb::Database;
use redb::backends::InMemoryBackend;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The name of the redb database file within the dictionary directory.
pub const DICTIONARY_DB_FILE: &str = "dictionary.redb";

/// The name of the term block file within the dictionary directory.
pub const TERMS_FILE: &str = "terms.dat";

/// The default size of redb's page cache.
///
/// This is enough to keep the internal levels of the B-trees of a dictionary with several hundred
/// million terms in memory. The leaves are read through the OS page cache.
pub const DEFAULT_REDB_CACHE_SIZE: usize = 128 * 1024 * 1024;

/// A builder for a [`RedbLocalObjectIdDictionary`].
pub struct LocalDictionaryBuilder {
    /// The storage backend to use.
    backend: Backend,
    /// The size of the term cache. If `None`, the cache will be disabled.
    cache_size: Option<usize>,
    /// The size of redb's page cache in bytes.
    redb_cache_size: usize,
    /// The target size of the uncompressed term blocks in bytes.
    target_block_size: usize,
    /// The object id claimer to use. If `None`, the claimer will be disabled.
    claimer: Option<Arc<dyn ObjectIdClaimer>>,
}

enum Backend {
    InMemory,
    OnDisk(PathBuf),
}

impl LocalDictionaryBuilder {
    /// Creates a new [`LocalDictionaryBuilder`] for a dictionary that is kept in memory.
    pub fn new_in_memory() -> Self {
        Self::new(Backend::InMemory)
    }

    /// Creates a new [`LocalDictionaryBuilder`] for a dictionary that is stored in the directory
    /// `path`. The directory contains the files [`DICTIONARY_DB_FILE`] and [`TERMS_FILE`] and is
    /// created if it does not exist.
    pub fn new_on_disk(path: impl AsRef<Path>) -> Self {
        Self::new(Backend::OnDisk(path.as_ref().to_path_buf()))
    }

    fn new(backend: Backend) -> Self {
        Self {
            backend,
            cache_size: None,
            redb_cache_size: DEFAULT_REDB_CACHE_SIZE,
            target_block_size: DEFAULT_TARGET_BLOCK_SIZE,
            claimer: None,
        }
    }

    /// Sets the number of entries of the in-memory term cache. If `None`, there is no cache.
    pub fn with_cache_size(mut self, cache_size: Option<usize>) -> Self {
        self.cache_size = cache_size;
        self
    }

    /// Sets the size of redb's page cache in bytes (default: [`DEFAULT_REDB_CACHE_SIZE`]).
    pub fn with_redb_cache_size(mut self, redb_cache_size: usize) -> Self {
        self.redb_cache_size = redb_cache_size;
        self
    }

    /// Sets the target size of the uncompressed term blocks in bytes (default:
    /// [`DEFAULT_TARGET_BLOCK_SIZE`]).
    ///
    /// Smaller blocks make decoding scattered ids cheaper, as every block that contains a
    /// requested id must be decompressed. Larger blocks compress better. Changing this only affects
    /// blocks that are written afterward.
    pub fn with_target_block_size(mut self, target_block_size: usize) -> Self {
        self.target_block_size = target_block_size.max(1);
        self
    }

    /// Sets the object id claimer for this builder.
    pub fn with_claimer(mut self, claimer: Option<Arc<dyn ObjectIdClaimer>>) -> Self {
        self.claimer = claimer;
        self
    }

    /// Creates the [`RedbLocalObjectIdDictionary`].
    pub fn finish(self) -> Result<RedbLocalObjectIdDictionary, LocalObjectIdError> {
        let storage_error =
            |e: &dyn std::fmt::Display| LocalObjectIdError::Storage(e.to_string());

        let mut builder = Database::builder();
        builder.set_cache_size(self.redb_cache_size);
        let (database, blocks) = match self.backend {
            Backend::InMemory => (
                builder
                    .create_with_backend(InMemoryBackend::new())
                    .map_err(|e| storage_error(&e))?,
                BlockStorageConfig::Memory,
            ),
            Backend::OnDisk(path) => {
                std::fs::create_dir_all(&path).map_err(|e| storage_error(&e))?;
                (
                    builder
                        .create(path.join(DICTIONARY_DB_FILE))
                        .map_err(|e| storage_error(&e))?,
                    BlockStorageConfig::File(path.join(TERMS_FILE)),
                )
            }
        };

        let cache = self.cache_size.map(RedbObjectIdCache::new);
        RedbLocalObjectIdDictionary::try_new(
            database,
            blocks,
            self.target_block_size,
            cache,
            self.claimer,
        )
    }
}
