//! Delta Lake Deletion Vector serialization, deserialization, and cached fetching over
//! `object_store`.
//!
//! Implements the Delta Lake Deletion Vector binary format (RoaringBitmapArray64 portable format
//! inside a version-1 `.bin` file with big-endian length and CRC32 checksum, or inline Z85) and
//! caches decoded [`DeletionVector`]s in DataFusion's bounded [`FileMetadataCache`].

use crate::error::DeltaQuadsStorageError;
use chrono::DateTime;
use datafusion::common::HashMap;
use datafusion::execution::SessionState;
use datafusion::execution::cache::cache_manager::{
    CachedFileMetadataEntry, FileMetadata, FileMetadataCache,
};
use deltalake::kernel::{Add, DeletionVectorDescriptor, StorageType};
use deltalake::logstore::LogStore;
use futures::{StreamExt, TryStreamExt};
use md5::{Digest, Md5};
#[cfg(test)]
use object_store::PutPayload;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use rdf_fusion_storage_parquet::DeletionVector;
use roaring::RoaringTreemap;
use std::any::Any;
use std::fmt::Write as _;
use std::sync::Arc;
use uuid::Uuid;

/// Magic number identifying Delta Lake's portable 64-bit RoaringBitmapArray format.
const ROARING_BITMAP_ARRAY_MAGIC: u32 = 1_681_511_377;

/// Delta Lake deletion vector `.bin` file format version.
#[cfg(test)]
const DV_FILE_VERSION: u8 = 1;

/// Wrapper allowing [`DeletionVector`]s to live in DataFusion's bounded [`FileMetadataCache`]
/// with accurate memory accounting and LRU eviction.
struct CachedDeletionVector(DeletionVector);

impl FileMetadata for CachedDeletionVector {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn memory_size(&self) -> usize {
        size_of::<Self>() + self.0.treemap().serialized_size()
    }

    fn extra_info(&self) -> HashMap<String, String> {
        HashMap::from([("cardinality".to_string(), self.0.len().to_string())])
    }
}

/// Fetches Delta Lake [`DeletionVector`]s through DataFusion's [`FileMetadataCache`].
///
/// Delta Lake deletion vector descriptors reference immutable byte slices (either a UUID-named
/// `.bin` file slice or an inline Z85 payload), so cached entries never become stale and are
/// automatically evicted under LRU when `metadata_cache_limit` is reached.
pub(crate) struct DeletionVectorFetcher {
    table_store: Arc<dyn ObjectStore>,
    table_path: ObjectPath,
    metadata_cache: Arc<FileMetadataCache>,
}

impl DeletionVectorFetcher {
    /// Creates a new [`DeletionVectorFetcher`] for `log_store` backed by `state`'s
    /// [`FileMetadataCache`].
    pub(crate) fn new(state: &SessionState, log_store: &dyn LogStore) -> Self {
        Self {
            table_store: log_store.object_store(None),
            table_path: ObjectPath::from(log_store.config().location().path()),
            metadata_cache: state.runtime_env().cache_manager.get_file_metadata_cache(),
        }
    }

    /// Returns the decoded [`DeletionVector`] for `descriptor`, serving it from the session's
    /// [`FileMetadataCache`] on hit or reading from object storage and caching it on miss.
    pub(crate) async fn fetch(
        &self,
        descriptor: &DeletionVectorDescriptor,
    ) -> Result<DeletionVector, DeltaQuadsStorageError> {
        let key = self.cache_key(descriptor);
        let meta = ObjectMeta {
            location: key.clone(),
            last_modified: DateTime::UNIX_EPOCH,
            size: u64::try_from(descriptor.size_in_bytes).unwrap_or(0),
            e_tag: None,
            version: None,
        };

        if let Some(entry) = self.metadata_cache.get(&key)
            && entry.is_valid_for(&meta)
            && let Some(cached) = entry
                .file_metadata
                .as_any()
                .downcast_ref::<CachedDeletionVector>()
        {
            return Ok(cached.0.clone());
        }

        let dv = read_deletion_vector(self.table_store.as_ref(), descriptor).await?;
        let entry = CachedFileMetadataEntry::new(
            meta,
            Arc::new(CachedDeletionVector(dv.clone())),
        );
        self.metadata_cache.put(&key, entry);
        Ok(dv)
    }

    /// Concurrently warms the [`FileMetadataCache`] with deletion vectors for all `active_files`
    /// that have one. Already-cached descriptors are served without I/O.
    pub(crate) async fn warm(
        &self,
        active_files: &[Add],
        concurrency: usize,
    ) -> Result<(), DeltaQuadsStorageError> {
        let descriptors: Vec<DeletionVectorDescriptor> = active_files
            .iter()
            .filter_map(|add| add.deletion_vector.clone())
            .collect();
        if descriptors.is_empty() {
            return Ok(());
        }

        futures::stream::iter(descriptors)
            .map(|desc| async move { self.fetch(&desc).await })
            .buffered(concurrency.max(1))
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }

    /// Builds a collision-free, `ObjectPath`-safe cache key uniquely identifying `descriptor`
    /// within this Delta table.
    fn cache_key(&self, descriptor: &DeletionVectorDescriptor) -> ObjectPath {
        let mut hasher = Md5::new();
        let storage_tag = match descriptor.storage_type {
            StorageType::UuidRelativePath => b'u',
            StorageType::Inline => b'i',
            StorageType::AbsolutePath => b'p',
        };
        hasher.update([storage_tag]);
        hasher.update(descriptor.path_or_inline_dv.as_bytes());
        hasher.update([0u8]);
        hasher.update(descriptor.offset.unwrap_or(0).to_le_bytes());
        hasher.update(descriptor.size_in_bytes.to_le_bytes());
        hasher.update(descriptor.cardinality.to_le_bytes());

        let mut hex = String::with_capacity(32);
        for byte in hasher.finalize() {
            let _ = write!(hex, "{byte:02x}");
        }
        self.table_path.clone().join("__deletion_vector").join(hex)
    }
}

/// Reads a Delta Lake [`DeletionVectorDescriptor`] from `table_store` (rooted at the Delta table
/// directory) into a [`DeletionVector`].
pub(crate) async fn read_deletion_vector(
    table_store: &dyn ObjectStore,
    descriptor: &DeletionVectorDescriptor,
) -> Result<DeletionVector, DeltaQuadsStorageError> {
    let bitmap_bytes = match descriptor.storage_type {
        StorageType::Inline => {
            z85::decode(&descriptor.path_or_inline_dv).map_err(|e| {
                DeltaQuadsStorageError::Corruption(format!(
                    "Invalid inline Z85 deletion vector: {e}"
                ))
            })?
        }
        StorageType::UuidRelativePath => {
            let rel_path = decode_uuid_relative_path(&descriptor.path_or_inline_dv)?;
            read_dv_file_slice(
                table_store,
                &ObjectPath::from(rel_path),
                descriptor.offset,
                descriptor.size_in_bytes,
            )
            .await?
        }
        StorageType::AbsolutePath => {
            let path = ObjectPath::from(descriptor.path_or_inline_dv.as_str());
            read_dv_file_slice(
                table_store,
                &path,
                descriptor.offset,
                descriptor.size_in_bytes,
            )
            .await?
        }
    };

    let treemap = deserialize_roaring_bitmap_array(&bitmap_bytes)?;
    let expected_cardinality = u64::try_from(descriptor.cardinality).map_err(|_| {
        DeltaQuadsStorageError::Corruption(format!(
            "Negative deletion vector cardinality: {}",
            descriptor.cardinality
        ))
    })?;
    if treemap.len() != expected_cardinality {
        return Err(DeltaQuadsStorageError::Corruption(format!(
            "Deletion vector cardinality mismatch: descriptor={expected_cardinality}, bitmap={}",
            treemap.len()
        )));
    }
    Ok(DeletionVector::from_treemap(treemap))
}

/// Writes `treemap` (0-based row indices) as a new Delta Lake `.bin` deletion vector file in
/// `table_store` and returns its [`DeletionVectorDescriptor`].
///
/// Returns `Ok(None)` if `treemap` is empty.
#[cfg(test)]
pub(crate) async fn write_deletion_vector(
    table_store: &dyn ObjectStore,
    treemap: &RoaringTreemap,
) -> Result<Option<DeletionVectorDescriptor>, DeltaQuadsStorageError> {
    if treemap.is_empty() {
        return Ok(None);
    }

    let bitmap_bytes = serialize_roaring_bitmap_array(treemap)?;
    let size_in_bytes = i32::try_from(bitmap_bytes.len()).map_err(|_| {
        DeltaQuadsStorageError::Other(
            "Serialized deletion vector exceeds i32::MAX bytes".to_string(),
        )
    })?;
    let checksum = crc32fast::hash(&bitmap_bytes);

    let mut file_bytes = Vec::with_capacity(1 + 4 + bitmap_bytes.len() + 4);
    file_bytes.push(DV_FILE_VERSION);
    file_bytes.extend_from_slice(&(bitmap_bytes.len() as u32).to_be_bytes());
    file_bytes.extend_from_slice(&bitmap_bytes);
    file_bytes.extend_from_slice(&checksum.to_be_bytes());

    let uuid = Uuid::new_v4();
    let path_or_inline_dv = z85::encode(uuid.as_bytes());
    let file_name = format!("deletion_vector_{uuid}.bin");

    table_store
        .put(&ObjectPath::from(file_name), PutPayload::from(file_bytes))
        .await
        .map_err(|e| DeltaQuadsStorageError::Other(e.to_string()))?;

    Ok(Some(DeletionVectorDescriptor {
        storage_type: StorageType::UuidRelativePath,
        path_or_inline_dv,
        offset: Some(1),
        size_in_bytes,
        cardinality: treemap.len() as i64,
    }))
}

fn decode_uuid_relative_path(encoded: &str) -> Result<String, DeltaQuadsStorageError> {
    // Delta format: optional random prefix + 20-char Z85-encoded 16-byte UUID.
    if encoded.len() < 20 {
        return Err(DeltaQuadsStorageError::Corruption(format!(
            "Invalid UUID relative path in deletion vector: '{encoded}'"
        )));
    }
    let split_at = encoded.len() - 20;
    let (prefix, z85_uuid) = encoded.split_at(split_at);
    let uuid_bytes = z85::decode(z85_uuid).map_err(|e| {
        DeltaQuadsStorageError::Corruption(format!(
            "Failed to Z85-decode deletion vector UUID '{z85_uuid}': {e}"
        ))
    })?;
    let uuid = Uuid::from_slice(&uuid_bytes).map_err(|e| {
        DeltaQuadsStorageError::Corruption(format!(
            "Invalid deletion vector UUID bytes: {e}"
        ))
    })?;

    if prefix.is_empty() {
        Ok(format!("deletion_vector_{uuid}.bin"))
    } else {
        Ok(format!("{prefix}/deletion_vector_{uuid}.bin"))
    }
}

async fn read_dv_file_slice(
    table_store: &dyn ObjectStore,
    path: &ObjectPath,
    offset: Option<i32>,
    size_in_bytes: i32,
) -> Result<Vec<u8>, DeltaQuadsStorageError> {
    let offset = usize::try_from(offset.unwrap_or(1)).map_err(|_| {
        DeltaQuadsStorageError::Corruption(format!(
            "Negative deletion vector offset: {offset:?}"
        ))
    })?;
    let size = usize::try_from(size_in_bytes).map_err(|_| {
        DeltaQuadsStorageError::Corruption(format!(
            "Negative deletion vector size: {size_in_bytes}"
        ))
    })?;

    // Each DV entry in a `.bin` file is: [data_size: u32 BE][bitmap_bytes: size][crc32: u32 BE].
    let range = (offset as u64)..((offset + 4 + size + 4) as u64);
    let bytes = table_store
        .get_range(path, range)
        .await
        .map_err(|e| DeltaQuadsStorageError::Other(e.to_string()))?;

    if bytes.len() != 4 + size + 4 {
        return Err(DeltaQuadsStorageError::Corruption(format!(
            "Truncated deletion vector file '{path}': expected {} bytes, got {}",
            4 + size + 4,
            bytes.len()
        )));
    }

    let stored_size = u32::from_be_bytes(bytes[0..4].try_into().unwrap()) as usize;
    if stored_size != size {
        return Err(DeltaQuadsStorageError::Corruption(format!(
            "Deletion vector size mismatch in '{path}': header={stored_size}, descriptor={size}"
        )));
    }

    let data = &bytes[4..(4 + size)];
    let stored_crc = u32::from_be_bytes(bytes[(4 + size)..].try_into().unwrap());
    let actual_crc = crc32fast::hash(data);
    if stored_crc != actual_crc {
        return Err(DeltaQuadsStorageError::Corruption(format!(
            "Deletion vector CRC mismatch in '{path}': expected {stored_crc:#x}, got {actual_crc:#x}"
        )));
    }

    Ok(data.to_vec())
}

#[cfg(test)]
fn serialize_roaring_bitmap_array(
    treemap: &RoaringTreemap,
) -> Result<Vec<u8>, DeltaQuadsStorageError> {
    let mut out = Vec::with_capacity(4 + treemap.serialized_size());
    out.extend_from_slice(&ROARING_BITMAP_ARRAY_MAGIC.to_le_bytes());
    treemap
        .serialize_into(&mut out)
        .map_err(|e| DeltaQuadsStorageError::Other(e.to_string()))?;
    Ok(out)
}

fn deserialize_roaring_bitmap_array(
    bytes: &[u8],
) -> Result<RoaringTreemap, DeltaQuadsStorageError> {
    if bytes.len() < 4 {
        return Err(DeltaQuadsStorageError::Corruption(format!(
            "Deletion vector too short ({} bytes)",
            bytes.len()
        )));
    }

    let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    if magic != ROARING_BITMAP_ARRAY_MAGIC {
        return Err(DeltaQuadsStorageError::Corruption(format!(
            "Unsupported deletion vector magic number: {magic}"
        )));
    }

    RoaringTreemap::deserialize_from(&bytes[4..]).map_err(|e| {
        DeltaQuadsStorageError::Corruption(format!(
            "Failed to deserialize RoaringBitmapArray in deletion vector: {e}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;
    use deltalake::logstore::{IORuntime, StorageConfig, logstore_with};
    use object_store::memory::InMemory;
    use tokio::runtime::Handle;
    use url::Url;

    #[tokio::test]
    async fn roundtrips_small_and_large_deletion_vectors() {
        let store = InMemory::new();

        // Empty input produces None.
        assert!(
            write_deletion_vector(&store, &RoaringTreemap::new())
                .await
                .unwrap()
                .is_none()
        );

        // Single row + high-32-bit row index (tests 64-bit RoaringTreemap).
        let indices = vec![0, 42, 10_000, (1u64 << 32) + 7];
        let treemap: RoaringTreemap = indices.iter().copied().collect();
        let desc = write_deletion_vector(&store, &treemap)
            .await
            .unwrap()
            .expect("non-empty DV");
        assert_eq!(desc.cardinality, 4);
        assert_eq!(desc.storage_type, StorageType::UuidRelativePath);

        let loaded = read_deletion_vector(&store, &desc).await.unwrap();
        assert_eq!(loaded.iter().collect::<Vec<_>>(), indices);
    }

    #[tokio::test]
    async fn fetcher_caches_deletion_vectors_in_file_metadata_cache() {
        let store = Arc::new(InMemory::new());
        let url = Url::parse("memory:///table/").unwrap();
        let log_store = logstore_with(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &url,
            StorageConfig::default().with_io_runtime(IORuntime::RT(Handle::current())),
        )
        .unwrap();

        let treemap = RoaringTreemap::from_iter([1u64, 5, 42]);
        let desc = write_deletion_vector(log_store.object_store(None).as_ref(), &treemap)
            .await
            .unwrap()
            .unwrap();

        let ctx = SessionContext::new();
        let state = ctx.state();
        let cache = state.runtime_env().cache_manager.get_file_metadata_cache();
        assert!(cache.is_empty());

        let fetcher = DeletionVectorFetcher::new(&state, log_store.as_ref());
        let dv1 = fetcher.fetch(&desc).await.unwrap();
        assert_eq!(dv1.iter().collect::<Vec<_>>(), vec![1, 5, 42]);
        assert_eq!(cache.len(), 1);

        // Delete the underlying `.bin` file to prove the second fetch comes from cache.
        let rel_path = decode_uuid_relative_path(&desc.path_or_inline_dv).unwrap();
        log_store
            .object_store(None)
            .delete(&ObjectPath::from(rel_path))
            .await
            .unwrap();

        let dv2 = fetcher.fetch(&desc).await.unwrap();
        assert_eq!(dv2, dv1);
    }
}
