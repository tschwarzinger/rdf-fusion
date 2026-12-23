//! Snapshot-scoped cache for decoded edge pages used during edge page refinement.

use datafusion::arrow::array::ArrayRef;
use object_store::path::Path;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Mutex;

/// Default maximum memory footprint of an [`EdgePageCache`] (64 MiB).
pub const DEFAULT_MAX_EDGE_PAGE_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Caches the rows that edge page refinement decodes from Parquet files, such that refining the
/// scans of multiple patterns that share their edge pages (e.g., the patterns of a star with a
/// constant subject) decodes these pages once.
///
/// The cache must only be shared by scans that see the same files (e.g., the scans of a
/// snapshot), as the decoded rows are identified by the file location. It is bounded by the
/// Arrow memory size of its cached arrays (see [`DEFAULT_MAX_EDGE_PAGE_CACHE_BYTES`]); once full,
/// further entries are not cached.
#[derive(Debug)]
pub struct EdgePageCache {
    max_bytes: usize,
    entries: Mutex<EdgePageCacheEntries>,
}

impl Default for EdgePageCache {
    fn default() -> Self {
        Self::with_max_bytes(DEFAULT_MAX_EDGE_PAGE_CACHE_BYTES)
    }
}

#[derive(Debug, Default)]
struct EdgePageCacheEntries {
    columns: HashMap<EdgePageCacheKey, Vec<ArrayRef>>,
    bytes: usize,
}

/// Identifies the decoded rows of a [`RowGroupEdges`](super::RowGroupEdges).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct EdgePageCacheKey {
    pub(super) location: Path,
    pub(super) row_group: usize,
    pub(super) columns: Vec<usize>,
    pub(super) rows: Vec<Range<usize>>,
}

impl EdgePageCache {
    /// Creates an empty cache bounded by [`DEFAULT_MAX_EDGE_PAGE_CACHE_BYTES`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty cache that retains at most `max_bytes` of Arrow array memory.
    pub fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            entries: Mutex::new(EdgePageCacheEntries::default()),
        }
    }

    /// Returns the configured maximum memory size in bytes.
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub(super) fn get(&self, key: &EdgePageCacheKey) -> Option<Vec<ArrayRef>> {
        let entries = self.entries.lock().ok()?;
        entries.columns.get(key).cloned()
    }

    pub(super) fn insert(&self, key: EdgePageCacheKey, columns: &[ArrayRef]) {
        let Ok(mut entries) = self.entries.lock() else {
            return;
        };
        if entries.columns.contains_key(&key) {
            return;
        }
        let entry_bytes = columns
            .iter()
            .map(|column| column.get_array_memory_size())
            .sum::<usize>();
        if entries.bytes.saturating_add(entry_bytes) > self.max_bytes {
            return;
        }
        entries.columns.insert(key, columns.to_vec());
        entries.bytes += entry_bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::UInt64Array;
    use std::sync::Arc;

    fn edge_page_cache_key(row_group: usize) -> EdgePageCacheKey {
        EdgePageCacheKey {
            location: Path::from("table.parquet"),
            row_group,
            columns: vec![1, 2],
            rows: vec![0..4, 8..12],
        }
    }

    #[test]
    fn edge_page_cache_returns_inserted_columns() {
        let cache = EdgePageCache::new();
        let columns: Vec<ArrayRef> = vec![Arc::new(UInt64Array::from(vec![1, 2, 3]))];
        assert!(cache.get(&edge_page_cache_key(0)).is_none());

        cache.insert(edge_page_cache_key(0), &columns);

        assert_eq!(cache.get(&edge_page_cache_key(0)), Some(columns));
        assert!(cache.get(&edge_page_cache_key(1)).is_none());
    }

    #[test]
    fn edge_page_cache_is_bounded_by_bytes() {
        let first: Vec<ArrayRef> = vec![Arc::new(UInt64Array::from(vec![0; 1024]))];
        let second: Vec<ArrayRef> = vec![Arc::new(UInt64Array::from(vec![1]))];
        let first_bytes = first[0].get_array_memory_size();
        let cache = EdgePageCache::with_max_bytes(first_bytes);

        cache.insert(edge_page_cache_key(0), &first);
        cache.insert(edge_page_cache_key(1), &second);

        assert!(cache.get(&edge_page_cache_key(0)).is_some());
        assert!(cache.get(&edge_page_cache_key(1)).is_none());
    }
}
