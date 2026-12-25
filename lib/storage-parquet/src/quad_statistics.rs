use crate::reader::ParquetMetadataFetcher;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::parquet::file::metadata::{KeyValue, PageIndexPolicy, ParquetMetaData};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStoreExt};
use rdf_fusion_common::QuadComponent;
use rdf_fusion_extensions::storage::statistics::{
    QUAD_STATISTICS_VERSION, QuadStatistics,
};
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::ops::Range;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::debug;

/// Metadata key in the Parquet file footer that references the serialized [`QuadStatistics`] in the
/// body of the file: `v<version>;offset=<offset>;length=<length>`.
pub const PARQUET_QUAD_STATISTICS_KEY: &str = "rdf_fusion.parquet.quad_statistics";

/// The maximum size of the serialized [`QuadStatistics`] of a single file.
pub const MAX_QUAD_STATISTICS_SIZE: usize = 256 * 1024;

/// Creates the footer entry for the statistics `bytes` that are stored at `offset`.
pub(crate) fn quad_statistics_entry(offset: u64, bytes: &[u8]) -> KeyValue {
    KeyValue::new(
        PARQUET_QUAD_STATISTICS_KEY.to_owned(),
        format!(
            "v{QUAD_STATISTICS_VERSION};offset={offset};length={}",
            bytes.len()
        ),
    )
}

/// Returns the byte range of the serialized [`QuadStatistics`] in a file. Returns [`None`] if the
/// file has no statistics, or if this version cannot read them.
pub fn quad_statistics_range(meta: &ParquetMetaData) -> Option<Range<u64>> {
    let entry = meta
        .file_metadata()
        .key_value_metadata()?
        .iter()
        .find(|entry| entry.key == PARQUET_QUAD_STATISTICS_KEY)?
        .value
        .as_deref()?;

    let mut parts = entry.split(';');
    let version = parts.next()?.strip_prefix('v')?.parse::<u8>().ok()?;
    if version != QUAD_STATISTICS_VERSION {
        return None;
    }
    let offset = parts.next()?.strip_prefix("offset=")?.parse::<u64>().ok()?;
    let length = parts.next()?.strip_prefix("length=")?.parse::<u64>().ok()?;
    (length <= MAX_QUAD_STATISTICS_SIZE as u64)
        .then(|| Some(offset..offset.checked_add(length)?))?
}

/// Reads the [`QuadStatistics`] of `file`.
///
/// Returns [`None`] if the file has no (readable) statistics.
pub async fn read_quad_statistics(
    fetcher: &ParquetMetadataFetcher,
    file: &ObjectMeta,
) -> DFResult<Option<QuadStatistics>> {
    let metadata = fetcher.fetch(file, PageIndexPolicy::Skip).await?;
    let Some(range) = quad_statistics_range(&metadata) else {
        return Ok(None);
    };
    if range.end > file.size {
        return Ok(None);
    }
    let bytes = fetcher.store().get_range(&file.location, range).await?;
    match QuadStatistics::from_bytes(&bytes) {
        Ok(statistics) => Ok(Some(statistics)),
        Err(error) => {
            debug!("Ignoring the statistics of {}: {error}", file.location);
            Ok(None)
        }
    }
}

/// Caches the [`QuadStatistics`] of the files of a quad table and the merged result.
///
/// Files are immutable. Therefore, only the statistics of new files are read if the files of the
/// quad table change.
#[derive(Default)]
pub struct QuadStatisticsCache {
    state: Mutex<CacheState>,
}

#[derive(Default)]
struct CacheState {
    /// The version of the quad table that the state belongs to.
    version: u64,
    files: HashMap<Path, Option<Arc<QuadStatistics>>>,
    merged: Option<Arc<QuadStatistics>>,
    is_loaded: bool,
}

impl Debug for QuadStatisticsCache {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuadStatisticsCache")
            .finish_non_exhaustive()
    }
}

impl QuadStatisticsCache {
    /// Returns the merged statistics of all `files`, which must not have common quads.
    ///
    /// Returns [`None`] if any file has no statistics, as the result would describe fewer quads.
    ///
    /// The `version` identifies the `files` and increases with each change. The cache only stores
    /// the latest version.
    pub async fn get(
        &self,
        fetcher: &ParquetMetadataFetcher,
        version: u64,
        files: &[ObjectMeta],
        max_concurrent_files: usize,
    ) -> DFResult<Option<Arc<QuadStatistics>>> {
        // Holding the lock ensures that concurrent queries do not read the same files.
        let mut state = self.state.lock().await;
        if state.is_loaded && state.version == version {
            return Ok(state.merged.clone());
        }

        let cached_files = &state.files;
        let statistics = futures::stream::iter(files.iter().cloned())
            .map(|file| async move {
                let statistics = match cached_files.get(&file.location) {
                    Some(statistics) => statistics.clone(),
                    None => read_quad_statistics(fetcher, &file).await?.map(Arc::new),
                };
                Ok::<_, DataFusionError>((file.location, statistics))
            })
            .buffered(max_concurrent_files)
            .try_collect::<HashMap<_, _>>()
            .await?;
        let merged = statistics
            .values()
            .map(Option::as_ref)
            .collect::<Option<Vec<_>>>()
            .map(|statistics| merge(&statistics));

        // Old snapshots do not replace the statistics of newer ones.
        if !state.is_loaded || state.version < version {
            *state = CacheState {
                version,
                files: statistics,
                merged: merged.clone(),
                is_loaded: true,
            };
        }
        Ok(merged)
    }
}

fn merge(statistics: &[&Arc<QuadStatistics>]) -> Arc<QuadStatistics> {
    if let [statistics] = statistics {
        return Arc::clone(statistics);
    }
    let mut merged = QuadStatistics::default();
    for statistics in statistics {
        merged.merge(statistics);
    }
    Arc::new(merged)
}

/// Returns how well a quad table with the given sort order is suited for collecting statistics.
///
/// If the quads are clustered by predicate and object, the counts of the most frequent objects are
/// exact, and each file has fewer predicates.
pub fn quad_statistics_score(sort_order: &[QuadComponent]) -> usize {
    let position = |component| sort_order.iter().position(|c| *c == component);
    let predicate = position(QuadComponent::Predicate);
    let object = position(QuadComponent::Object);
    let subject = position(QuadComponent::Subject);
    match (predicate, object, subject) {
        (Some(p), Some(o), Some(s)) if p < o && o < s => 2,
        (Some(p), Some(o), Some(s)) if p < o && p < s => 1,
        _ => 0,
    }
}
