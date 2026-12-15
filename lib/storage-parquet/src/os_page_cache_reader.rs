//! Reads Parquet files on the local file system and leaves caching to the page cache of the
//! operating system.
//!
//! Reading through [`object_store::local::LocalFileSystem`] has a considerable overhead per
//! request: every request is dispatched to Tokio's blocking thread pool (single ranges even twice)
//! and opens the file again. Caching the bytes in a [`BlockCache`](rdf_fusion_storage::block_cache::BlockCache)
//! avoids this overhead, but duplicates the data that is already in the page cache.
//!
//! The [`OsPageCacheReader`] keeps the file open and reads the requested ranges directly. On
//! Linux, it first tries to read the ranges on the current thread with `RWF_NOWAIT`, which only
//! succeeds if the data is in the page cache. Only if some data must be fetched from the disk, the
//! remaining reads are dispatched to the blocking thread pool.

use bytes::Bytes;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::parquet::{
    ParquetFileMetrics, ParquetFileReaderFactory,
};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::errors::ParquetError;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_expr_common::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::metrics::Count;
use futures::FutureExt;
use futures::future::BoxFuture;
use object_store::local::LocalFileSystem;
use object_store::{ObjectMeta, ObjectStore};
use std::fs::File;
use std::io;
use std::mem::MaybeUninit;
use std::ops::Range;
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::sync::Arc;

/// A [`ParquetFileReaderFactory`] that creates [`OsPageCacheReader`]s for Parquet files on the
/// local file system.
///
/// The paths of the files are resolved like DataFusion's default store for `file://` URLs (i.e.,
/// [`LocalFileSystem::new`]).
#[derive(Debug)]
pub struct OsPageCacheReaderFactory {
    /// The store that is used for fetching the metadata on a cache miss.
    store: Arc<dyn ObjectStore>,
    metadata_cache: Arc<FileMetadataCache>,
    /// Resolves the object store paths to paths in the file system.
    file_system: LocalFileSystem,
    /// Additionally records the bytes read from the files (i.e., not the metadata).
    bytes_read: Option<Count>,
}

impl OsPageCacheReaderFactory {
    /// Creates a new [`OsPageCacheReaderFactory`]. The metadata is served from the
    /// `metadata_cache` or, on a cache miss, fetched from `store`.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        metadata_cache: Arc<FileMetadataCache>,
    ) -> Self {
        Self {
            store,
            metadata_cache,
            file_system: LocalFileSystem::new(),
            bytes_read: None,
        }
    }

    /// Additionally records the bytes read from the files in `bytes_read`. As the files are not
    /// read through the object store, a byte-counting store does not see these reads.
    pub fn with_bytes_read(mut self, bytes_read: Option<Count>) -> Self {
        self.bytes_read = bytes_read;
        self
    }
}

impl ParquetFileReaderFactory for OsPageCacheReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> DFResult<Box<dyn AsyncFileReader + Send>> {
        let object_meta = file.object_meta;
        let path = self
            .file_system
            .path_to_filesystem(&object_meta.location)
            .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;
        let file = File::open(&path).map_err(|e| {
            DataFusionError::IoError(io::Error::new(
                e.kind(),
                format!("Failed to open {}: {e}", path.display()),
            ))
        })?;
        let file_metrics = ParquetFileMetrics::new(
            partition_index,
            object_meta.location.as_ref(),
            metrics,
        );

        Ok(Box::new(OsPageCacheReader {
            store: Arc::clone(&self.store),
            metadata_cache: Arc::clone(&self.metadata_cache),
            metadata_size_hint,
            object_meta,
            path: Arc::new(path),
            file: Arc::new(file),
            file_metrics,
            bytes_read: self.bytes_read.clone(),
        }))
    }
}

/// An [`AsyncFileReader`] for a Parquet file on the local file system that relies on the page
/// cache of the operating system. See [`OsPageCacheReaderFactory`] for details.
///
/// The metadata is served from DataFusion's [`FileMetadataCache`], like in DataFusion's
/// `CachedParquetFileReaderFactory`.
pub struct OsPageCacheReader {
    store: Arc<dyn ObjectStore>,
    metadata_cache: Arc<FileMetadataCache>,
    metadata_size_hint: Option<usize>,
    object_meta: ObjectMeta,
    path: Arc<PathBuf>,
    file: Arc<File>,
    file_metrics: ParquetFileMetrics,
    bytes_read: Option<Count>,
}

impl AsyncFileReader for OsPageCacheReader {
    fn get_bytes(
        &mut self,
        range: Range<u64>,
    ) -> BoxFuture<'_, Result<Bytes, ParquetError>> {
        self.get_byte_ranges(vec![range])
            .map(|result| Ok(result?.pop().expect("One range requested")))
            .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, Result<Vec<Bytes>, ParquetError>> {
        let total = ranges
            .iter()
            .map(|r| r.end.saturating_sub(r.start))
            .sum::<u64>();
        self.file_metrics.bytes_scanned.add(total as usize);
        if let Some(bytes_read) = &self.bytes_read {
            bytes_read.add(total as usize);
        }

        let path = Arc::clone(&self.path);
        read_ranges(Arc::clone(&self.file), ranges)
            .map(move |result| {
                result.map_err(|e| {
                    ParquetError::External(Box::new(io::Error::new(
                        e.kind(),
                        format!("Failed to read {}: {e}", path.display()),
                    )))
                })
            })
            .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>, ParquetError>> {
        async move {
            DFParquetMetadata::new(self.store.as_ref(), &self.object_meta)
                .with_file_metadata_cache(Some(Arc::clone(&self.metadata_cache)))
                .with_metadata_size_hint(self.metadata_size_hint)
                .with_page_index_policy(options.map(|o| o.column_index_policy()))
                .fetch_metadata()
                .await
                .map_err(|e| {
                    ParquetError::General(format!(
                        "Failed to fetch metadata for file {}: {e}",
                        self.object_meta.location,
                    ))
                })
        }
        .boxed()
    }
}

impl Drop for OsPageCacheReader {
    fn drop(&mut self) {
        // Mirrors DataFusion's `ParquetFileReader`.
        self.file_metrics
            .scan_efficiency_ratio
            .add_part(self.file_metrics.bytes_scanned.value());
        self.file_metrics
            .scan_efficiency_ratio
            .set_total(self.object_meta.size as usize);
    }
}

/// Reads the `ranges` from `file`.
///
/// The ranges are first read on the current thread without blocking (i.e., from the page cache).
/// If this is not possible, the remaining reads are dispatched to the blocking thread pool.
fn read_ranges(
    file: Arc<File>,
    ranges: Vec<Range<u64>>,
) -> BoxFuture<'static, io::Result<Vec<Bytes>>> {
    let mut reads = RangeReads::new(ranges);
    match reads.read(&file, ReadMode::NoWait) {
        Ok(true) => return futures::future::ready(Ok(reads.into_bytes())).boxed(),
        Ok(false) => {}
        Err(e) => return futures::future::ready(Err(e)).boxed(),
    }

    async move {
        SpawnedTask::spawn_blocking(move || {
            reads.read(&file, ReadMode::Blocking)?;
            Ok(reads.into_bytes())
        })
        .join()
        .await
        .map_err(io::Error::other)?
    }
    .boxed()
}

/// Whether a read may block the current thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    /// Only reads data that is in the page cache.
    NoWait,
    /// Reads all data, fetching it from the disk if necessary.
    Blocking,
}

/// The progress of reading a list of ranges. Data that has already been read is kept if a read
/// would block, such that the reads can be continued on another thread.
struct RangeReads {
    /// The buffers of the ranges. Each buffer has the length of the data read so far.
    buffers: Vec<(Range<u64>, Vec<u8>)>,
}

impl RangeReads {
    fn new(ranges: Vec<Range<u64>>) -> Self {
        let buffers = ranges
            .into_iter()
            .map(|range| {
                let len = range.end.saturating_sub(range.start) as usize;
                (range, Vec::with_capacity(len))
            })
            .collect();
        Self { buffers }
    }

    /// Continues reading the ranges. Returns `false` if a read would block in
    /// [`ReadMode::NoWait`].
    fn read(&mut self, file: &File, mode: ReadMode) -> io::Result<bool> {
        for (range, buffer) in &mut self.buffers {
            let len = range.end.saturating_sub(range.start) as usize;
            while buffer.len() < len {
                let offset = range.start + buffer.len() as u64;
                let remaining = len - buffer.len();
                match pread(
                    file,
                    &mut buffer.spare_capacity_mut()[..remaining],
                    offset,
                    mode,
                ) {
                    Ok(0) => {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            format!("Range {range:?} exceeds the file size"),
                        ));
                    }
                    Ok(read) => {
                        // SAFETY: `pread` initialized the first `read` bytes of the spare capacity.
                        unsafe { buffer.set_len(buffer.len() + read) };
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(true)
    }

    fn into_bytes(self) -> Vec<Bytes> {
        self.buffers
            .into_iter()
            .map(|(_, buffer)| Bytes::from(buffer))
            .collect()
    }
}

/// Reads from `file` at `offset` into `buffer`, without changing the file position.
///
/// In [`ReadMode::NoWait`], returns an error of kind [`io::ErrorKind::WouldBlock`] if the data is
/// not in the page cache (or if non-blocking reads are not supported).
fn pread(
    file: &File,
    buffer: &mut [MaybeUninit<u8>],
    offset: u64,
    mode: ReadMode,
) -> io::Result<usize> {
    let offset = libc::off_t::try_from(offset)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "Offset too large"))?;

    #[cfg(target_os = "linux")]
    let result = {
        let flags = match mode {
            ReadMode::NoWait => libc::RWF_NOWAIT,
            ReadMode::Blocking => 0,
        };
        let iov = libc::iovec {
            iov_base: buffer.as_mut_ptr().cast(),
            iov_len: buffer.len(),
        };
        // SAFETY: The file descriptor is valid while `file` is borrowed and `iov` describes the
        // writable memory of `buffer`.
        unsafe { libc::preadv2(file.as_raw_fd(), &iov, 1, offset, flags) }
    };

    #[cfg(not(target_os = "linux"))]
    let result = {
        if mode == ReadMode::NoWait {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        // SAFETY: The file descriptor is valid while `file` is borrowed and the pointer and length
        // describe the writable memory of `buffer`.
        unsafe {
            libc::pread(
                file.as_raw_fd(),
                buffer.as_mut_ptr().cast(),
                buffer.len(),
                offset,
            )
        }
    };

    if result >= 0 {
        return Ok(result as usize);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        // Old kernels or file systems may not support `RWF_NOWAIT`. Then, the data is read on the
        // blocking thread pool.
        Some(libc::EOPNOTSUPP | libc::ENOSYS | libc::EINVAL)
            if mode == ReadMode::NoWait =>
        {
            Err(io::ErrorKind::WouldBlock.into())
        }
        _ => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn create_file(data: &[u8]) -> File {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(data).unwrap();
        file.sync_all().unwrap();
        file
    }

    #[tokio::test]
    async fn reads_ranges() {
        let data = (0..=255u8).cycle().take(100_000).collect::<Vec<_>>();
        let file = Arc::new(create_file(&data));

        let ranges = vec![0..0, 3..70, 99_000..100_000, 10..20, 0..100_000];
        let result = read_ranges(Arc::clone(&file), ranges.clone())
            .await
            .unwrap();
        for (range, bytes) in ranges.iter().zip(result) {
            assert_eq!(bytes, data[range.start as usize..range.end as usize]);
        }
    }

    #[test]
    fn continues_blocking_reads() {
        let data = (0..=255u8).collect::<Vec<_>>();
        let file = create_file(&data);

        let mut reads = RangeReads::new(vec![0..10, 20..30]);
        // Simulates a non-blocking read that only read a part of the data.
        reads.buffers[0].1.extend_from_slice(&data[0..5]);
        assert!(reads.read(&file, ReadMode::Blocking).unwrap());

        let result = reads.into_bytes();
        assert_eq!(result[0], data[0..10]);
        assert_eq!(result[1], data[20..30]);
    }

    #[tokio::test]
    async fn fails_on_range_beyond_end_of_file() {
        let file = Arc::new(create_file(&[1, 2, 3]));
        let error = read_ranges(file, vec![0..10, 0..1]).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }
}
