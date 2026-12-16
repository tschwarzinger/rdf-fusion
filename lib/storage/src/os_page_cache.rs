//! Reads local files and leaves caching to the page cache of the operating system.
//!
//! Reading through [`LocalFileSystem`] has a considerable overhead per request, as every request is
//! dispatched to Tokio's blocking thread pool (single ranges even twice). Caching the bytes in a
//! [`BlockCache`](crate::block_cache::BlockCache) avoids this overhead, but duplicates the data
//! that is already in the page cache.
//!
//! On Linux, the [`OsPageCacheObjectStore`] first tries to read the ranges on the current thread
//! with `RWF_NOWAIT`, which only succeeds if the data is in the page cache. Only if some data must
//! be fetched from the disk, the remaining reads are dispatched to the blocking thread pool.

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::common::runtime::SpawnedTask;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, RenameOptions, Result,
};
use std::fmt::{Display, Formatter};
use std::fs::File;
use std::io;
use std::mem::MaybeUninit;
use std::ops::Range;
use std::os::fd::AsRawFd;
use std::sync::Arc;

/// The size of the largest range in bytes that [`ObjectStore::get_opts`] reads into memory.
const MAX_BUFFERED_RANGE: u64 = 16 * 1024 * 1024;

/// An [`ObjectStore`] for `file://` URLs that reads ranges of files from the page cache of the
/// operating system, if possible. Everything else is delegated to [`LocalFileSystem`].
#[derive(Debug, Default)]
pub struct OsPageCacheObjectStore {
    inner: LocalFileSystem,
}

impl Display for OsPageCacheObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "OsPageCacheObjectStore({})", self.inner)
    }
}

impl OsPageCacheObjectStore {
    fn open(&self, location: &Path) -> Result<File> {
        let path = self.inner.path_to_filesystem(location)?;
        File::open(path).map_err(|e| match e.kind() {
            io::ErrorKind::NotFound => object_store::Error::NotFound {
                path: location.to_string(),
                source: Box::new(e),
            },
            _ => generic_error(e),
        })
    }
}

fn generic_error(source: io::Error) -> object_store::Error {
    object_store::Error::Generic {
        store: "OsPageCacheObjectStore",
        source: Box::new(source),
    }
}

#[async_trait]
impl ObjectStore for OsPageCacheObjectStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        // Only plain requests of a small range (e.g., `get_range`) are served here. In contrast to
        // this store, the local file system streams large ranges (e.g., of RDF files).
        let is_plain = options.if_match.is_none()
            && options.if_none_match.is_none()
            && options.if_modified_since.is_none()
            && options.if_unmodified_since.is_none()
            && options.version.is_none()
            && !options.head;
        let range = match &options.range {
            Some(GetRange::Bounded(range))
                if is_plain
                    && range.end.saturating_sub(range.start) <= MAX_BUFFERED_RANGE =>
            {
                range.clone()
            }
            _ => return self.inner.get_opts(location, options).await,
        };
        let file = self.open(location)?;
        let metadata = file.metadata().map_err(generic_error)?;
        // Invalid ranges are delegated for the error handling.
        if range.start >= range.end || range.end > metadata.len() {
            return self.inner.get_opts(location, options).await;
        }

        let meta = ObjectMeta {
            location: location.clone(),
            last_modified: metadata.modified().map_err(generic_error)?.into(),
            size: metadata.len(),
            e_tag: None,
            version: None,
        };
        let bytes = read_ranges(Arc::new(file), vec![range.clone()])
            .await
            .map_err(generic_error)?
            .remove(0);
        Ok(GetResult {
            payload: GetResultPayload::Stream(
                stream::once(async move { Ok(bytes) }).boxed(),
            ),
            attributes: Default::default(),
            range,
            meta,
        })
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>> {
        let file = Arc::new(self.open(location)?);
        read_ranges(file, ranges.to_vec())
            .await
            .map_err(generic_error)
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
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
    use object_store::ObjectStoreExt;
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

    #[tokio::test]
    async fn behaves_like_the_local_file_system() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data");
        File::create(&path)
            .unwrap()
            .write_all(b"0123456789")
            .unwrap();
        let location = Path::from_absolute_path(&path).unwrap();

        let store = OsPageCacheObjectStore::default();
        let local = LocalFileSystem::new();

        // The same data
        assert_eq!(store.get_range(&location, 2..5).await.unwrap(), "234");
        assert_eq!(
            store.get_ranges(&location, &[0..1, 8..10]).await.unwrap(),
            ["0", "89"]
        );
        let options = || GetOptions::new().with_range(Some(2..5));
        let actual = store.get_opts(&location, options()).await.unwrap();
        let expected = local.get_opts(&location, options()).await.unwrap();
        assert_eq!(actual.range, expected.range);
        assert_eq!(actual.meta.size, expected.meta.size);
        assert_eq!(actual.meta.last_modified, expected.meta.last_modified);

        // The same result for ranges that exceed the file
        assert_eq!(store.get_range(&location, 8..20).await.unwrap(), "89");
        assert!(store.get_range(&location, 20..30).await.is_err());

        // The same error for missing files
        let missing = Path::from("missing");
        assert!(matches!(
            store.get_range(&missing, 0..1).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            store.get_ranges(&missing, &[0..1, 2..3]).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
}
