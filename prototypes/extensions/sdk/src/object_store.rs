//! Object stores in both directions: the host can use the store of an extension (e.g., one that
//! encrypts files) and an extension can use the stores of the host.
//!
//! Only the operations that RDF Fusion uses are forwarded. Attributes and HTTP extensions are lost.

use crate::data::FfiOption;
use crate::ffi_object;
use crate::object::{FfiResult, FromPanic, current_runtime, export_future};
use async_ffi::{ContextExt, FfiFuture};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::DateTime;
use datafusion::common::DataFusionError;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyMode, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, UpdateVersion, UploadPart,
};
use rdf_fusion_common::DFResult;
use stabby::string::String as SString;
use stabby::vec::Vec as SVec;
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::sync::Mutex as AsyncMutex;

/// A reference-counted buffer. The data is not copied.
#[repr(C)]
pub struct FfiBytes {
    ptr: *const u8,
    len: usize,
    owner: *mut std::ffi::c_void,
    release: unsafe extern "C" fn(*mut std::ffi::c_void),
}

unsafe impl Send for FfiBytes {}
unsafe impl Sync for FfiBytes {}

impl From<Bytes> for FfiBytes {
    fn from(bytes: Bytes) -> Self {
        unsafe extern "C" fn release(owner: *mut std::ffi::c_void) {
            drop(unsafe { Box::from_raw(owner.cast::<Bytes>()) });
        }
        let owner = Box::new(bytes);
        Self {
            ptr: owner.as_ptr(),
            len: owner.len(),
            owner: Box::into_raw(owner).cast(),
            release,
        }
    }
}

impl Drop for FfiBytes {
    fn drop(&mut self) {
        unsafe { (self.release)(self.owner) }
    }
}

impl AsRef<[u8]> for FfiBytes {
    fn as_ref(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl From<FfiBytes> for Bytes {
    fn from(bytes: FfiBytes) -> Self {
        Bytes::from_owner(bytes)
    }
}

/// Retains the kinds of errors that callers handle: Delta Lake relies on `AlreadyExists` for commits.
#[repr(C, u8)]
pub enum FfiStoreResult<T> {
    Ok(T),
    /// The code is one of 0 (other), 1 (not found), 2 (already exists), 3 (precondition), 4 (not
    /// modified), and 5 (not implemented).
    Err(u32, SString),
}

impl<T> FromPanic for FfiStoreResult<T> {
    fn from_panic(message: String) -> Self {
        Self::Err(0, message.as_str().into())
    }
}

impl<T> From<object_store::Result<T>> for FfiStoreResult<T> {
    fn from(result: object_store::Result<T>) -> Self {
        use object_store::Error;
        match result {
            Ok(value) => Self::Ok(value),
            Err(error) => {
                let code = match error {
                    Error::NotFound { .. } => 1,
                    Error::AlreadyExists { .. } => 2,
                    Error::Precondition { .. } => 3,
                    Error::NotModified { .. } => 4,
                    Error::NotImplemented { .. } | Error::NotSupported { .. } => 5,
                    _ => 0,
                };
                Self::Err(code, error.to_string().as_str().into())
            }
        }
    }
}

impl<T> FfiStoreResult<T> {
    fn into_result(self, path: &str) -> object_store::Result<T> {
        use object_store::Error;
        let (code, message) = match self {
            Self::Ok(value) => return Ok(value),
            Self::Err(code, message) => (code, message.to_string()),
        };
        let path = path.to_owned();
        let source = message.clone().into();
        Err(match code {
            1 => Error::NotFound { path, source },
            2 => Error::AlreadyExists { path, source },
            3 => Error::Precondition { path, source },
            4 => Error::NotModified { path, source },
            5 => Error::NotSupported { source },
            _ => Error::Generic {
                store: "extension",
                source,
            },
        })
    }
}

type StoreFuture<T> = FfiFuture<FfiResult<FfiStoreResult<T>>>;

/// The outer result contains panics.
fn export_store<T: Send + 'static>(
    future: impl Future<Output = object_store::Result<T>> + Send + 'static,
) -> StoreFuture<T> {
    export_future(async move { Ok(future.await.into()) })
}

async fn import_store<T>(future: StoreFuture<T>, path: &str) -> object_store::Result<T> {
    match future.await.into_result() {
        Ok(result) => result.into_result(path),
        Err(error) => Err(object_store::Error::Generic {
            store: "extension",
            source: Box::new(error),
        }),
    }
}

#[repr(C)]
pub struct FfiMeta {
    location: SString,
    last_modified_micros: i64,
    size: u64,
    e_tag: FfiOption<SString>,
    version: FfiOption<SString>,
}

fn export_string(value: Option<&String>) -> FfiOption<SString> {
    value.map(|value| SString::from(value.as_str())).into()
}

fn import_string(value: FfiOption<SString>) -> Option<String> {
    Option::<SString>::from(value).map(|value| value.to_string())
}

impl From<&ObjectMeta> for FfiMeta {
    fn from(meta: &ObjectMeta) -> Self {
        Self {
            location: meta.location.as_ref().into(),
            last_modified_micros: meta.last_modified.timestamp_micros(),
            size: meta.size,
            e_tag: export_string(meta.e_tag.as_ref()),
            version: export_string(meta.version.as_ref()),
        }
    }
}

impl From<FfiMeta> for ObjectMeta {
    fn from(meta: FfiMeta) -> Self {
        Self {
            location: Path::from(meta.location.as_ref() as &str),
            last_modified: DateTime::from_timestamp_micros(meta.last_modified_micros)
                .unwrap_or_default(),
            size: meta.size,
            e_tag: import_string(meta.e_tag),
            version: import_string(meta.version),
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FfiRange {
    start: u64,
    end: u64,
}

/// The conditions of a request are not forwarded except for the ones on the entity tag.
#[repr(C)]
pub struct FfiGetOptions {
    /// 0: everything, 1: `start..end`, 2: `start..`, 3: the last `end` bytes.
    range_kind: u32,
    range: FfiRange,
    if_match: FfiOption<SString>,
    if_none_match: FfiOption<SString>,
    version: FfiOption<SString>,
    head: bool,
}

impl From<&GetOptions> for FfiGetOptions {
    fn from(options: &GetOptions) -> Self {
        let (range_kind, start, end) = match &options.range {
            None => (0, 0, 0),
            Some(GetRange::Bounded(range)) => (1, range.start, range.end),
            Some(GetRange::Offset(start)) => (2, *start, 0),
            Some(GetRange::Suffix(end)) => (3, 0, *end),
        };
        Self {
            range_kind,
            range: FfiRange { start, end },
            if_match: export_string(options.if_match.as_ref()),
            if_none_match: export_string(options.if_none_match.as_ref()),
            version: export_string(options.version.as_ref()),
            head: options.head,
        }
    }
}

impl From<FfiGetOptions> for GetOptions {
    fn from(options: FfiGetOptions) -> Self {
        let FfiRange { start, end } = options.range;
        GetOptions {
            range: match options.range_kind {
                1 => Some(GetRange::Bounded(start..end)),
                2 => Some(GetRange::Offset(start)),
                3 => Some(GetRange::Suffix(end)),
                _ => None,
            },
            if_match: import_string(options.if_match),
            if_none_match: import_string(options.if_none_match),
            version: import_string(options.version),
            head: options.head,
            ..Default::default()
        }
    }
}

#[repr(C)]
pub struct FfiGetResult {
    meta: FfiMeta,
    range: FfiRange,
    stream: FfiByteStream,
}

type SharedStream<T> = Arc<(
    Mutex<BoxStream<'static, object_store::Result<T>>>,
    tokio::runtime::Handle,
)>;

fn share<T>(stream: BoxStream<'static, object_store::Result<T>>) -> SharedStream<T> {
    Arc::new((Mutex::new(stream), current_runtime()))
}

#[repr(C, u8)]
pub enum FfiItem<T> {
    Pending,
    End,
    Item(FfiStoreResult<T>),
}

impl<T> FromPanic for FfiItem<T> {
    fn from_panic(message: String) -> Self {
        FfiItem::Item(FfiStoreResult::from_panic(message))
    }
}

fn poll_shared<T, U>(
    stream: &SharedStream<T>,
    context: &mut async_ffi::FfiContext,
    convert: impl Fn(T) -> U,
) -> FfiItem<U> {
    let _guard = stream.1.enter();
    let mut stream = stream.0.lock().expect("The stream panicked before");
    context.with_context(|context| match stream.poll_next_unpin(context) {
        Poll::Pending => FfiItem::Pending,
        Poll::Ready(None) => FfiItem::End,
        Poll::Ready(Some(item)) => FfiItem::Item(item.map(&convert).into()),
    })
}

ffi_object! {
    FfiByteStream for SharedStream<Bytes> {
        fn poll(this, context: &mut async_ffi::FfiContext) -> FfiItem<FfiBytes> {
            poll_shared(this, context, FfiBytes::from)
        }
    }
}

ffi_object! {
    FfiMetaStream for SharedStream<ObjectMeta> {
        fn poll(this, context: &mut async_ffi::FfiContext) -> FfiItem<FfiMeta> {
            poll_shared(this, context, |meta| FfiMeta::from(&meta))
        }
    }
}

macro_rules! imported_stream {
    ($name:ident, $ffi:ident, $item:ty) => {
        struct $name($ffi, bool);

        impl Stream for $name {
            type Item = object_store::Result<$item>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                if self.1 {
                    return Poll::Ready(None);
                }
                let item =
                    cx.with_ffi_context(|cx| unsafe { (self.0.poll)(&self.0, cx) });
                match item {
                    FfiItem::Pending => Poll::Pending,
                    FfiItem::End => {
                        self.1 = true;
                        Poll::Ready(None)
                    }
                    FfiItem::Item(item) => {
                        Poll::Ready(Some(item.into_result("").map(<$item>::from)))
                    }
                }
            }
        }
    };
}

imported_stream!(ImportedByteStream, FfiByteStream, Bytes);
imported_stream!(ImportedMetaStream, FfiMetaStream, ObjectMeta);

#[repr(C)]
pub struct FfiPutOptions {
    /// 0: overwrite, 1: create, 2: update.
    mode: u32,
    e_tag: FfiOption<SString>,
    version: FfiOption<SString>,
}

#[repr(C)]
pub struct FfiPutResult {
    e_tag: FfiOption<SString>,
    version: FfiOption<SString>,
}

impl From<PutResult> for FfiPutResult {
    fn from(result: PutResult) -> Self {
        Self {
            e_tag: export_string(result.e_tag.as_ref()),
            version: export_string(result.version.as_ref()),
        }
    }
}

impl From<FfiPutResult> for PutResult {
    fn from(result: FfiPutResult) -> Self {
        Self {
            e_tag: import_string(result.e_tag),
            version: import_string(result.version),
        }
    }
}

#[repr(C)]
pub struct FfiListResult {
    prefixes: SVec<SString>,
    objects: SVec<FfiMeta>,
}

type SharedUpload = Arc<AsyncMutex<Box<dyn MultipartUpload>>>;

ffi_object! {
    FfiUpload for SharedUpload {
        /// Starts to upload a part. The order of the calls defines the order of the parts.
        fn put_part(this, data: FfiBytes) -> StoreFuture<()> {
            // The part must be created synchronously to retain the order.
            match this.try_lock() {
                Ok(mut upload) => {
                    let _guard = current_runtime().enter();
                    let part: UploadPart = upload.put_part(Bytes::from(data).into());
                    export_store(part)
                }
                Err(_) => FfiFuture::from_panic("The upload is busy".to_owned()),
            }
        }
        fn complete(this) -> StoreFuture<FfiPutResult> {
            let this = Arc::clone(this);
            export_store(async move { Ok(this.lock().await.complete().await?.into()) })
        }
        fn abort(this) -> StoreFuture<()> {
            let this = Arc::clone(this);
            export_store(async move { this.lock().await.abort().await })
        }
    }
}

#[derive(Debug)]
struct ForeignUpload(FfiUpload);

#[async_trait]
impl MultipartUpload for ForeignUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let future = unsafe { (self.0.put_part)(&self.0, Bytes::from(data).into()) };
        Box::pin(import_store(future, ""))
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let future = unsafe { (self.0.complete)(&self.0) };
        Ok(import_store(future, "").await?.into())
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        let future = unsafe { (self.0.abort)(&self.0) };
        import_store(future, "").await
    }
}

fn path(value: &SString) -> Path {
    Path::from(value.as_ref() as &str)
}

ffi_object! {
    FfiObjectStore for Arc<dyn ObjectStore> {
        fn name(this) -> FfiResult<SString> {
            FfiResult::Ok(this.to_string().as_str().into())
        }
        fn get(this, location: SString, options: FfiGetOptions) -> StoreFuture<FfiGetResult> {
            let this = Arc::clone(this);
            export_store(async move {
                let result = this.get_opts(&path(&location), options.into()).await?;
                Ok(FfiGetResult {
                    meta: FfiMeta::from(&result.meta),
                    range: FfiRange { start: result.range.start, end: result.range.end },
                    stream: FfiByteStream::new(share(result.into_stream())),
                })
            })
        }
        /// Reads multiple ranges at once, such that the store can coalesce them.
        fn get_ranges(
            this,
            location: SString,
            ranges: SVec<FfiRange>,
        ) -> StoreFuture<SVec<FfiBytes>> {
            let this = Arc::clone(this);
            export_store(async move {
                let ranges = ranges
                    .iter()
                    .map(|range| range.start..range.end)
                    .collect::<Vec<_>>();
                let bytes = this.get_ranges(&path(&location), &ranges).await?;
                Ok(bytes.into_iter().map(FfiBytes::from).collect())
            })
        }
        fn put(
            this,
            location: SString,
            data: FfiBytes,
            options: FfiPutOptions,
        ) -> StoreFuture<FfiPutResult> {
            let this = Arc::clone(this);
            export_store(async move {
                let mode = match options.mode {
                    0 => PutMode::Overwrite,
                    1 => PutMode::Create,
                    _ => PutMode::Update(UpdateVersion {
                        e_tag: import_string(options.e_tag),
                        version: import_string(options.version),
                    }),
                };
                let options = PutOptions { mode, ..Default::default() };
                let payload = Bytes::from(data).into();
                Ok(this.put_opts(&path(&location), payload, options).await?.into())
            })
        }
        fn put_multipart(this, location: SString) -> StoreFuture<FfiUpload> {
            let this = Arc::clone(this);
            export_store(async move {
                let upload = this.put_multipart(&path(&location)).await?;
                Ok(FfiUpload::new(Arc::new(AsyncMutex::new(upload))))
            })
        }
        fn delete(this, location: SString) -> StoreFuture<()> {
            let this = Arc::clone(this);
            export_store(async move { this.delete(&path(&location)).await })
        }
        fn list(this, prefix: FfiOption<SString>) -> FfiResult<FfiMetaStream> {
            let prefix = Option::<SString>::from(prefix).map(|prefix| path(&prefix));
            let _guard = current_runtime().enter();
            FfiResult::Ok(FfiMetaStream::new(share(this.list(prefix.as_ref()))))
        }
        fn list_with_delimiter(
            this,
            prefix: FfiOption<SString>,
        ) -> StoreFuture<FfiListResult> {
            let this = Arc::clone(this);
            export_store(async move {
                let prefix = Option::<SString>::from(prefix).map(|prefix| path(&prefix));
                let result = this.list_with_delimiter(prefix.as_ref()).await?;
                Ok(FfiListResult {
                    prefixes: result
                        .common_prefixes
                        .iter()
                        .map(|prefix| SString::from(prefix.as_ref()))
                        .collect(),
                    objects: result.objects.iter().map(FfiMeta::from).collect(),
                })
            })
        }
        fn copy(
            this,
            from: SString,
            to: SString,
            if_not_exists: bool,
        ) -> StoreFuture<()> {
            let this = Arc::clone(this);
            export_store(async move {
                let mode = match if_not_exists {
                    true => CopyMode::Create,
                    false => CopyMode::Overwrite,
                };
                let options = CopyOptions::new().with_mode(mode);
                this.copy_opts(&path(&from), &path(&to), options).await
            })
        }
    }
}

/// An object store of another library.
#[derive(Clone, Debug)]
pub struct ForeignObjectStore(pub FfiObjectStore);

impl std::fmt::Display for ForeignObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = unsafe { (self.0.name)(&self.0) }.into_result();
        let name = name.map(|name| name.to_string()).unwrap_or_default();
        write!(f, "ForeignObjectStore({name})")
    }
}

#[async_trait]
impl ObjectStore for ForeignObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let (mode, version) = match options.mode {
            PutMode::Overwrite => (0, None),
            PutMode::Create => (1, None),
            PutMode::Update(version) => (2, Some(version)),
        };
        let (e_tag, version) = version
            .map(|version| (version.e_tag, version.version))
            .unwrap_or_default();
        let options = FfiPutOptions {
            mode,
            e_tag: export_string(e_tag.as_ref()),
            version: export_string(version.as_ref()),
        };
        let data = Bytes::from(payload).into();
        let future =
            unsafe { (self.0.put)(&self.0, location.as_ref().into(), data, options) };
        Ok(import_store(future, location.as_ref()).await?.into())
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let future = unsafe { (self.0.put_multipart)(&self.0, location.as_ref().into()) };
        let upload = import_store(future, location.as_ref()).await?;
        Ok(Box::new(ForeignUpload(upload)))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let options = FfiGetOptions::from(&options);
        let future = unsafe { (self.0.get)(&self.0, location.as_ref().into(), options) };
        let result = import_store(future, location.as_ref()).await?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(
                ImportedByteStream(result.stream, false).boxed(),
            ),
            meta: result.meta.into(),
            range: result.range.start..result.range.end,
            attributes: Default::default(),
        })
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        let ranges = ranges
            .iter()
            .map(|range| FfiRange {
                start: range.start,
                end: range.end,
            })
            .collect();
        let future =
            unsafe { (self.0.get_ranges)(&self.0, location.as_ref().into(), ranges) };
        let bytes = import_store(future, location.as_ref()).await?;
        Ok(bytes.into_iter().map(Bytes::from).collect())
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let store = self.clone();
        locations
            .and_then(move |location| {
                let store = store.clone();
                async move {
                    let future =
                        unsafe { (store.0.delete)(&store.0, location.as_ref().into()) };
                    import_store(future, location.as_ref()).await?;
                    Ok(location)
                }
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let prefix = prefix.map(|prefix| SString::from(prefix.as_ref()));
        match unsafe { (self.0.list)(&self.0, prefix.into()) }.into_result() {
            Ok(stream) => ImportedMetaStream(stream, false).boxed(),
            Err(error) => {
                futures::stream::once(async move { Err(from_error(error)) }).boxed()
            }
        }
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<ListResult> {
        let prefix = prefix.map(|prefix| SString::from(prefix.as_ref()));
        let future = unsafe { (self.0.list_with_delimiter)(&self.0, prefix.into()) };
        let result = import_store(future, "").await?;
        Ok(ListResult {
            common_prefixes: result.prefixes.iter().map(path).collect(),
            objects: result.objects.into_iter().map(ObjectMeta::from).collect(),
        })
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let create = matches!(options.mode, CopyMode::Create);
        let future = unsafe {
            (self.0.copy)(&self.0, from.as_ref().into(), to.as_ref().into(), create)
        };
        import_store(future, to.as_ref()).await
    }
}

fn from_error(error: DataFusionError) -> object_store::Error {
    object_store::Error::Generic {
        store: "extension",
        source: Box::new(error),
    }
}

/// Creates the object store of an extension.
#[async_trait]
pub trait ObjectStoreFactory: Send + Sync {
    /// `inner` is the store of the host that would be used without the extension.
    async fn create(
        &self,
        environment: crate::context::Environment,
        url: &str,
        inner: Arc<dyn ObjectStore>,
    ) -> DFResult<Arc<dyn ObjectStore>>;
}

ffi_object! {
    FfiObjectStoreFactory for Arc<dyn ObjectStoreFactory> {
        fn create(
            this,
            services: crate::context::FfiHostServices,
            url: SString,
            inner: FfiObjectStore,
        ) -> FfiFuture<FfiResult<FfiObjectStore>> {
            let this = Arc::clone(this);
            export_future(async move {
                let services = Arc::new(crate::context::ForeignHostServices(services));
                let environment = crate::context::Environment::try_new(services)?;
                let inner = Arc::new(ForeignObjectStore(inner));
                let store = this.create(environment, url.as_ref(), inner).await?;
                Ok(FfiObjectStore::new(store))
            })
        }
    }
}

pub struct ForeignObjectStoreFactory(pub FfiObjectStoreFactory);

#[async_trait]
impl ObjectStoreFactory for ForeignObjectStoreFactory {
    async fn create(
        &self,
        environment: crate::context::Environment,
        url: &str,
        inner: Arc<dyn ObjectStore>,
    ) -> DFResult<Arc<dyn ObjectStore>> {
        let services = crate::context::FfiHostServices::new(environment.services);
        let inner = FfiObjectStore::new(inner);
        let future = unsafe { (self.0.create)(&self.0, services, url.into(), inner) };
        Ok(Arc::new(ForeignObjectStore(future.await.into_result()?)))
    }
}
