//! Web applications and APIs that are served by the HTTP server of the host.
//!
//! Extensions do not open a port. The host mounts each [`HttpHandler`] at `/extensions/<name>/`, so
//! TLS, authentication, CORS, logging, and the graceful shutdown of the host apply. A handler
//! accesses the data with the [`HttpClient`] of the host, which calls the existing HTTP API (e.g.,
//! the SPARQL endpoint) without a network connection. Hence, both directions use the same types.

use crate::ffi_object;
use crate::object::{
    ErrorKind, FfiError, FfiResult, FromPanic, current_runtime, export_future,
};
use async_ffi::{ContextExt, FfiContext, FfiFuture};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use stabby::string::String as SString;
use stabby::vec::Vec as SVec;
use std::ffi::c_void;
use std::fmt::{Debug, Formatter};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::runtime::Handle;

/// The body of a request or response. It is streamed in both directions. Dropping it cancels the
/// work on the other side.
///
/// The mutex makes the body `Sync`, such that handlers can borrow a request across an `await`.
pub struct Body(Mutex<BoxStream<'static, Result<Bytes, FfiError>>>);

pub type Request = http::Request<Body>;
pub type Response = http::Response<Body>;

impl Body {
    pub fn empty() -> Self {
        Self::from_stream(futures::stream::empty())
    }

    pub fn from_stream(
        stream: impl Stream<Item = Result<Bytes, FfiError>> + Send + 'static,
    ) -> Self {
        Self(Mutex::new(stream.boxed()))
    }

    pub fn into_stream(self) -> BoxStream<'static, Result<Bytes, FfiError>> {
        self.0.into_inner().expect("The body panicked before")
    }

    /// Reads the entire body, but at most `limit` bytes.
    pub async fn read(self, limit: usize) -> Result<Bytes, FfiError> {
        let mut stream = self.into_stream();
        let mut result = Vec::new();
        while let Some(chunk) = stream.try_next().await? {
            if result.len() + chunk.len() > limit {
                return Err(format!("The body has more than {limit} bytes").into());
            }
            result.extend_from_slice(&chunk);
        }
        Ok(result.into())
    }
}

impl<T: Into<Bytes>> From<T> for Body {
    fn from(value: T) -> Self {
        let value = value.into();
        Self::from_stream(futures::stream::once(async move { Ok(value) }))
    }
}

impl Debug for Body {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str("Body")
    }
}

/// A web application or an API.
#[async_trait]
pub trait HttpHandler: Debug + Send + Sync {
    /// Answers a request. The path of the request is relative to the handler and starts with `/`.
    ///
    /// `host` is only meant for this request. An error results in the status code 500.
    async fn handle(
        &self,
        request: Request,
        host: Arc<dyn HttpClient>,
    ) -> Result<Response, FfiError>;
}

/// Calls the HTTP API of the host.
#[async_trait]
pub trait HttpClient: Debug + Send + Sync {
    async fn send(&self, request: Request) -> Result<Response, FfiError>;
}

//
// FFI
//

/// Bytes that are owned by the library that created them. They are not copied.
#[repr(C)]
#[derive(Debug)]
pub struct FfiBytes {
    ptr: *const u8,
    len: usize,
    owner: *mut c_void,
    release: unsafe extern "C" fn(*mut c_void),
}

unsafe impl Send for FfiBytes {}
unsafe impl Sync for FfiBytes {}

impl From<Bytes> for FfiBytes {
    fn from(bytes: Bytes) -> Self {
        unsafe extern "C" fn release(owner: *mut c_void) {
            crate::object::catch(|| {
                drop(unsafe { Box::from_raw(owner.cast::<Bytes>()) })
            });
        }
        Self {
            ptr: bytes.as_ptr(),
            len: bytes.len(),
            // Moving `Bytes` does not move the data.
            owner: Box::into_raw(Box::new(bytes)).cast(),
            release,
        }
    }
}

impl AsRef<[u8]> for FfiBytes {
    fn as_ref(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl Drop for FfiBytes {
    fn drop(&mut self) {
        unsafe { (self.release)(self.owner) }
    }
}

/// The result of polling a body.
#[repr(C, u8)]
#[derive(Debug)]
pub enum FfiBodyPoll {
    Pending,
    Ready(FfiBytes),
    End,
    Err(FfiError),
}

impl FromPanic for FfiBodyPoll {
    fn from_panic(message: String) -> Self {
        FfiBodyPoll::Err(FfiError::new(ErrorKind::Panic, &message))
    }
}

type SharedBody = Arc<(Body, Handle)>;

ffi_object! {
    FfiBody for SharedBody {
        fn poll(this, context: &mut FfiContext) -> FfiBodyPoll {
            let _guard = this.1.enter();
            let mut body = this.0.0.lock().expect("The body panicked before");
            context.with_context(|context| match body.poll_next_unpin(context) {
                Poll::Pending => FfiBodyPoll::Pending,
                Poll::Ready(None) => FfiBodyPoll::End,
                Poll::Ready(Some(Ok(bytes))) => FfiBodyPoll::Ready(bytes.into()),
                Poll::Ready(Some(Err(error))) => FfiBodyPoll::Err(error),
            })
        }
    }
}

impl From<Body> for FfiBody {
    fn from(body: Body) -> Self {
        FfiBody::new(Arc::new((body, current_runtime())))
    }
}

impl From<FfiBody> for Body {
    fn from(body: FfiBody) -> Self {
        Body::from_stream(ImportedBody { body, done: false })
    }
}

struct ImportedBody {
    body: FfiBody,
    done: bool,
}

impl Stream for ImportedBody {
    type Item = Result<Bytes, FfiError>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let result =
            cx.with_ffi_context(|cx| unsafe { (self.body.poll)(&self.body, cx) });
        match result {
            FfiBodyPoll::Pending => Poll::Pending,
            FfiBodyPoll::Ready(bytes) => Poll::Ready(Some(Ok(Bytes::from_owner(bytes)))),
            FfiBodyPoll::End => {
                self.done = true;
                Poll::Ready(None)
            }
            FfiBodyPoll::Err(error) => {
                self.done = true;
                Poll::Ready(Some(Err(error)))
            }
        }
    }
}

#[repr(C)]
#[derive(Debug)]
pub struct FfiHeader {
    name: SString,
    value: SVec<u8>,
}

fn export_headers(headers: &HeaderMap) -> SVec<FfiHeader> {
    headers
        .iter()
        .map(|(name, value)| FfiHeader {
            name: name.as_str().into(),
            value: value.as_bytes().iter().copied().collect(),
        })
        .collect()
}

fn import_headers(headers: &SVec<FfiHeader>) -> Result<HeaderMap, FfiError> {
    let mut result = HeaderMap::new();
    for header in headers.iter() {
        let name = HeaderName::from_bytes(header.name.as_bytes()).map_err(invalid)?;
        let value = HeaderValue::from_bytes(&header.value).map_err(invalid)?;
        result.append(name, value);
    }
    Ok(result)
}

fn invalid(error: impl std::error::Error) -> FfiError {
    format!("Invalid HTTP message: {error}").into()
}

#[repr(C)]
#[derive(Debug)]
pub struct FfiRequest {
    method: SString,
    uri: SString,
    headers: SVec<FfiHeader>,
    body: FfiBody,
}

impl From<Request> for FfiRequest {
    fn from(request: Request) -> Self {
        let (parts, body) = request.into_parts();
        Self {
            method: parts.method.as_str().into(),
            uri: parts.uri.to_string().into(),
            headers: export_headers(&parts.headers),
            body: body.into(),
        }
    }
}

impl TryFrom<FfiRequest> for Request {
    type Error = FfiError;

    fn try_from(request: FfiRequest) -> Result<Self, FfiError> {
        let mut result = Request::new(request.body.into());
        *result.method_mut() =
            Method::from_bytes(request.method.as_bytes()).map_err(invalid)?;
        *result.uri_mut() =
            Uri::try_from(request.uri.as_ref() as &str).map_err(invalid)?;
        *result.headers_mut() = import_headers(&request.headers)?;
        Ok(result)
    }
}

#[repr(C)]
#[derive(Debug)]
pub struct FfiResponse {
    status: u16,
    headers: SVec<FfiHeader>,
    body: FfiBody,
}

impl From<Response> for FfiResponse {
    fn from(response: Response) -> Self {
        let (parts, body) = response.into_parts();
        Self {
            status: parts.status.as_u16(),
            headers: export_headers(&parts.headers),
            body: body.into(),
        }
    }
}

impl TryFrom<FfiResponse> for Response {
    type Error = FfiError;

    fn try_from(response: FfiResponse) -> Result<Self, FfiError> {
        let mut result = Response::new(response.body.into());
        *result.status_mut() = StatusCode::from_u16(response.status).map_err(invalid)?;
        *result.headers_mut() = import_headers(&response.headers)?;
        Ok(result)
    }
}

ffi_object! {
    FfiHttpHandler for Arc<dyn HttpHandler> {
        fn handle(this, request: FfiRequest, host: FfiHttpClient) -> FfiFuture<FfiResult<FfiResponse>> {
            let this = Arc::clone(this);
            export_future(async move {
                let host = Arc::new(ForeignHttpClient(host));
                let response = this.handle(request.try_into()?, host).await?;
                Ok::<_, FfiError>(FfiResponse::from(response))
            })
        }
    }
}

ffi_object! {
    FfiHttpClient for Arc<dyn HttpClient> {
        fn send(this, request: FfiRequest) -> FfiFuture<FfiResult<FfiResponse>> {
            let this = Arc::clone(this);
            export_future(async move {
                let response = this.send(request.try_into()?).await?;
                Ok::<_, FfiError>(FfiResponse::from(response))
            })
        }
    }
}

#[derive(Debug)]
pub struct ForeignHttpHandler(pub FfiHttpHandler);

#[async_trait]
impl HttpHandler for ForeignHttpHandler {
    async fn handle(
        &self,
        request: Request,
        host: Arc<dyn HttpClient>,
    ) -> Result<Response, FfiError> {
        let host = FfiHttpClient::new(host);
        let future = unsafe { (self.0.handle)(&self.0, request.into(), host) };
        future.await.into_std()?.try_into()
    }
}

#[derive(Debug)]
struct ForeignHttpClient(FfiHttpClient);

#[async_trait]
impl HttpClient for ForeignHttpClient {
    async fn send(&self, request: Request) -> Result<Response, FfiError> {
        let future = unsafe { (self.0.send)(&self.0, request.into()) };
        future.await.into_std()?.try_into()
    }
}
