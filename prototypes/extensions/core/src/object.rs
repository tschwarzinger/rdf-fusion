//! The building blocks of the versioned interfaces: errors, futures, and a macro for vtables.

use async_ffi::{FfiFuture, FutureExt as _};
#[cfg(feature = "datafusion")]
use datafusion::common::{DataFusionError, exec_datafusion_err};
use futures::FutureExt as _;
use stabby::string::String as SString;
use std::any::Any;
use std::fmt::{Display, Formatter};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};
use tokio::runtime::{Builder, Handle, Runtime};

/// The kind of an error. Errors lose their type at the boundary, so only the kinds that callers
/// (e.g., the HTTP endpoint) handle differently are retained.
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    Other = 0,
    NotImplemented = 1,
    ResourcesExhausted = 2,
    Panic = 3,
}

#[repr(C)]
#[derive(Debug)]
pub struct FfiError {
    pub kind: u32,
    pub message: SString,
}

/// A result with an ABI-stable error.
#[repr(C, u8)]
#[derive(Debug)]
pub enum FfiResult<T> {
    Ok(T),
    Err(FfiError),
}

impl FfiError {
    pub fn new(kind: ErrorKind, message: &str) -> Self {
        Self {
            kind: kind as u32,
            message: message.into(),
        }
    }
}

#[cfg(feature = "datafusion")]
impl From<DataFusionError> for FfiError {
    fn from(error: DataFusionError) -> Self {
        // Errors that have already crossed a boundary are not wrapped repeatedly.
        let (kind, message) = match error.find_root() {
            DataFusionError::ResourcesExhausted(message) => {
                (ErrorKind::ResourcesExhausted, message.clone())
            }
            DataFusionError::NotImplemented(message) => {
                (ErrorKind::NotImplemented, message.clone())
            }
            _ => (ErrorKind::Other, error.strip_backtrace()),
        };
        Self::new(kind, &message)
    }
}

#[cfg(feature = "datafusion")]
impl From<FfiError> for DataFusionError {
    fn from(error: FfiError) -> Self {
        let message = error.message.to_string();
        match error.kind {
            1 => DataFusionError::NotImplemented(message),
            2 => DataFusionError::ResourcesExhausted(message),
            3 => exec_datafusion_err!("An extension panicked: {message}"),
            _ => DataFusionError::External(message.into()),
        }
    }
}

#[cfg(feature = "datafusion")]
impl<T> From<Result<T, DataFusionError>> for FfiResult<T> {
    fn from(result: Result<T, DataFusionError>) -> Self {
        match result {
            Ok(value) => FfiResult::Ok(value),
            Err(error) => FfiResult::Err(error.into()),
        }
    }
}

impl<T> FfiResult<T> {
    pub fn into_std(self) -> Result<T, FfiError> {
        match self {
            FfiResult::Ok(value) => Ok(value),
            FfiResult::Err(error) => Err(error),
        }
    }

    #[cfg(feature = "datafusion")]
    pub fn into_result(self) -> Result<T, DataFusionError> {
        Ok(self.into_std()?)
    }
}

impl Display for FfiError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let prefix = match self.kind == ErrorKind::Panic as u32 {
            true => "An extension panicked: ",
            false => "",
        };
        write!(f, "{prefix}{}", self.message)
    }
}

impl std::error::Error for FfiError {}

impl From<String> for FfiError {
    fn from(message: String) -> Self {
        Self::new(ErrorKind::Other, &message)
    }
}

impl From<&str> for FfiError {
    fn from(message: &str) -> Self {
        Self::new(ErrorKind::Other, message)
    }
}

/// The value that is returned if the implementation of a method panics.
///
/// A panic must not unwind into another library: Rust aborts the process if a panic leaves an
/// `extern "C"` function.
pub trait FromPanic {
    fn from_panic(message: String) -> Self;
}

impl<T> FromPanic for FfiResult<T> {
    fn from_panic(message: String) -> Self {
        FfiResult::Err(FfiError::new(ErrorKind::Panic, &message))
    }
}

impl<T: Send + 'static> FromPanic for FfiFuture<FfiResult<T>> {
    fn from_panic(message: String) -> Self {
        async move { FfiResult::from_panic(message) }.into_ffi()
    }
}

impl FromPanic for u64 {
    fn from_panic(_message: String) -> Self {
        0
    }
}

impl FromPanic for bool {
    fn from_panic(_message: String) -> Self {
        false
    }
}

impl FromPanic for () {
    fn from_panic(_message: String) -> Self {}
}

pub fn panic_message(panic: Box<dyn Any + Send>) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_owned())
}

pub fn catch<T: FromPanic>(f: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(f))
        .unwrap_or_else(|panic| T::from_panic(panic_message(panic)))
}

/// Returns the Tokio runtime of *this library*.
///
/// Each library statically links its own copy of Tokio, whose thread-locals are not set by the
/// runtime of the host. `Handle::current()` would panic without entering this runtime. A `Handle`
/// must never cross the boundary, as its layout is not stable.
pub fn runtime() -> &'static Handle {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("rf-extension")
                .enable_all()
                .build()
                .expect("Creating the runtime of the extension failed")
        })
        .handle()
}

/// Returns the runtime of the caller if there is one *in this library* (i.e., in the host or if the
/// extension is linked statically). Otherwise, the [`runtime`] of the extension is used.
pub fn current_runtime() -> Handle {
    Handle::try_current().unwrap_or_else(|_| runtime().clone())
}

/// Enters the runtime of this library whenever the inner future is polled. The future is still
/// driven by the thread of the caller, so no thread switch is required.
struct Entered<F>(Pin<Box<F>>, Handle);

impl<F: Future> Future for Entered<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let _guard = this.1.enter();
        this.0.as_mut().poll(cx)
    }
}

/// Exports a future to another library.
pub fn export_future<T: Send + 'static, E: Into<FfiError> + 'static>(
    future: impl Future<Output = Result<T, E>> + Send + 'static,
) -> FfiFuture<FfiResult<T>> {
    let future = Entered(Box::pin(future), current_runtime());
    async move {
        match AssertUnwindSafe(future).catch_unwind().await {
            Ok(Ok(value)) => FfiResult::Ok(value),
            Ok(Err(error)) => FfiResult::Err(error.into()),
            Err(panic) => FfiResult::from_panic(panic_message(panic)),
        }
    }
    .into_ffi()
}

/// Defines a reference-counted object with an ABI-stable vtable.
///
/// The macro generates a `#[repr(C)]` struct with one function pointer per method. The bodies run in
/// the library that created the object. `Clone` and `Drop` call back into this library, so memory is
/// always freed by the allocator that allocated it.
#[macro_export]
macro_rules! ffi_object {
    (
        $(#[$meta:meta])*
        $name:ident for $inner:ty {
            $($(#[$method_meta:meta])* fn $method:ident($this:ident $(, $arg:ident: $ty:ty)* $(,)?) -> $ret:ty $body:block)*
        }
    ) => {
        $(#[$meta])*
        #[repr(C)]
        pub struct $name {
            $($(#[$method_meta])* pub $method: unsafe extern "C" fn(&$name $(, $ty)*) -> $ret,)*
            clone: unsafe extern "C" fn(&$name) -> $name,
            release: unsafe extern "C" fn(&mut $name),
            private_data: *mut std::ffi::c_void,
        }

        unsafe impl Send for $name {}
        unsafe impl Sync for $name {}

        impl $name {
            pub fn new(inner: $inner) -> Self {
                $(
                    #[allow(clippy::unused_unit)]
                    unsafe extern "C" fn $method(object: &$name $(, $arg: $ty)*) -> $ret {
                        $crate::object::catch(move || {
                            let $this = unsafe { &*object.private_data.cast::<$inner>() };
                            $body
                        })
                    }
                )*
                unsafe extern "C" fn clone(object: &$name) -> $name {
                    let inner = unsafe { &*object.private_data.cast::<$inner>() };
                    $name::new(inner.clone())
                }
                unsafe extern "C" fn release(object: &mut $name) {
                    if !object.private_data.is_null() {
                        let inner =
                            unsafe { Box::from_raw(object.private_data.cast::<$inner>()) };
                        object.private_data = std::ptr::null_mut();
                        $crate::object::catch(move || drop(inner));
                    }
                }
                Self {
                    $($method,)*
                    clone,
                    release,
                    private_data: Box::into_raw(Box::new(inner)).cast(),
                }
            }
        }

        impl Clone for $name {
            fn clone(&self) -> Self {
                unsafe { (self.clone)(self) }
            }
        }

        impl Drop for $name {
            fn drop(&mut self) {
                unsafe { (self.release)(self) }
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(stringify!($name))
            }
        }
    };
}
