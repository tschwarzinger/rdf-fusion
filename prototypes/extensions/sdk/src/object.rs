//! The building blocks of the versioned interfaces. Most of them are in `rdf-fusion-ext-core`.

use async_ffi::FfiFuture;
use datafusion::common::DataFusionError;
use rdf_fusion_common::{DFResult, StorageError};
pub use rdf_fusion_ext_core::object::{
    ErrorKind, FfiError, FfiResult, FromPanic, catch, current_runtime, panic_message,
    runtime,
};

/// Exports a future to another library.
pub fn export_future<T: Send + 'static>(
    future: impl Future<Output = DFResult<T>> + Send + 'static,
) -> FfiFuture<FfiResult<T>> {
    rdf_fusion_ext_core::object::export_future(future)
}

pub fn storage_error(error: DataFusionError) -> StorageError {
    StorageError::Other(Box::new(error))
}

pub fn from_storage_error(error: StorageError) -> DataFusionError {
    match error {
        StorageError::Other(error) => match error.downcast::<DataFusionError>() {
            Ok(error) => *error,
            Err(error) => DataFusionError::External(error),
        },
        error => DataFusionError::External(Box::new(error)),
    }
}
