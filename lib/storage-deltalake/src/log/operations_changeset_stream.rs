use crate::error::DeltaQuadsStorageError;
use crate::log::COL_OPERATION;
use datafusion::execution::SendableRecordBatchStream;
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};

/// A wrapper around a [`SendableRecordBatchStream`] that represents entries in the operations log
/// table.
pub struct OperationsChangesetStream {
    inner: SendableRecordBatchStream,
}

impl OperationsChangesetStream {
    pub const OP_IDX: usize = 0;
    pub const GRAPH_IDX: usize = 1;
    pub const SUBJECT_IDX: usize = 2;
    pub const PREDICATE_IDX: usize = 3;
    pub const OBJECT_IDX: usize = 4;

    /// Creates a new [`OperationsChangesetStream`] or returns an error if `inner` does not have the
    /// columns `operation`, `graph`, `subject`, `predicate`, and `object`.
    pub fn try_new(
        inner: SendableRecordBatchStream,
    ) -> Result<Self, DeltaQuadsStorageError> {
        let schema = inner.schema();
        let columns = schema.fields().iter().map(|f| f.name().as_str());
        if !columns.eq([
            COL_OPERATION,
            COL_GRAPH,
            COL_SUBJECT,
            COL_PREDICATE,
            COL_OBJECT,
        ]) {
            return Err(DeltaQuadsStorageError::InvalidSchema(schema));
        }
        Ok(Self { inner })
    }

    /// Returns a reference to the inner stream.
    pub fn inner(&self) -> &SendableRecordBatchStream {
        &self.inner
    }

    /// Unwraps this stream and returns the inner stream.
    pub fn into_inner(self) -> SendableRecordBatchStream {
        self.inner
    }
}
