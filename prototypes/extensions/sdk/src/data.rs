//! Transfers Arrow data between libraries via the Arrow C data interface.

use crate::ffi_object;
use crate::object::{ErrorKind, FfiError, FfiResult, current_runtime};
use arrow::array::{
    Array, ArrayData, ArrayRef, RecordBatch, RecordBatchOptions, StructArray, make_array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi_and_data_type};
use datafusion::common::{ScalarValue, exec_datafusion_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{Stream, StreamExt};
use rdf_fusion_common::DFResult;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::runtime::Handle;

/// An Arrow schema or data type.
#[repr(C)]
#[derive(Debug)]
pub struct FfiSchema(pub FFI_ArrowSchema);

impl FfiSchema {
    pub fn try_new(schema: &Schema) -> DFResult<Self> {
        Ok(Self(FFI_ArrowSchema::try_from(schema)?))
    }

    pub fn try_from_type(data_type: &DataType) -> DFResult<Self> {
        Ok(Self(FFI_ArrowSchema::try_from(data_type)?))
    }

    pub fn to_schema(&self) -> DFResult<SchemaRef> {
        Ok(Arc::new(Schema::try_from(&self.0)?))
    }

    pub fn to_type(&self) -> DFResult<DataType> {
        Ok(DataType::try_from(&self.0)?)
    }
}

/// An Arrow array whose type is known by both sides.
///
/// Converting a schema is more expensive than converting the data for small batches, so types are
/// only exchanged once.
#[repr(C)]
#[derive(Debug)]
pub struct FfiArray(pub FFI_ArrowArray);

impl FfiArray {
    pub fn new(array: &ArrayRef) -> Self {
        Self::from_data(&array.to_data())
    }

    pub fn from_data(data: &ArrayData) -> Self {
        Self(FFI_ArrowArray::new(data))
    }

    pub fn into_array(self, data_type: &DataType) -> DFResult<ArrayRef> {
        Ok(make_array(self.into_data(data_type)?))
    }

    pub fn into_data(self, data_type: &DataType) -> DFResult<ArrayData> {
        let data = unsafe { from_ffi_and_data_type(self.0, data_type.clone()) }?;
        Ok(aligned(data))
    }
}

/// Buffers that were allocated by another library may not be aligned as arrow-rs expects.
fn aligned(mut data: ArrayData) -> ArrayData {
    data.align_buffers();
    data
}

/// An Arrow array together with its type.
#[repr(C)]
#[derive(Debug)]
pub struct FfiTypedArray {
    pub data_type: FfiSchema,
    pub array: FfiArray,
}

impl FfiTypedArray {
    pub fn try_new(array: &ArrayRef) -> DFResult<Self> {
        Ok(Self {
            data_type: FfiSchema::try_from_type(array.data_type())?,
            array: FfiArray::new(array),
        })
    }

    pub fn into_array(self) -> DFResult<ArrayRef> {
        let data_type = self.data_type.to_type()?;
        self.array.into_array(&data_type)
    }

    pub fn try_from_scalar(scalar: &ScalarValue) -> DFResult<Self> {
        Self::try_new(&scalar.to_array()?)
    }

    pub fn into_scalar(self) -> DFResult<ScalarValue> {
        ScalarValue::try_from_array(&self.into_array()?, 0)
    }
}

/// A record batch whose schema is known by both sides.
#[repr(C)]
#[derive(Debug)]
pub struct FfiBatch {
    array: FfiArray,
    num_rows: u64,
}

impl FfiBatch {
    pub fn new(batch: &RecordBatch) -> Self {
        let array: ArrayRef = Arc::new(StructArray::from(batch.clone()));
        Self {
            array: FfiArray::new(&array),
            num_rows: batch.num_rows() as u64,
        }
    }

    pub fn into_batch(self, schema: &SchemaRef) -> DFResult<RecordBatch> {
        let data_type = DataType::Struct(schema.fields().clone());
        let array = self.array.into_array(&data_type)?;
        let array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| exec_datafusion_err!("Expected a struct array"))?;
        let options =
            RecordBatchOptions::new().with_row_count(Some(self.num_rows as usize));
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(schema),
            array.columns().to_vec(),
            &options,
        )?)
    }
}

/// The result of polling a stream.
#[repr(C, u8)]
#[derive(Debug)]
pub enum FfiPoll {
    Pending,
    Ready(FfiBatch),
    End,
    Err(FfiError),
}

impl crate::object::FromPanic for FfiPoll {
    fn from_panic(message: String) -> Self {
        FfiPoll::Err(FfiError::new(ErrorKind::Panic, &message))
    }
}

type SharedStream = Arc<(Mutex<SendableRecordBatchStream>, Handle)>;

ffi_object! {
    /// A stream of record batches. The schema is part of the object and is only converted once,
    /// whereas `FFI_RecordBatchStream` of `datafusion-ffi` converts it for each batch.
    ///
    /// Dropping the stream cancels the work in the other library.
    FfiStream for SharedStream {
        fn poll(this, context: &mut async_ffi::FfiContext) -> FfiPoll {
            let _guard = this.1.enter();
            let mut stream = this.0.lock().expect("The stream panicked before");
            context.with_context(|context| match stream.poll_next_unpin(context) {
                Poll::Pending => FfiPoll::Pending,
                Poll::Ready(None) => FfiPoll::End,
                Poll::Ready(Some(Ok(batch))) => FfiPoll::Ready(FfiBatch::new(&batch)),
                Poll::Ready(Some(Err(error))) => FfiPoll::Err(error.into()),
            })
        }
        fn schema(this) -> FfiResult<FfiSchema> {
            let stream = this.0.lock().expect("The stream panicked before");
            FfiSchema::try_new(&stream.schema()).into()
        }
    }
}

impl FfiStream {
    pub fn export(stream: SendableRecordBatchStream) -> Self {
        Self::new(Arc::new((Mutex::new(stream), current_runtime())))
    }

    pub fn import(self) -> DFResult<SendableRecordBatchStream> {
        let schema = unsafe { (self.schema)(&self) }.into_result()?.to_schema()?;
        self.import_with_schema(schema)
    }

    /// Avoids converting the schema if it is already known.
    pub fn import_with_schema(
        self,
        schema: SchemaRef,
    ) -> DFResult<SendableRecordBatchStream> {
        let stream = ImportedStream {
            inner: self,
            schema: Arc::clone(&schema),
            done: false,
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

struct ImportedStream {
    inner: FfiStream,
    schema: SchemaRef,
    done: bool,
}

impl Stream for ImportedStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        use async_ffi::ContextExt;

        if self.done {
            return Poll::Ready(None);
        }
        let result = cx.with_ffi_context(|context| unsafe {
            (self.inner.poll)(&self.inner, context)
        });
        match result {
            FfiPoll::Pending => Poll::Pending,
            FfiPoll::Ready(batch) => Poll::Ready(Some(batch.into_batch(&self.schema))),
            FfiPoll::End => {
                self.done = true;
                Poll::Ready(None)
            }
            FfiPoll::Err(error) => {
                self.done = true;
                Poll::Ready(Some(Err(error.into())))
            }
        }
    }
}

/// `Option` has no stable layout.
#[repr(C, u8)]
#[derive(Debug, Clone)]
pub enum FfiOption<T> {
    None,
    Some(T),
}

impl<T> From<Option<T>> for FfiOption<T> {
    fn from(value: Option<T>) -> Self {
        match value {
            Some(value) => FfiOption::Some(value),
            None => FfiOption::None,
        }
    }
}

impl<T> From<FfiOption<T>> for Option<T> {
    fn from(value: FfiOption<T>) -> Self {
        match value {
            FfiOption::Some(value) => Some(value),
            FfiOption::None => None,
        }
    }
}

/// Describes the type of the family of a column.
pub fn single_field_schema(name: &str, data_type: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(name, data_type, true)]))
}
