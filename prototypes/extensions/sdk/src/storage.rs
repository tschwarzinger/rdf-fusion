//! Storage layers: storages, snapshots, transactions, and object id dictionaries.

use crate::codec::{decode_pattern, encode_pattern};
use crate::context::{
    Environment, FfiHostServices, FfiPlanContext, ForeignHostServices,
    export_storage_encoding,
};
use crate::data::{FfiOption, FfiStream};
use crate::encodings::{FfiDictionary, ForeignDictionary};
use crate::extension::ValidatorFactory;
use crate::ffi_object;
use crate::functions::WithFamilies;
use crate::object::{FfiResult, export_future, from_storage_error, storage_error};
use crate::plan_scan::PlanScan;
use crate::scan::{FfiScan, ForeignScan, Scan, export_projection, import_projection};
use crate::scan_exec::{ExtensionScanExec, ScanOptions};
use async_ffi::FfiFuture;
use async_trait::async_trait;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::exec_datafusion_err;
use datafusion::dataframe::DataFrame;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{EmptyRecordBatchStream, ExecutionPlan};
use datafusion::prelude::SessionContext;
use datafusion_ffi::execution_plan::FFI_ExecutionPlan;
use rdf_fusion_common::{DFResult, QuadPattern, StorageError};
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_encoding::object_id::{ObjectIdDictionary, ObjectIdEncoding};
use rdf_fusion_extensions::storage::{
    QuadStorage, QuadStorageSnapshot, QuadStorageTransaction,
};
use stabby::string::String as SString;
use stabby::vec::Vec as SVec;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex};

/// Creates the storage of an extension.
#[async_trait]
pub trait StorageFactory: Send + Sync {
    async fn create(
        &self,
        environment: Environment,
        url: &str,
    ) -> DFResult<Arc<dyn QuadStorage>>;
}

/// How the host uses the scans of a foreign storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanTransport {
    /// Uses `ForeignExecutionPlan` of `datafusion-ffi`.
    DataFusionFfi,
    /// Uses [`ExtensionScanExec`].
    Scan(ScanOptions),
}

impl Default for ScanTransport {
    fn default() -> Self {
        Self::Scan(ScanOptions::default())
    }
}

//
// Export
//

/// The storage together with the session for its plans.
///
/// The session is created once. The scans of RDF Fusion require a [`SessionState`], so the
/// `ForeignSession` of `datafusion-ffi` cannot be used.
#[derive(Clone)]
pub struct ExportedStorage {
    storage: Arc<dyn QuadStorage>,
    state: Arc<SessionState>,
}

impl ExportedStorage {
    pub fn new(storage: Arc<dyn QuadStorage>, environment: &Environment) -> Self {
        Self {
            storage,
            state: Arc::new(environment.session_state()),
        }
    }
}

#[derive(Clone)]
pub struct ExportedSnapshot {
    pub snapshot: Arc<dyn QuadStorageSnapshot>,
    pub state: Arc<SessionState>,
}

ffi_object! {
    FfiStorageFactory for Arc<dyn StorageFactory> {
        fn create(
            this,
            services: FfiHostServices,
            url: SString,
        ) -> FfiFuture<FfiResult<FfiStorage>> {
            let this = Arc::clone(this);
            export_future(async move {
                let services = Arc::new(ForeignHostServices(services));
                let environment = Environment::try_new(services)?;
                let storage = this.create(environment.clone(), url.as_ref()).await?;
                Ok(FfiStorage::new(ExportedStorage::new(storage, &environment)))
            })
        }
    }
}

ffi_object! {
    FfiStorage for ExportedStorage {
        fn encoding(this) -> FfiResult<FfiStorageEncoding> {
            FfiResult::Ok(FfiStorageEncoding::new(&this.storage.encoding()))
        }
        fn snapshot(this) -> FfiFuture<FfiResult<FfiSnapshot>> {
            let this = this.clone();
            export_future(async move {
                let snapshot =
                    this.storage.snapshot().await.map_err(from_storage_error)?;
                Ok(FfiSnapshot::new(ExportedSnapshot { snapshot, state: this.state }))
            })
        }
        fn begin_transaction(this) -> FfiFuture<FfiResult<FfiTransaction>> {
            let this = this.clone();
            export_future(async move {
                let transaction = this
                    .storage
                    .begin_transaction(&this.state)
                    .await
                    .map_err(from_storage_error)?;
                Ok(FfiTransaction::new(Arc::new(ExportedTransaction {
                    transaction: tokio::sync::RwLock::new(Some(transaction)),
                    state: this.state,
                })))
            })
        }
        /// Runs the maintenance task: 0 (optimize) or 1 (validate).
        fn maintain(this, task: u32) -> FfiFuture<FfiResult<()>> {
            let this = this.clone();
            export_future(async move {
                match task {
                    0 => this.storage.optimize(&this.state).await,
                    _ => this.storage.validate(&this.state).await,
                }
                .map_err(from_storage_error)
            })
        }
    }
}

ffi_object! {
    FfiSnapshot for ExportedSnapshot {
        fn scan(
            this,
            pattern: SVec<u8>,
            projection: FfiOption<SVec<u32>>,
        ) -> FfiFuture<FfiResult<FfiScan>> {
            let this = this.clone();
            export_future(async move {
                let plan = this.plan(pattern, projection).await?;
                let scan = PlanScan::new(plan, this.state.task_ctx());
                Ok(FfiScan::new(Arc::new(scan)))
            })
        }
        /// The same scan via `datafusion-ffi`, for comparison.
        fn scan_datafusion(
            this,
            pattern: SVec<u8>,
            projection: FfiOption<SVec<u32>>,
        ) -> FfiFuture<FfiResult<FFI_ExecutionPlan>> {
            let this = this.clone();
            export_future(async move {
                let plan = this.plan(pattern, projection).await?;
                let runtime = Some(crate::object::runtime().clone());
                Ok(FFI_ExecutionPlan::new(plan, runtime))
            })
        }
        fn named_graphs(this) -> FfiFuture<FfiResult<FfiScan>> {
            let this = this.clone();
            export_future(async move {
                let plan = this
                    .snapshot
                    .named_graphs(&this.state)
                    .await
                    .map_err(from_storage_error)?;
                let scan = PlanScan::new(plan, this.state.task_ctx());
                Ok(FfiScan::new(Arc::new(scan)))
            })
        }
        fn len(this) -> FfiFuture<FfiResult<u64>> {
            let this = this.clone();
            export_future(async move {
                let len = this
                    .snapshot
                    .len(&this.state)
                    .await
                    .map_err(from_storage_error)?;
                Ok(len as u64)
            })
        }
    }
}

impl ExportedSnapshot {
    async fn plan(
        &self,
        pattern: SVec<u8>,
        projection: FfiOption<SVec<u32>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let pattern = decode_pattern(pattern.as_slice())?;
        self.snapshot
            .scan_quad_pattern(&pattern, import_projection(projection), &self.state)
            .await
            .map_err(from_storage_error)
    }
}

pub struct ExportedTransaction {
    /// Taken by the commit.
    transaction: tokio::sync::RwLock<Option<Box<dyn QuadStorageTransaction>>>,
    state: Arc<SessionState>,
}

type SharedTransaction = Arc<ExportedTransaction>;

#[repr(u32)]
#[derive(Clone, Copy, Debug)]
pub enum Change {
    Insert = 0,
    Remove = 1,
    CreateGraph = 2,
    ClearGraph = 3,
    DropGraph = 4,
}

ffi_object! {
    FfiTransaction for SharedTransaction {
        /// Applies a [`Change`]. The result is the number of affected rows, if known.
        fn change(
            this,
            change: u32,
            input: FfiStream,
        ) -> FfiFuture<FfiResult<FfiOption<u64>>> {
            let this = Arc::clone(this);
            export_future(async move {
                let input = read_stream(&this.state, input.import()?)?;
                let transaction = this.transaction.read().await;
                let transaction = transaction.as_ref().ok_or_else(committed)?;
                let result = match change {
                    0 => transaction
                        .insert(input)
                        .await
                        .map(|count| count.map(|count| count as u64)),
                    1 => transaction.remove(input).await.map(|any| any.map(u64::from)),
                    2 => transaction
                        .create_named_graph(input)
                        .await
                        .map(|any| any.map(u64::from)),
                    3 => transaction.clear_graph(input).await.map(|()| None),
                    4 => transaction.drop_graph(input).await.map(|()| None),
                    _ => return Err(exec_datafusion_err!("Unknown change {change}")),
                };
                Ok(result.map_err(from_storage_error)?.into())
            })
        }
        fn snapshot(this) -> FfiFuture<FfiResult<FfiSnapshot>> {
            let this = Arc::clone(this);
            export_future(async move {
                let transaction = this.transaction.read().await;
                let transaction = transaction.as_ref().ok_or_else(committed)?;
                let snapshot =
                    transaction.snapshot().await.map_err(from_storage_error)?;
                let state = Arc::clone(&this.state);
                Ok(FfiSnapshot::new(ExportedSnapshot { snapshot, state }))
            })
        }
        fn len(this) -> FfiFuture<FfiResult<u64>> {
            let this = Arc::clone(this);
            export_future(async move {
                let transaction = this.transaction.read().await;
                let transaction = transaction.as_ref().ok_or_else(committed)?;
                let len =
                    transaction.len(&this.state).await.map_err(from_storage_error)?;
                Ok(len as u64)
            })
        }
        fn commit(this) -> FfiFuture<FfiResult<()>> {
            let this = Arc::clone(this);
            export_future(async move {
                let transaction = this.transaction.write().await.take();
                let transaction = transaction.ok_or_else(committed)?;
                transaction.commit().await.map_err(from_storage_error)
            })
        }
    }
}

fn committed() -> datafusion::common::DataFusionError {
    exec_datafusion_err!("The transaction has already been committed")
}

struct StreamPartition {
    schema: arrow::datatypes::SchemaRef,
    stream: Mutex<Option<SendableRecordBatchStream>>,
}

impl Debug for StreamPartition {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str("StreamPartition")
    }
}

impl PartitionStream for StreamPartition {
    fn schema(&self) -> &arrow::datatypes::SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        self.stream
            .lock()
            .expect("Not poisoned")
            .take()
            .unwrap_or_else(|| {
                Box::pin(EmptyRecordBatchStream::new(Arc::clone(&self.schema)))
            })
    }
}

/// Creates a [`DataFrame`] that can only be executed once.
pub fn read_stream(
    state: &SessionState,
    stream: SendableRecordBatchStream,
) -> DFResult<DataFrame> {
    let schema = stream.schema();
    let partition = StreamPartition {
        schema: Arc::clone(&schema),
        stream: Mutex::new(Some(stream)),
    };
    let table = StreamingTable::try_new(schema, vec![Arc::new(partition)])?;
    SessionContext::new_with_state(state.clone()).read_table(Arc::new(table))
}

//
// Import
//

/// A [`QuadStorage`] of an extension.
pub struct ForeignStorage {
    inner: FfiStorage,
    encoding: QuadStorageEncoding,
    transport: ScanTransport,
}

impl ForeignStorage {
    pub fn try_new(inner: FfiStorage, transport: ScanTransport) -> DFResult<Self> {
        let encoding = unsafe { (inner.encoding)(&inner) }
            .into_result()?
            .import()?;
        Ok(Self {
            inner,
            encoding,
            transport,
        })
    }
}

#[async_trait]
impl QuadStorage for ForeignStorage {
    fn encoding(&self) -> QuadStorageEncoding {
        self.encoding.clone()
    }

    fn object_id_mapping(&self) -> Option<Arc<dyn ObjectIdDictionary>> {
        self.encoding
            .object_id_encoding()
            .map(|encoding| Arc::clone(encoding.mapping()))
    }

    async fn snapshot(&self) -> Result<Arc<dyn QuadStorageSnapshot>, StorageError> {
        let future = unsafe { (self.inner.snapshot)(&self.inner) };
        let inner = future.await.into_result().map_err(storage_error)?;
        Ok(Arc::new(ForeignSnapshot {
            inner,
            transport: self.transport,
        }))
    }

    async fn begin_transaction(
        &self,
        _: &SessionState,
    ) -> Result<Box<dyn QuadStorageTransaction>, StorageError> {
        let future = unsafe { (self.inner.begin_transaction)(&self.inner) };
        let inner = future.await.into_result().map_err(storage_error)?;
        Ok(Box::new(ForeignTransaction {
            inner,
            transport: self.transport,
        }))
    }

    async fn optimize(&self, _: &SessionState) -> Result<(), StorageError> {
        let future = unsafe { (self.inner.maintain)(&self.inner, 0) };
        future.await.into_result().map_err(storage_error)
    }

    async fn validate(&self, _: &SessionState) -> Result<(), StorageError> {
        let future = unsafe { (self.inner.maintain)(&self.inner, 1) };
        future.await.into_result().map_err(storage_error)
    }
}

/// A snapshot of another library. An extension can also use it to query the host.
pub struct ForeignSnapshot {
    pub inner: FfiSnapshot,
    pub transport: ScanTransport,
}

impl ForeignSnapshot {
    fn plan(&self, scan: FfiScan) -> DFResult<Arc<dyn ExecutionPlan>> {
        let scan: Arc<dyn Scan> = Arc::new(ForeignScan::try_new(scan)?);
        let options = match self.transport {
            ScanTransport::Scan(options) => options,
            ScanTransport::DataFusionFfi => ScanOptions::default(),
        };
        Ok(Arc::new(ExtensionScanExec::new(scan, options)))
    }
}

#[async_trait]
impl QuadStorageSnapshot for ForeignSnapshot {
    async fn scan_quad_pattern(
        &self,
        pattern: &QuadPattern,
        projection: Option<Vec<usize>>,
        _: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>, StorageError> {
        let pattern = SVec::from(encode_pattern(pattern).as_slice());
        let projection = export_projection(projection);
        if self.transport == ScanTransport::DataFusionFfi {
            let future =
                unsafe { (self.inner.scan_datafusion)(&self.inner, pattern, projection) };
            let plan = future.await.into_result().map_err(storage_error)?;
            return (&plan).try_into().map_err(storage_error);
        }
        let future = unsafe { (self.inner.scan)(&self.inner, pattern, projection) };
        let scan = future.await.into_result().map_err(storage_error)?;
        self.plan(scan).map_err(storage_error)
    }

    async fn named_graphs(
        &self,
        _: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>, StorageError> {
        let future = unsafe { (self.inner.named_graphs)(&self.inner) };
        let scan = future.await.into_result().map_err(storage_error)?;
        self.plan(scan).map_err(storage_error)
    }

    async fn len(&self, _: &SessionState) -> Result<usize, StorageError> {
        let future = unsafe { (self.inner.len)(&self.inner) };
        let len = future.await.into_result().map_err(storage_error)?;
        Ok(len as usize)
    }
}

struct ForeignTransaction {
    inner: FfiTransaction,
    transport: ScanTransport,
}

impl ForeignTransaction {
    async fn change(
        &self,
        change: Change,
        input: DataFrame,
    ) -> Result<Option<u64>, StorageError> {
        // The query runs in the host. Only its results cross the boundary.
        let input = input.execute_stream().await.map_err(storage_error)?;
        let input = FfiStream::export(input);
        let future = unsafe { (self.inner.change)(&self.inner, change as u32, input) };
        let result = future.await.into_result().map_err(storage_error)?;
        Ok(result.into())
    }
}

#[async_trait]
impl QuadStorageTransaction for ForeignTransaction {
    async fn snapshot(&self) -> Result<Arc<dyn QuadStorageSnapshot>, StorageError> {
        let future = unsafe { (self.inner.snapshot)(&self.inner) };
        let inner = future.await.into_result().map_err(storage_error)?;
        Ok(Arc::new(ForeignSnapshot {
            inner,
            transport: self.transport,
        }))
    }

    async fn insert(&self, quads: DataFrame) -> Result<Option<usize>, StorageError> {
        let count = self.change(Change::Insert, quads).await?;
        Ok(count.map(|count| count as usize))
    }

    async fn remove(&self, quads: DataFrame) -> Result<Option<bool>, StorageError> {
        let any = self.change(Change::Remove, quads).await?;
        Ok(any.map(|any| any != 0))
    }

    async fn create_named_graph(
        &self,
        graphs: DataFrame,
    ) -> Result<Option<bool>, StorageError> {
        let any = self.change(Change::CreateGraph, graphs).await?;
        Ok(any.map(|any| any != 0))
    }

    async fn clear_graph(&self, graphs: DataFrame) -> Result<(), StorageError> {
        self.change(Change::ClearGraph, graphs).await.map(|_| ())
    }

    async fn drop_graph(&self, graphs: DataFrame) -> Result<(), StorageError> {
        self.change(Change::DropGraph, graphs).await.map(|_| ())
    }

    async fn len(&self, _: &SessionState) -> Result<usize, StorageError> {
        let future = unsafe { (self.inner.len)(&self.inner) };
        let len = future.await.into_result().map_err(storage_error)?;
        Ok(len as usize)
    }

    async fn commit(self: Box<Self>) -> Result<(), StorageError> {
        let future = unsafe { (self.inner.commit)(&self.inner) };
        future.await.into_result().map_err(storage_error)
    }
}

pub struct ForeignStorageFactory {
    pub inner: FfiStorageFactory,
    pub transport: ScanTransport,
}

#[async_trait]
impl StorageFactory for ForeignStorageFactory {
    async fn create(
        &self,
        environment: Environment,
        url: &str,
    ) -> DFResult<Arc<dyn QuadStorage>> {
        let services = FfiHostServices::new(environment.services);
        let future = unsafe { (self.inner.create)(&self.inner, services, url.into()) };
        let storage = future.await.into_result()?;
        Ok(Arc::new(ForeignStorage::try_new(storage, self.transport)?))
    }
}

/// The encoding of a storage including its dictionary.
#[repr(C)]
pub struct FfiStorageEncoding {
    kind: u32,
    dictionary: FfiOption<FfiDictionary>,
}

impl FfiStorageEncoding {
    pub fn new(encoding: &QuadStorageEncoding) -> Self {
        Self {
            kind: export_storage_encoding(encoding),
            dictionary: encoding
                .object_id_encoding()
                .map(|encoding| FfiDictionary::new(Arc::clone(encoding.mapping())))
                .into(),
        }
    }

    pub fn import(self) -> DFResult<QuadStorageEncoding> {
        match (self.kind, self.dictionary) {
            (0, _) => Ok(QuadStorageEncoding::PlainTerm),
            (1, _) => Ok(QuadStorageEncoding::String),
            (_, FfiOption::Some(dictionary)) => {
                let encoding =
                    ObjectIdEncoding::new(Arc::new(ForeignDictionary::new(dictionary)));
                Ok(QuadStorageEncoding::ObjectId(Arc::new(encoding)))
            }
            _ => Err(exec_datafusion_err!("The dictionary is missing")),
        }
    }
}

//
// Validation before commit
//

/// Validates a transaction before it is committed. An error aborts the commit.
#[async_trait]
pub trait CommitValidator: Send + Sync {
    /// `after` is the state after the transaction and `inserted` are its new quads in the plain term
    /// encoding.
    async fn validate(
        &self,
        after: Arc<dyn QuadStorageSnapshot>,
        encoding: QuadStorageEncoding,
        inserted: SendableRecordBatchStream,
    ) -> DFResult<()>;
}

ffi_object! {
    FfiCommitValidator for WithFamilies<ValidatorFactory> {
        fn create(this, context: FfiPlanContext) -> FfiResult<FfiValidator> {
            context
                .import(&this.families)
                .and_then(|context| Ok(FfiValidator::new((this.inner)(&context)?)))
                .into()
        }
    }
}

ffi_object! {
    FfiValidator for Arc<dyn CommitValidator> {
        fn validate(
            this,
            after: FfiSnapshot,
            encoding: FfiStorageEncoding,
            inserted: FfiStream,
        ) -> FfiFuture<FfiResult<()>> {
            let this = Arc::clone(this);
            export_future(async move {
                let after = Arc::new(ForeignSnapshot {
                    inner: after,
                    transport: ScanTransport::default(),
                });
                this.validate(after, encoding.import()?, inserted.import()?).await
            })
        }
    }
}

pub struct ForeignCommitValidator {
    pub inner: FfiValidator,
    pub state: Arc<SessionState>,
}

#[async_trait]
impl CommitValidator for ForeignCommitValidator {
    async fn validate(
        &self,
        after: Arc<dyn QuadStorageSnapshot>,
        encoding: QuadStorageEncoding,
        inserted: SendableRecordBatchStream,
    ) -> DFResult<()> {
        let snapshot = FfiSnapshot::new(ExportedSnapshot {
            snapshot: after,
            state: Arc::clone(&self.state),
        });
        let future = unsafe {
            (self.inner.validate)(
                &self.inner,
                snapshot,
                FfiStorageEncoding::new(&encoding),
                FfiStream::export(inserted),
            )
        };
        future.await.into_result()
    }
}
