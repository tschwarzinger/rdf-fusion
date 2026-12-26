//! The general interface for everything that produces rows: storage layers, index tables,
//! materialized views, and search nodes.
//!
//! A scan has two phases, which allows the host to push down information that is not known when the
//! scan is planned:
//!
//! 1. [`ScanSource::plan`] returns the schema, the ordering, the partitions, and the statistics.
//!    The planner of the host only needs this information.
//! 2. [`Scan::bind`] receives the filters, the limit, and the requested ordering. The host calls it
//!    on the first poll of the first partition. At this time, the filters of hash joins are complete.

use crate::data::{FfiOption, FfiSchema, FfiStream};
use crate::ffi_object;
use crate::filter::{
    FfiFilterSnapshot, FfiScanFilter, FilterSupport, LiveFilter, ScanFilter,
};
use crate::object::{FfiResult, export_future};
use arrow::datatypes::SchemaRef;
use async_ffi::FfiFuture;
use async_trait::async_trait;
use datafusion::common::{Statistics, exec_datafusion_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::PhysicalExpr;
use datafusion_proto_common::protobuf_common as protobuf;
use prost::Message;
use rdf_fusion_common::DFResult;
use stabby::string::String as SString;
use stabby::vec::Vec as SVec;
use std::any::Any;
use std::fmt::Debug;
use std::sync::{Arc, OnceLock};

/// Produces rows. The payload has been created by the same extension (e.g., by a
/// [`BgpRule`](crate::rules::BgpRule)) and is opaque for the host.
#[async_trait]
pub trait ScanSource: Debug + Send + Sync {
    /// Returns `None` if the source cannot answer the request (e.g., as an index does not reflect
    /// the queried snapshot). The host then uses its own plan.
    async fn plan(&self, request: ScanRequest) -> DFResult<Option<Arc<dyn Scan>>>;
}

#[derive(Clone, Debug)]
pub struct ScanRequest {
    pub payload: Vec<u8>,
    /// The version of the queried snapshot, if the storage has versions.
    pub snapshot_version: Option<u64>,
    pub projection: Option<Vec<usize>>,
    pub target_partitions: usize,
    pub batch_size: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct SortKey {
    pub column: u32,
    pub descending: bool,
    pub nulls_first: bool,
}

#[async_trait]
pub trait Scan: Any + Debug + Send + Sync {
    /// The text for `EXPLAIN`.
    fn description(&self) -> String;

    fn schema(&self) -> SchemaRef;

    fn num_partitions(&self) -> usize {
        1
    }

    /// All orderings that each partition fulfills.
    fn orderings(&self) -> Vec<Vec<SortKey>> {
        Vec::new()
    }

    fn statistics(&self) -> DFResult<Statistics> {
        Ok(Statistics::new_unknown(&self.schema()))
    }

    /// Returns a scan with a different number of partitions if this is supported.
    fn repartitioned(
        &self,
        _target_partitions: usize,
    ) -> DFResult<Option<Arc<dyn Scan>>> {
        Ok(None)
    }

    /// Returns a scan that only returns the given columns if this is supported.
    fn projected(&self, _columns: &[usize]) -> DFResult<Option<Arc<dyn Scan>>> {
        Ok(None)
    }

    /// Returns how the scan uses the `filter`.
    fn filter_support(&self, _filter: &Arc<dyn PhysicalExpr>) -> FilterSupport {
        FilterSupport::Unsupported
    }

    /// Returns whether the scan can return the rows in this order.
    fn supports_sort(&self, _sort: &[SortKey]) -> bool {
        false
    }

    /// Creates an executable scan. This method is called once per execution.
    ///
    /// The result must not have more partitions than this scan. It must be correct to ignore any
    /// filter, except for filters for which [`Self::filter_support`] returned
    /// [`FilterSupport::Exact`].
    async fn bind(&self, pushdown: Pushdown) -> DFResult<Arc<dyn BoundScan>>;
}

/// Everything that the host pushes into the scan.
#[derive(Clone, Debug, Default)]
pub struct Pushdown {
    pub filters: Vec<ScanFilter>,
    /// Each partition may stop after this number of rows. The host limits the rows itself.
    pub fetch: Option<usize>,
    /// Empty if [`Scan::supports_sort`] has not been asked.
    pub sort: Vec<SortKey>,
}

pub trait BoundScan: Debug + Send + Sync {
    fn execute(&self, partition: usize) -> DFResult<SendableRecordBatchStream>;

    fn num_partitions(&self) -> usize {
        1
    }

    /// Metrics for `EXPLAIN ANALYZE` (e.g., the number of scanned bytes).
    fn metrics(&self) -> Vec<(String, u64)> {
        Vec::new()
    }

    /// The text for `EXPLAIN ANALYZE`, if it differs from the one of the scan.
    fn description(&self) -> Option<String> {
        None
    }
}

//
// FFI
//

#[repr(C)]
pub struct FfiScanRequest {
    payload: SVec<u8>,
    snapshot_version: FfiOption<u64>,
    projection: FfiOption<SVec<u32>>,
    target_partitions: u32,
    batch_size: u32,
}

impl From<ScanRequest> for FfiScanRequest {
    fn from(request: ScanRequest) -> Self {
        Self {
            payload: request.payload.as_slice().into(),
            snapshot_version: request.snapshot_version.into(),
            projection: export_projection(request.projection),
            target_partitions: request.target_partitions as u32,
            batch_size: request.batch_size as u32,
        }
    }
}

pub(crate) fn export_projection(projection: Option<Vec<usize>>) -> FfiOption<SVec<u32>> {
    projection
        .map(|projection| projection.into_iter().map(|idx| idx as u32).collect())
        .into()
}

pub(crate) fn import_projection(projection: FfiOption<SVec<u32>>) -> Option<Vec<usize>> {
    Option::<SVec<u32>>::from(projection)
        .map(|projection| projection.iter().map(|idx| *idx as usize).collect())
}

ffi_object! {
    FfiScanSource for Arc<dyn ScanSource> {
        fn plan(this, request: FfiScanRequest) -> FfiFuture<FfiResult<FfiOption<FfiScan>>> {
            let this = Arc::clone(this);
            export_future(async move {
                let request = ScanRequest {
                    payload: request.payload.as_slice().to_vec(),
                    snapshot_version: request.snapshot_version.into(),
                    projection: import_projection(request.projection),
                    target_partitions: request.target_partitions as usize,
                    batch_size: request.batch_size as usize,
                };
                Ok(this.plan(request).await?.map(FfiScan::new).into())
            })
        }
    }
}

#[repr(C)]
pub struct FfiPushdown {
    filters: SVec<FfiScanFilter>,
    fetch: FfiOption<u64>,
    sort: SVec<SortKey>,
}

ffi_object! {
    FfiScan for Arc<dyn Scan> {
        fn description(this) -> FfiResult<SString> {
            FfiResult::Ok(this.description().as_str().into())
        }
        fn schema(this) -> FfiResult<FfiSchema> {
            FfiSchema::try_new(&this.schema()).into()
        }
        fn num_partitions(this) -> u64 {
            this.num_partitions() as u64
        }
        fn orderings(this) -> FfiResult<SVec<SVec<SortKey>>> {
            FfiResult::Ok(
                this.orderings()
                    .iter()
                    .map(|ordering| ordering.as_slice().into())
                    .collect(),
            )
        }
        fn statistics(this) -> FfiResult<SVec<u8>> {
            this.statistics()
                .map(|statistics| {
                    let statistics = protobuf::Statistics::from(&statistics);
                    SVec::from(statistics.encode_to_vec().as_slice())
                })
                .into()
        }
        fn repartitioned(this, target_partitions: u64) -> FfiResult<FfiOption<FfiScan>> {
            this.repartitioned(target_partitions as usize)
                .map(|scan| scan.map(FfiScan::new).into())
                .into()
        }
        fn projected(this, columns: SVec<u32>) -> FfiResult<FfiOption<FfiScan>> {
            let columns = columns.iter().map(|idx| *idx as usize).collect::<Vec<_>>();
            this.projected(&columns).map(|scan| scan.map(FfiScan::new).into()).into()
        }
        fn filter_support(this, filter: FfiFilterSnapshot) -> u64 {
            match filter.into_expr(&this.schema()) {
                Ok(filter) => this.filter_support(&filter) as u64,
                Err(_) => FilterSupport::Unsupported as u64,
            }
        }
        fn supports_sort(this, sort: SVec<SortKey>) -> bool {
            this.supports_sort(sort.as_slice())
        }
        fn bind(this, pushdown: FfiPushdown) -> FfiFuture<FfiResult<FfiBoundScan>> {
            let this = Arc::clone(this);
            export_future(async move {
                let schema = this.schema();
                let filters = pushdown
                    .filters
                    .into_iter()
                    .map(|filter| filter.import(&schema))
                    .collect::<DFResult<Vec<_>>>()?;
                let pushdown = Pushdown {
                    filters,
                    fetch: Option::from(pushdown.fetch).map(|fetch: u64| fetch as usize),
                    sort: pushdown.sort.as_slice().to_vec(),
                };
                Ok(FfiBoundScan::new(this.bind(pushdown).await?))
            })
        }
    }
}

#[repr(C)]
pub struct FfiMetric {
    name: SString,
    value: u64,
}

ffi_object! {
    FfiBoundScan for Arc<dyn BoundScan> {
        fn execute(this, partition: u64) -> FfiResult<FfiStream> {
            let _guard = crate::object::current_runtime().enter();
            this.execute(partition as usize).map(FfiStream::export).into()
        }
        fn num_partitions(this) -> u64 {
            this.num_partitions() as u64
        }
        fn metrics(this) -> FfiResult<SVec<FfiMetric>> {
            FfiResult::Ok(
                this.metrics()
                    .into_iter()
                    .map(|(name, value)| FfiMetric { name: name.as_str().into(), value })
                    .collect(),
            )
        }
        fn description(this) -> FfiResult<FfiOption<SString>> {
            let description = this.description().map(|text| SString::from(text.as_str()));
            FfiResult::Ok(description.into())
        }
    }
}

/// A [`ScanSource`] in another library.
#[derive(Debug)]
pub struct ForeignScanSource(pub FfiScanSource);

#[async_trait]
impl ScanSource for ForeignScanSource {
    async fn plan(&self, request: ScanRequest) -> DFResult<Option<Arc<dyn Scan>>> {
        let future = unsafe { (self.0.plan)(&self.0, request.into()) };
        let scan: Option<FfiScan> = future.await.into_result()?.into();
        scan.map(|scan| Ok(Arc::new(ForeignScan::try_new(scan)?) as _))
            .transpose()
    }
}

/// A [`Scan`] in another library.
///
/// The information for planning is fetched once, as the planner requests it repeatedly.
#[derive(Debug)]
pub struct ForeignScan {
    inner: FfiScan,
    schema: SchemaRef,
    /// The optimizer asks for the statistics many times, and each call decodes them.
    statistics: OnceLock<Statistics>,
}

impl ForeignScan {
    pub fn try_new(inner: FfiScan) -> DFResult<Self> {
        let schema = unsafe { (inner.schema)(&inner) }
            .into_result()?
            .to_schema()?;
        Ok(Self {
            schema,
            statistics: OnceLock::new(),
            inner,
        })
    }

    /// Like [`Scan::bind`], but with the filters of the host.
    pub async fn bind_live(
        &self,
        filters: &[Arc<LiveFilter>],
        live: bool,
        fetch: Option<usize>,
        sort: &[SortKey],
    ) -> DFResult<Arc<dyn BoundScan>> {
        let filters = filters
            .iter()
            .map(|filter| FfiScanFilter::try_new(filter, live))
            .collect::<DFResult<SVec<_>>>()?;
        let pushdown = FfiPushdown {
            filters,
            fetch: fetch.map(|fetch| fetch as u64).into(),
            sort: sort.into(),
        };
        let future = unsafe { (self.inner.bind)(&self.inner, pushdown) };
        Ok(Arc::new(ForeignBoundScan {
            inner: future.await.into_result()?,
            schema: Arc::clone(&self.schema),
        }))
    }

    /// Returns [`FilterSupport`] for a filter in the given representation.
    pub fn snapshot_support(&self, filter: FfiFilterSnapshot) -> FilterSupport {
        let support = unsafe { (self.inner.filter_support)(&self.inner, filter) };
        FilterSupport::from_u32(support as u32)
    }
}

#[async_trait]
impl Scan for ForeignScan {
    fn description(&self) -> String {
        let description = unsafe { (self.inner.description)(&self.inner) };
        match description.into_result() {
            Ok(description) => description.to_string(),
            Err(error) => error.to_string(),
        }
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn num_partitions(&self) -> usize {
        unsafe { (self.inner.num_partitions)(&self.inner) as usize }
    }

    fn orderings(&self) -> Vec<Vec<SortKey>> {
        unsafe { (self.inner.orderings)(&self.inner) }
            .into_result()
            .map(|orderings| {
                orderings
                    .iter()
                    .map(|ordering| ordering.as_slice().to_vec())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn statistics(&self) -> DFResult<Statistics> {
        if let Some(statistics) = self.statistics.get() {
            return Ok(statistics.clone());
        }
        let bytes = unsafe { (self.inner.statistics)(&self.inner) }.into_result()?;
        let statistics = protobuf::Statistics::decode(bytes.as_slice())
            .map_err(|error| exec_datafusion_err!("Invalid statistics: {error}"))?;
        let statistics = Statistics::try_from(&statistics)?;
        Ok(self.statistics.get_or_init(|| statistics).clone())
    }

    fn repartitioned(&self, target_partitions: usize) -> DFResult<Option<Arc<dyn Scan>>> {
        let scan =
            unsafe { (self.inner.repartitioned)(&self.inner, target_partitions as u64) };
        let scan: Option<FfiScan> = scan.into_result()?.into();
        scan.map(|scan| Ok(Arc::new(ForeignScan::try_new(scan)?) as _))
            .transpose()
    }

    fn projected(&self, columns: &[usize]) -> DFResult<Option<Arc<dyn Scan>>> {
        let columns = columns.iter().map(|idx| *idx as u32).collect();
        let scan = unsafe { (self.inner.projected)(&self.inner, columns) };
        let scan: Option<FfiScan> = scan.into_result()?.into();
        scan.map(|scan| Ok(Arc::new(ForeignScan::try_new(scan)?) as _))
            .transpose()
    }

    fn filter_support(&self, filter: &Arc<dyn PhysicalExpr>) -> FilterSupport {
        FfiFilterSnapshot::try_new(filter, crate::filter::FilterFormat::Protobuf)
            .map_or(FilterSupport::Unsupported, |filter| {
                self.snapshot_support(filter)
            })
    }

    fn supports_sort(&self, sort: &[SortKey]) -> bool {
        unsafe { (self.inner.supports_sort)(&self.inner, sort.into()) }
    }

    async fn bind(&self, pushdown: Pushdown) -> DFResult<Arc<dyn BoundScan>> {
        let filters = pushdown
            .filters
            .into_iter()
            .map(|filter| {
                let format = crate::filter::FilterFormat::Columns;
                Arc::new(LiveFilter::new(filter.expr, format))
            })
            .collect::<Vec<_>>();
        self.bind_live(&filters, true, pushdown.fetch, &pushdown.sort)
            .await
    }
}

#[derive(Debug)]
struct ForeignBoundScan {
    inner: FfiBoundScan,
    schema: SchemaRef,
}

impl BoundScan for ForeignBoundScan {
    fn execute(&self, partition: usize) -> DFResult<SendableRecordBatchStream> {
        unsafe { (self.inner.execute)(&self.inner, partition as u64) }
            .into_result()?
            .import_with_schema(Arc::clone(&self.schema))
    }

    fn num_partitions(&self) -> usize {
        unsafe { (self.inner.num_partitions)(&self.inner) as usize }
    }

    fn metrics(&self) -> Vec<(String, u64)> {
        unsafe { (self.inner.metrics)(&self.inner) }
            .into_result()
            .map(|metrics| {
                metrics
                    .iter()
                    .map(|metric| (metric.name.to_string(), metric.value))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn description(&self) -> Option<String> {
        let result = unsafe { (self.inner.description)(&self.inner) };
        let text: Option<SString> = result.into_result().ok()?.into();
        text.map(|text| text.to_string())
    }
}
