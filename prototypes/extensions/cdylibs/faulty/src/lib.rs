//! An extension for tests that misbehaves in different ways.
//!
//! The variable `FAULT` selects a fault while the library is loaded. The predicates
//! `<http://example.org/fault/...>` and the functions `ext:fault-...` select a fault at runtime.

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::compute::filter_record_batch;
use async_trait::async_trait;
use datafusion::common::{exec_err, plan_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, stream};
use rdf_fusion_encoding::{EncodingArray, QuadStorageEncoding, TermEncoding};
use rdf_fusion_ext_sdk::Result;
use rdf_fusion_ext_sdk::abi::{HostApi, MAGIC, Manifest, Str, Tier, status};
use rdf_fusion_ext_sdk::context::{Environment, HostServices};
use rdf_fusion_ext_sdk::extension::{Registrar, export, manifest};
use rdf_fusion_ext_sdk::filter::ScanFilter;
use rdf_fusion_ext_sdk::index::{Index, IndexFactory, IndexMaintainer};
use rdf_fusion_ext_sdk::rules::{BgpReplacement, BgpRule, BgpView};
use rdf_fusion_ext_sdk::scan::{BoundScan, Pushdown, Scan, ScanRequest, ScanSource};
use rdf_fusion_ext_usecases::functions::register_scalar;
use rdf_fusion_ext_usecases::index::{Terms, simple_patterns};
use std::cell::Cell;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

const NAMESPACE: &str = "http://example.org/fault/";

fn fault() -> String {
    std::env::var("FAULT").unwrap_or_default()
}

unsafe extern "C" fn register_extension(host: *const HostApi) -> u32 {
    match fault().as_str() {
        "silent-error" => status::ERROR,
        "unknown-interface" => {
            let host = unsafe { &*host };
            let interface = Str::new("rdf-fusion.time-machine/1");
            let item = 0_u64;
            let item = std::ptr::from_ref(&item).cast();
            let name = Str::new("name");
            let status = unsafe { (host.register)(host.context, interface, name, item) };
            // The extension can work without the interface.
            assert_eq!(status, status::UNKNOWN_INTERFACE);
            unsafe { export(host, register) }
        }
        _ => unsafe { export(host, register) },
    }
}

unsafe extern "C" fn other_encodings(out: *mut u64) {
    unsafe { out.write(42) };
}

#[unsafe(no_mangle)]
pub extern "C" fn rdf_fusion_extension_entry() -> *const Manifest {
    static MANIFEST: OnceLock<Manifest> = OnceLock::new();
    let fault = fault();
    if fault == "null" {
        return std::ptr::null();
    }
    MANIFEST.get_or_init(|| {
        let mut manifest = manifest("faulty", "1.2.3", register_extension);
        match fault.as_str() {
            "magic" => manifest.magic = MAGIC + 1,
            "abi" => manifest.abi_version += 1,
            "struct-size" => manifest.struct_size = 24,
            "target" => manifest.target = Str::new("sparc-sun-solaris"),
            "datafusion" => manifest.datafusion_version = Str::new("54.0.0"),
            "datafusion-minor" => manifest.datafusion_version = Str::new("55.0.0"),
            "arrow" => manifest.arrow_version = Str::new("58.1.0"),
            "rustc" => manifest.rustc_version = Str::new("rustc 1.94.0"),
            "rdf-fusion" => manifest.rdf_fusion_version = Str::new("0.1.0"),
            "encodings" => manifest.encodings = other_encodings,
            "plan-format" => manifest.plan_format += 1,
            "stable" => manifest.tier = Tier::Stable as u32,
            _ => {}
        }
        manifest
    })
}

fn register(registrar: &mut Registrar, services: Arc<dyn HostServices>) -> Result<()> {
    match fault().as_str() {
        "register-panic" => panic!("panic in register"),
        "register-error" => return plan_err!("The license is missing"),
        _ => {}
    }
    register_scalar(registrar, "fault-panic", 1, |_| panic!("panic in function"));
    register_scalar(registrar, "fault-error", 1, |_| {
        exec_err!("error in function")
    });
    register_scalar(registrar, "fault-length", 1, |args| {
        // Returns too few rows.
        let array = args.get(0);
        let encoding = Arc::clone(array.encoding());
        let array = array.into_array_ref();
        encoding.try_new_array(array.slice(0, array.len().saturating_sub(1)))
    });
    let factory = Arc::new(FaultFactory { services });
    registrar.indexes.push(("faults".to_owned(), factory));
    Ok(())
}

/// An index gets the encoding of the storage, which is required for returning terms.
struct FaultFactory {
    services: Arc<dyn HostServices>,
}

#[async_trait]
impl IndexFactory for FaultFactory {
    async fn create(
        &self,
        environment: Environment,
        encoding: QuadStorageEncoding,
        _: &str,
    ) -> Result<Index> {
        let source = FaultSource {
            environment,
            services: Arc::clone(&self.services),
            terms: Terms::try_new(encoding)?,
        };
        Ok(Index {
            maintainer: Arc::new(AlwaysCurrent),
            source: Arc::new(source),
            rule: Arc::new(FaultRule),
        })
    }
}

#[derive(Debug)]
struct AlwaysCurrent;

#[async_trait]
impl IndexMaintainer for AlwaysCurrent {
    fn version(&self) -> Option<u64> {
        Some(u64::MAX)
    }

    async fn apply(
        &self,
        _: u64,
        _: SendableRecordBatchStream,
        _: SendableRecordBatchStream,
    ) -> Result<bool> {
        Ok(true)
    }

    async fn rebuild(&self, _: u64, _: SendableRecordBatchStream) -> Result<()> {
        Ok(())
    }
}

/// Matches `?variable fault:kind []`.
#[derive(Debug)]
struct FaultRule;

impl BgpRule for FaultRule {
    fn rewrite(&self, bgp: &BgpView) -> Result<Vec<BgpReplacement>> {
        let prefix = format!("<{NAMESPACE}");
        let patterns = simple_patterns(bgp).into_iter();
        Ok(patterns
            .filter_map(|pattern| {
                let fault = pattern.predicate.strip_prefix(&prefix)?.strip_suffix('>')?;
                assert_ne!(fault, "rule-panic", "panic in rule");
                let mut variable = pattern.subject[1..].to_owned();
                let payload = format!("{variable} {fault}").into_bytes();
                if fault == "missing-variable" {
                    variable = "other".to_owned();
                }
                Some(BgpReplacement {
                    patterns: vec![pattern.idx],
                    filters: Vec::new(),
                    source: String::new(),
                    payload,
                    variables: vec![variable],
                    required: true,
                })
            })
            .collect())
    }
}

struct FaultSource {
    environment: Environment,
    services: Arc<dyn HostServices>,
    terms: Terms,
}

impl Debug for FaultSource {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str("FaultSource")
    }
}

#[async_trait]
impl ScanSource for FaultSource {
    async fn plan(&self, request: ScanRequest) -> Result<Option<Arc<dyn Scan>>> {
        let payload = String::from_utf8_lossy(&request.payload).into_owned();
        let (variable, fault) = payload.split_once(' ').unwrap_or_default();
        assert_ne!(fault, "plan-panic", "panic in plan");
        let predicate = self.terms.constant("<http://example.org/value>").await?;
        let Some(value) = predicate else {
            return exec_err!("The test data is missing");
        };
        let value = self.terms.to_array(std::iter::repeat_n(&value, 100))?;
        let variable = match fault {
            "wrong-schema" => "other".to_owned(),
            _ => variable.to_owned(),
        };
        let schema = self.terms.schema([&variable]);
        Ok(Some(Arc::new(FaultScan {
            fault: fault.to_owned(),
            batch: RecordBatch::try_new(schema, vec![value])?,
            environment: self.environment.clone(),
            services: Arc::clone(&self.services),
            filters: Vec::new(),
        })))
    }
}

#[derive(Clone, Debug)]
struct FaultScan {
    fault: String,
    batch: RecordBatch,
    environment: Environment,
    services: Arc<dyn HostServices>,
    filters: Vec<ScanFilter>,
}

#[async_trait]
impl Scan for FaultScan {
    fn description(&self) -> String {
        format!("FaultScan: {}", self.fault)
    }

    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.batch.schema()
    }

    async fn bind(&self, pushdown: Pushdown) -> Result<Arc<dyn BoundScan>> {
        assert_ne!(self.fault, "bind-panic", "panic in bind");
        Ok(Arc::new(Self {
            filters: pushdown.filters,
            ..self.clone()
        }))
    }
}

const WAIT_TIMEOUT: Duration = Duration::from_millis(300);

fn evaluate(filters: &[ScanFilter], batch: &RecordBatch) -> Result<RecordBatch> {
    let mut batch = batch.clone();
    for filter in filters {
        let mask = filter.expr.evaluate(&batch)?;
        let mask = mask.into_array(batch.num_rows())?;
        batch = filter_record_batch(&batch, mask.as_boolean())?;
    }
    Ok(batch)
}

thread_local! {
    static CALLS: Cell<usize> = const { Cell::new(0) };
}

impl BoundScan for FaultScan {
    fn execute(&self, _: usize) -> Result<SendableRecordBatchStream> {
        let batch = self.batch.clone();
        let schema = self.batch.schema();
        let stream = match self.fault.as_str() {
            "stream-panic" => stream::iter([Ok(batch)])
                .chain(stream::once(async { panic!("panic in stream") }))
                .boxed(),
            "stream-error" => {
                stream::iter([Ok(batch), exec_err!("error in stream")]).boxed()
            }
            // Never ends. The reservation shows the host whether the stream still exists.
            "endless" => {
                let pool = &self.environment.runtime_env.memory_pool;
                let reservation = MemoryConsumer::new("faulty").register(pool);
                reservation.try_grow(1)?;
                stream::repeat(batch)
                    .then(move |batch| {
                        let _reservation = &reservation;
                        async move {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                            Ok(batch)
                        }
                    })
                    .boxed()
            }
            // Uses the timer and tasks of the runtime of this library. The wakeups must reach the
            // runtime of the host.
            "tokio" => stream::iter(0..5)
                .then(move |_| {
                    let batch = batch.clone();
                    async move {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                        #[expect(clippy::disallowed_methods, reason = "Only for tests")]
                        let task = tokio::task::spawn_blocking(move || batch);
                        let batch = task.await;
                        batch.map_err(|error| {
                            datafusion::common::exec_datafusion_err!("{error}")
                        })
                    }
                })
                .boxed(),
            // Exceeds the memory limit of the host.
            "memory" => {
                let pool = &self.environment.runtime_env.memory_pool;
                let reservation = MemoryConsumer::new("faulty").register(pool);
                stream::iter(0..)
                    .map(move |_| {
                        reservation.try_grow(1024 * 1024)?;
                        Ok(batch.clone())
                    })
                    .boxed()
            }
            // Checks for a new version of the filters before each batch.
            "live-filter" => {
                let filters = self.filters.clone();
                stream::repeat(batch)
                    .map(move |batch| {
                        for live in filters.iter().filter_map(|f| f.live.as_ref()) {
                            live.refresh();
                        }
                        evaluate(&filters, &batch)
                    })
                    .boxed()
            }
            // Waits for complete filters, but not forever.
            "wait-for-filter" => {
                let filters = self.filters.clone();
                stream::once(async move {
                    for live in filters.iter().filter_map(|f| f.live.as_ref()) {
                        let wait = live.wait_complete();
                        // Without the filter, the scan returns all rows.
                        let _ = tokio::time::timeout(WAIT_TIMEOUT, wait).await;
                    }
                    evaluate(&filters, &batch)
                })
                .boxed()
            }
            "logging" => {
                tracing::error!("message of the extension via tracing");
                self.services
                    .log(0, "faulty", "message of the extension via the host");
                CALLS.set(CALLS.get() + 1);
                stream::iter([Ok(batch)]).boxed()
            }
            fault => return exec_err!("Unknown fault {fault}"),
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
