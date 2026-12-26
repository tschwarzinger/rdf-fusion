//! What the extension knows about the host.

use crate::data::FfiOption;
use crate::encodings::FfiEncodings;
use crate::ffi_object;
use crate::object::FfiResult;
use crate::object_store::{FfiObjectStore, ForeignObjectStore};
use datafusion::common::{DataFusionError, exec_datafusion_err};
use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SessionState, SessionStateBuilder, TaskContext};
use datafusion::functions_aggregate::first_last::FirstValue;
use datafusion::logical_expr::AggregateUDF;
use datafusion::prelude::SessionConfig;
use object_store::ObjectStore;
use rdf_fusion_common::DFResult;
use rdf_fusion_common::config::RdfFusionOptions;
use rdf_fusion_encoding::typed_family::TypedFamilyRef;
use rdf_fusion_encoding::{QuadStorageEncoding, RdfFusionEncodings};
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_functions::registry::DefaultRdfFusionFunctionRegistry;
use stabby::string::String as SString;
use stabby::vec::Vec as SVec;
use std::fmt::Debug;
use std::sync::Arc;
use url::Url;

/// The services that the host provides to extensions at any time.
pub trait HostServices: Debug + Send + Sync {
    /// The configuration of the session as key-value pairs.
    fn config_entries(&self) -> Vec<(String, String)>;

    /// The memory pool of the host, such that extensions respect its memory limit.
    fn memory_pool(&self) -> Arc<dyn MemoryPool>;

    /// An object store that has been registered at the host.
    fn object_store(&self, url: &Url) -> DFResult<Arc<dyn ObjectStore>>;

    /// Forwards a log message. The global subscriber of `tracing` is not shared by libraries.
    fn log(&self, level: u32, target: &str, message: &str);
}

ffi_object! {
    FfiHostServices for Arc<dyn HostServices> {
        fn config_entries(this) -> FfiResult<SVec<FfiEntry>> {
            FfiResult::Ok(
                this.config_entries()
                    .iter()
                    .map(|(key, value)| FfiEntry {
                        key: key.as_str().into(),
                        value: value.as_str().into(),
                    })
                    .collect(),
            )
        }
        fn try_grow(this, bytes: u64) -> FfiResult<()> {
            let pool = this.memory_pool();
            pool.try_grow(&reservation(&pool), bytes as usize).into()
        }
        fn grow(this, bytes: u64) -> () {
            let pool = this.memory_pool();
            pool.grow(&reservation(&pool), bytes as usize);
        }
        fn shrink(this, bytes: u64) -> () {
            let pool = this.memory_pool();
            pool.shrink(&reservation(&pool), bytes as usize);
        }
        fn reserved(this) -> u64 {
            this.memory_pool().reserved() as u64
        }
        fn object_store(this, url: SString) -> FfiResult<FfiObjectStore> {
            Url::parse(url.as_ref())
                .map_err(|error| exec_datafusion_err!("Invalid URL: {error}"))
                .and_then(|url| this.object_store(&url))
                .map(FfiObjectStore::new)
                .into()
        }
        fn log(this, level: u32, target: SString, message: SString) -> () {
            this.log(level, target.as_ref(), message.as_ref());
        }
    }
}

/// Pools identify consumers by their reservation. All extensions share one consumer per call, so
/// fair pools cannot distinguish between them.
fn reservation(pool: &Arc<dyn MemoryPool>) -> MemoryReservation {
    datafusion::execution::memory_pool::MemoryConsumer::new("extension").register(pool)
}

#[repr(C)]
#[derive(Clone, Debug)]
pub struct FfiEntry {
    pub key: SString,
    pub value: SString,
}

#[derive(Debug)]
pub struct ForeignHostServices(pub FfiHostServices);

#[derive(Debug)]
struct ForeignMemoryPool(FfiHostServices);

impl std::fmt::Display for ForeignMemoryPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ForeignMemoryPool")
    }
}

impl MemoryPool for ForeignMemoryPool {
    fn name(&self) -> &str {
        "foreign"
    }

    fn grow(&self, _: &MemoryReservation, additional: usize) {
        unsafe { (self.0.grow)(&self.0, additional as u64) }
    }

    fn shrink(&self, _: &MemoryReservation, shrink: usize) {
        unsafe { (self.0.shrink)(&self.0, shrink as u64) }
    }

    fn try_grow(&self, _: &MemoryReservation, additional: usize) -> DFResult<()> {
        unsafe { (self.0.try_grow)(&self.0, additional as u64) }.into_result()
    }

    fn reserved(&self) -> usize {
        unsafe { (self.0.reserved)(&self.0) as usize }
    }
}

impl HostServices for ForeignHostServices {
    fn config_entries(&self) -> Vec<(String, String)> {
        unsafe { (self.0.config_entries)(&self.0) }
            .into_result()
            .map(|entries| {
                entries
                    .iter()
                    .map(|entry| (entry.key.to_string(), entry.value.to_string()))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn memory_pool(&self) -> Arc<dyn MemoryPool> {
        Arc::new(ForeignMemoryPool(self.0.clone()))
    }

    fn object_store(&self, url: &Url) -> DFResult<Arc<dyn ObjectStore>> {
        let store = unsafe { (self.0.object_store)(&self.0, url.as_str().into()) };
        Ok(Arc::new(ForeignObjectStore(store.into_result()?)))
    }

    fn log(&self, level: u32, target: &str, message: &str) {
        unsafe { (self.0.log)(&self.0, level, target.into(), message.into()) }
    }
}

/// The environment of an extension for its own DataFusion plans.
///
/// `datafusion-ffi` creates a new session with a default runtime environment for each execution. An
/// extension instead creates its environment once. It has its own caches, but uses the memory pool
/// and the configuration of the host.
#[derive(Clone, Debug)]
pub struct Environment {
    pub services: Arc<dyn HostServices>,
    pub config: SessionConfig,
    pub runtime_env: Arc<RuntimeEnv>,
}

impl Environment {
    pub fn try_new(services: Arc<dyn HostServices>) -> DFResult<Self> {
        let mut config = SessionConfig::new();
        config
            .options_mut()
            .extensions
            .insert(RdfFusionOptions::default());
        for (key, value) in services.config_entries() {
            // Options of the host that this version of the extension does not know are ignored.
            let _ = config.options_mut().set(&key, &value);
        }
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(services.memory_pool())
            .build_arc()?;
        // The same default as in `rdf_fusion_execution::default_runtime_env_builder`. Without it,
        // each read of a local file waits for a blocking thread.
        #[cfg(unix)]
        runtime_env.register_object_store(
            &Url::parse("file:///").expect("Valid URL"),
            Arc::new(
                rdf_fusion_storage::os_page_cache::OsPageCacheObjectStore::default(),
            ),
        );
        Ok(Self {
            services,
            config,
            runtime_env,
        })
    }

    pub fn session_state(&self) -> SessionState {
        SessionStateBuilder::new()
            .with_config(self.config.clone())
            .with_runtime_env(Arc::clone(&self.runtime_env))
            .with_default_features()
            .build()
    }
}

/// The information for functions and planners.
#[derive(Clone, Debug)]
pub struct PlanContext {
    pub view: RdfFusionContextView,
    pub environment: Environment,
    /// Contains all functions of the host that the extension knows.
    pub task_context: Arc<TaskContext>,
}

impl PlanContext {
    pub fn new(view: RdfFusionContextView, environment: Environment) -> Self {
        let state = SessionStateBuilder::new()
            .with_config(environment.config.clone())
            .with_runtime_env(Arc::clone(&environment.runtime_env))
            .with_scalar_functions(view.functions().udfs())
            .with_aggregate_functions(
                view.functions()
                    .udafs()
                    .into_iter()
                    .chain([Arc::new(AggregateUDF::from(FirstValue::new()))])
                    .collect(),
            )
            .build();
        Self {
            view,
            environment,
            task_context: state.task_ctx(),
        }
    }

    pub fn encodings(&self) -> &RdfFusionEncodings {
        self.view.encodings()
    }
}

#[repr(C)]
pub struct FfiPlanContext {
    encodings: FfiEncodings,
    storage_encoding: u32,
    services: FfiHostServices,
    reserved: FfiOption<SVec<u8>>,
}

impl FfiPlanContext {
    pub fn new(context: &PlanContext, families: &[TypedFamilyRef]) -> Self {
        Self {
            encodings: FfiEncodings::new(families, context.encodings()),
            storage_encoding: export_storage_encoding(context.view.storage_encoding()),
            services: FfiHostServices::new(Arc::clone(&context.environment.services)),
            reserved: FfiOption::None,
        }
    }

    pub fn import(self, own_families: &[TypedFamilyRef]) -> DFResult<PlanContext> {
        let encodings = self.encodings.import(own_families)?;
        let storage_encoding =
            import_storage_encoding(self.storage_encoding, &encodings)?;
        let registry = DefaultRdfFusionFunctionRegistry::new(encodings.clone());
        let view =
            RdfFusionContextView::new(Arc::new(registry), encodings, storage_encoding);
        let services = Arc::new(ForeignHostServices(self.services));
        Ok(PlanContext::new(view, Environment::try_new(services)?))
    }
}

pub fn export_storage_encoding(encoding: &QuadStorageEncoding) -> u32 {
    match encoding {
        QuadStorageEncoding::PlainTerm => 0,
        QuadStorageEncoding::String => 1,
        QuadStorageEncoding::ObjectId(_) => 2,
    }
}

fn import_storage_encoding(
    encoding: u32,
    encodings: &RdfFusionEncodings,
) -> DFResult<QuadStorageEncoding> {
    match (encoding, encodings.object_id()) {
        (0, _) => Ok(QuadStorageEncoding::PlainTerm),
        (1, _) => Ok(QuadStorageEncoding::String),
        (2, Some(encoding)) => Ok(QuadStorageEncoding::ObjectId(Arc::clone(encoding))),
        _ => Err(DataFusionError::Plan(format!(
            "Unknown storage encoding: {encoding}"
        ))),
    }
}
