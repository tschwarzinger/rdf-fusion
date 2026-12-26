//! The registration of extensions.
//!
//! An extension fills a [`Registrar`]. If it is compiled in, the host uses the registered objects
//! directly. If it is loaded at runtime, [`export`] passes each object to the host via
//! [`HostApi::register`](crate::abi::HostApi), and [`import`] wraps it such that the host gets a
//! [`Registrar`] as well. The rest of the host is the same for both cases.

use crate::abi::{HostApi, Str, TextFunction, interfaces, status};
use crate::context::{
    FfiHostServices, FfiPlanContext, ForeignHostServices, HostServices, PlanContext,
};
use crate::encodings::{FfiFamily, import_family};
use crate::functions::{
    AggregateFactory, CallMode, FfiAggregateFactory, FfiScalarFactory, ScalarFactory,
    WithFamilies, import_aggregate, import_scalar, import_text_function,
};
use crate::http::{FfiHttpHandler, ForeignHttpHandler, HttpHandler};
use crate::index::{FfiIndexFactory, ForeignIndexFactory, IndexFactory};
use crate::object::catch;
use crate::object_store::{
    FfiObjectStoreFactory, ForeignObjectStoreFactory, ObjectStoreFactory,
};
use crate::physical_codec::{FfiOperator, ForeignOperator, Operator};
use crate::rules::{
    BgpRule, FfiBgpRule, FfiPhysicalRule, FfiPlanRuleFactory, FfiPlannerFactory,
    FfiQueryLanguage, ForeignBgpRule, ForeignPhysicalRule, ForeignPlanRule,
    ForeignPlanner, ForeignQueryLanguage, PhysicalRule, PhysicalRuleMode,
    PlanRuleFactory, QueryLanguage, QueryPlannerExtension,
};
use crate::scan::{FfiScanSource, ForeignScanSource, ScanSource};
use crate::storage::{
    CommitValidator, FfiCommitValidator, FfiStorageFactory, ForeignCommitValidator,
    ForeignStorageFactory, ScanTransport, StorageFactory,
};
use datafusion::common::{exec_datafusion_err, plan_err};
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::typed_family::TypedFamilyRef;
use std::collections::HashMap;
use std::ffi::c_void;
use std::sync::Arc;

pub type PlannerFactory =
    Arc<dyn Fn(&PlanContext) -> DFResult<Arc<dyn QueryPlannerExtension>> + Send + Sync>;
pub type PhysicalRuleFactory =
    Arc<dyn Fn(&PlanContext) -> DFResult<PhysicalRule> + Send + Sync>;
pub type ValidatorFactory =
    Arc<dyn Fn(&PlanContext) -> DFResult<Arc<dyn CommitValidator>> + Send + Sync>;

/// Everything that extensions can provide, each with a name.
#[derive(Clone, Default)]
pub struct Registrar {
    pub typed_families: Vec<TypedFamilyRef>,
    pub scalar_functions: Vec<(String, ScalarFactory)>,
    pub aggregate_functions: Vec<(String, AggregateFactory)>,
    pub scan_sources: Vec<(String, Arc<dyn ScanSource>)>,
    pub bgp_rules: Vec<(String, Arc<dyn BgpRule>)>,
    pub plan_rules: Vec<(String, PlanRuleFactory)>,
    pub operators: Vec<(String, Arc<dyn Operator>)>,
    pub physical_rules: Vec<(String, PhysicalRuleFactory)>,
    pub physical_planners: Vec<(String, PlannerFactory)>,
    pub query_languages: Vec<(String, Arc<dyn QueryLanguage>)>,
    pub storages: Vec<(String, Arc<dyn StorageFactory>)>,
    pub object_stores: Vec<(String, Arc<dyn ObjectStoreFactory>)>,
    pub indexes: Vec<(String, Arc<dyn IndexFactory>)>,
    pub commit_validators: Vec<(String, ValidatorFactory)>,
    pub http_handlers: Vec<(String, Arc<dyn HttpHandler>)>,
}

/// The function that an extension implements.
pub type RegisterFn = fn(&mut Registrar, Arc<dyn HostServices>) -> DFResult<()>;

/// How the host uses the interfaces that have multiple implementations.
#[derive(Clone, Copy, Debug)]
pub struct ImportOptions {
    pub call_mode: CallMode,
    pub transport: ScanTransport,
    pub physical_rules: PhysicalRuleMode,
}

impl Default for ImportOptions {
    fn default() -> Self {
        Self {
            call_mode: CallMode::Kernel,
            transport: ScanTransport::default(),
            physical_rules: PhysicalRuleMode::Protobuf,
        }
    }
}

//
// Extension -> host
//

/// Implements [`Manifest::register`](crate::abi::Manifest) for an extension.
///
/// # Safety
/// `host` must point to a valid [`HostApi`].
pub unsafe fn export(host: *const HostApi, register: RegisterFn) -> u32 {
    let host = unsafe { &*host };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut registrar = Registrar::default();
        register(&mut registrar, host_services(host)?)?;
        Exporter(host).export(registrar)
    }));
    let message = match result {
        Ok(Ok(())) => return status::OK,
        Ok(Err(error)) => error.strip_backtrace(),
        Err(panic) => format!("panic: {}", crate::object::panic_message(panic)),
    };
    unsafe { (host.error)(host.context, Str::new(&message)) };
    status::ERROR
}

fn host_services(host: &HostApi) -> DFResult<Arc<dyn HostServices>> {
    let mut services = std::mem::MaybeUninit::<FfiHostServices>::uninit();
    let result = unsafe {
        (host.service)(
            host.context,
            Str::new(interfaces::HOST_SERVICES),
            services.as_mut_ptr().cast(),
        )
    };
    match result {
        status::OK => Ok(Arc::new(ForeignHostServices(unsafe {
            services.assume_init()
        }))),
        _ => plan_err!("The host does not provide {}", interfaces::HOST_SERVICES),
    }
}

struct Exporter<'a>(&'a HostApi);

impl Exporter<'_> {
    fn item<T>(&self, interface: &str, name: &str, item: T) -> DFResult<()> {
        let item = std::mem::ManuallyDrop::new(item);
        let result = unsafe {
            (self.0.register)(
                self.0.context,
                Str::new(interface),
                Str::new(name),
                std::ptr::from_ref(&item).cast(),
            )
        };
        if result == status::OK {
            return Ok(());
        }
        drop(std::mem::ManuallyDrop::into_inner(item));
        match result {
            status::UNKNOWN_INTERFACE => plan_err!(
                "The host does not support '{interface}', which is required for '{name}'"
            ),
            _ => plan_err!("The host rejected '{name}' ({interface})"),
        }
    }

    fn export(&self, registrar: Registrar) -> DFResult<()> {
        let families: Arc<[TypedFamilyRef]> = registrar.typed_families.into();
        for family in families.iter() {
            let name = family.family_id().to_string();
            let family = FfiFamily::new(family.clone());
            self.item(interfaces::TYPED_FAMILY, &name, family)?;
        }

        macro_rules! export {
            ($field:ident, $interface:ident, |$item:ident| $convert:expr) => {
                for (name, $item) in registrar.$field {
                    self.item(interfaces::$interface, &name, $convert)?;
                }
            };
        }
        macro_rules! with_families {
            ($item:expr) => {
                WithFamilies {
                    inner: $item,
                    families: Arc::clone(&families),
                }
            };
        }
        export!(scalar_functions, SCALAR_FUNCTION, |item| {
            FfiScalarFactory::new(with_families!(item))
        });
        export!(aggregate_functions, AGGREGATE_FUNCTION, |item| {
            FfiAggregateFactory::new(with_families!(item))
        });
        export!(scan_sources, SCAN_SOURCE, |item| FfiScanSource::new(item));
        export!(bgp_rules, BGP_RULE, |item| FfiBgpRule::new(item));
        export!(plan_rules, PLAN_RULE, |item| {
            FfiPlanRuleFactory::new(with_families!(item))
        });
        export!(operators, OPERATOR, |item| FfiOperator::new(item));
        export!(physical_rules, PHYSICAL_RULE, |item| {
            FfiPhysicalRule::new(with_families!(item))
        });
        export!(physical_planners, PHYSICAL_PLANNER, |item| {
            FfiPlannerFactory::new(with_families!(item))
        });
        export!(query_languages, QUERY_LANGUAGE, |item| {
            FfiQueryLanguage::new(item)
        });
        export!(storages, STORAGE, |item| FfiStorageFactory::new(item));
        export!(object_stores, OBJECT_STORE, |item| {
            FfiObjectStoreFactory::new(item)
        });
        export!(indexes, INDEX, |item| FfiIndexFactory::new(item));
        export!(commit_validators, COMMIT_VALIDATOR, |item| {
            FfiCommitValidator::new(with_families!(item))
        });
        export!(http_handlers, HTTP, |item| FfiHttpHandler::new(item));
        Ok(())
    }
}

/// Defines the entry point of an extension.
///
/// ```ignore
/// rdf_fusion_ext_sdk::export_extension!("my-extension", register);
/// ```
///
/// Only use this macro in a crate of type `cdylib`. Two extensions with an entry point could not be
/// linked statically into the same binary.
#[macro_export]
macro_rules! export_extension {
    ($name:expr, $register:path) => {
        unsafe extern "C" fn rdf_fusion_register(
            host: *const $crate::abi::HostApi,
        ) -> u32 {
            unsafe { $crate::extension::export(host, $register) }
        }

        static RDF_FUSION_MANIFEST: $crate::abi::Manifest = $crate::extension::manifest(
            $name,
            env!("CARGO_PKG_VERSION"),
            rdf_fusion_register,
        );

        #[unsafe(no_mangle)]
        pub extern "C" fn rdf_fusion_extension_entry() -> *const $crate::abi::Manifest {
            &RDF_FUSION_MANIFEST
        }
    };
}

pub use rdf_fusion_ext_core::extension::{RDF_FUSION_VERSION, RUSTC_VERSION, TARGET};
pub const ARROW_VERSION: &str = arrow::ARROW_VERSION;

pub const fn manifest(
    name: &str,
    version: &str,
    register: unsafe extern "C" fn(*const HostApi) -> u32,
) -> crate::abi::Manifest {
    unsafe extern "C" fn encodings(out: *mut u64) {
        let fingerprint = catch(crate::encodings::fingerprint);
        unsafe { out.write(fingerprint) };
    }
    crate::abi::Manifest {
        magic: crate::abi::MAGIC,
        abi_version: crate::abi::ABI_VERSION,
        struct_size: size_of::<crate::abi::Manifest>() as u32,
        tier: crate::abi::Tier::DataFusion as u32,
        plan_format: crate::abi::PLAN_FORMAT,
        name: Str::new(name),
        version: Str::new(version),
        rdf_fusion_version: Str::new(RDF_FUSION_VERSION),
        datafusion_version: Str::new(datafusion::DATAFUSION_VERSION),
        arrow_version: Str::new(ARROW_VERSION),
        rustc_version: Str::new(RUSTC_VERSION),
        target: Str::new(TARGET),
        encodings,
        register,
    }
}

//
// Host -> extension
//

/// Imports `item` into the `registrar` of the host. Returns `false` for unknown interfaces.
///
/// # Safety
/// `item` must point to the struct that belongs to the `interface`. The ownership of the struct is
/// transferred if the result is `Ok(true)`.
pub unsafe fn import(
    registrar: &mut Registrar,
    options: ImportOptions,
    interface: &str,
    name: &str,
    item: *const c_void,
) -> DFResult<bool> {
    macro_rules! read {
        ($type:ty) => {
            unsafe { item.cast::<$type>().read() }
        };
    }
    let name = name.to_owned();
    // All families have to be known before a function is created. As the functions are created after
    // the registration, they are passed when the context is created.
    match interface {
        interfaces::TEXT_FUNCTION => {
            let function = read!(TextFunction);
            let iri = name.clone();
            let factory: ScalarFactory = Arc::new(move |context| {
                Ok(import_text_function(&iri, function, context.encodings()))
            });
            registrar.scalar_functions.push((name, factory));
        }
        interfaces::TYPED_FAMILY => {
            let family = std::mem::ManuallyDrop::new(read!(FfiFamily));
            registrar
                .typed_families
                .push(import_family(FfiFamily::clone(&family))?);
            drop(std::mem::ManuallyDrop::into_inner(family));
        }
        interfaces::SCALAR_FUNCTION => {
            let factory = read!(FfiScalarFactory);
            let factory: ScalarFactory = Arc::new(move |context| {
                let families = extension_families(context);
                import_scalar(&factory, context, &families, options.call_mode)
            });
            registrar.scalar_functions.push((name, factory));
        }
        interfaces::AGGREGATE_FUNCTION => {
            let factory = read!(FfiAggregateFactory);
            let factory: AggregateFactory = Arc::new(move |context| {
                import_aggregate(&factory, context, &extension_families(context))
            });
            registrar.aggregate_functions.push((name, factory));
        }
        interfaces::SCAN_SOURCE => {
            let source = Arc::new(ForeignScanSource(read!(FfiScanSource)));
            registrar.scan_sources.push((name, source));
        }
        interfaces::BGP_RULE => {
            let rule = Arc::new(ForeignBgpRule(read!(FfiBgpRule)));
            registrar.bgp_rules.push((name, rule));
        }
        interfaces::PLAN_RULE => {
            let factory = read!(FfiPlanRuleFactory);
            let factory: PlanRuleFactory = Arc::new(move |context| {
                let families = extension_families(context);
                Ok(Arc::new(ForeignPlanRule::try_new(
                    &factory, context, &families,
                )?))
            });
            registrar.plan_rules.push((name, factory));
        }
        interfaces::OPERATOR => {
            let operator = Arc::new(ForeignOperator(read!(FfiOperator)));
            registrar.operators.push((name, operator));
        }
        interfaces::PHYSICAL_RULE => {
            let rule = read!(FfiPhysicalRule);
            // Operators must be registered before the rules that use them.
            let operators: HashMap<_, _> = registrar.operators.iter().cloned().collect();
            let factory: PhysicalRuleFactory = Arc::new(move |context| {
                let ffi = FfiPlanContext::new(context, &extension_families(context));
                if options.physical_rules == PhysicalRuleMode::Opaque {
                    let rule = unsafe { (rule.opaque)(&rule, ffi) }.into_result()?;
                    return Ok((&rule).into());
                }
                Ok(Arc::new(ForeignPhysicalRule {
                    inner: unsafe { (rule.create)(&rule, ffi) }.into_result()?,
                    context: context.clone(),
                    operators: operators.clone(),
                }))
            });
            registrar.physical_rules.push((name, factory));
        }
        interfaces::PHYSICAL_PLANNER => {
            let factory = read!(FfiPlannerFactory);
            let factory: PlannerFactory = Arc::new(move |context| {
                let families = extension_families(context);
                Ok(Arc::new(ForeignPlanner::try_new(
                    &factory, context, &families,
                )?))
            });
            registrar.physical_planners.push((name, factory));
        }
        interfaces::QUERY_LANGUAGE => {
            let language = Arc::new(ForeignQueryLanguage(read!(FfiQueryLanguage)));
            registrar.query_languages.push((name, language));
        }
        interfaces::STORAGE => {
            let factory = Arc::new(ForeignStorageFactory {
                inner: read!(FfiStorageFactory),
                transport: options.transport,
            });
            registrar.storages.push((name, factory));
        }
        interfaces::OBJECT_STORE => {
            let factory =
                Arc::new(ForeignObjectStoreFactory(read!(FfiObjectStoreFactory)));
            registrar.object_stores.push((name, factory));
        }
        interfaces::INDEX => {
            let factory = Arc::new(ForeignIndexFactory(read!(FfiIndexFactory)));
            registrar.indexes.push((name, factory));
        }
        interfaces::COMMIT_VALIDATOR => {
            let factory = read!(FfiCommitValidator);
            let factory: ValidatorFactory = Arc::new(move |context| {
                let ffi = FfiPlanContext::new(context, &extension_families(context));
                let inner = unsafe { (factory.create)(&factory, ffi) }.into_result()?;
                Ok(Arc::new(ForeignCommitValidator {
                    inner,
                    state: Arc::new(context.environment.session_state()),
                }))
            });
            registrar.commit_validators.push((name, factory));
        }
        interfaces::HTTP => {
            let handler = Arc::new(ForeignHttpHandler(read!(FfiHttpHandler)));
            registrar.http_handlers.push((name, handler));
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// The families that are not part of RDF Fusion.
fn extension_families(context: &PlanContext) -> Vec<TypedFamilyRef> {
    use rdf_fusion_encoding::typed_family::TypedFamilyId;
    context
        .encodings()
        .typed_family()
        .type_families()
        .iter()
        .filter(|family| matches!(family.family_id(), TypedFamilyId::Extension(_)))
        .cloned()
        .collect()
}

/// Copies the message of a failed registration.
pub fn registration_error(
    name: &str,
    message: Option<String>,
) -> datafusion::common::DataFusionError {
    exec_datafusion_err!(
        "The extension '{name}' could not be registered: {}",
        message.unwrap_or_else(|| "unknown error".to_owned())
    )
}
