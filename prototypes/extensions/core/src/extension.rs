//! The registration of extensions that only use this crate.

use crate::abi::{ABI_VERSION, HostApi, MAGIC, Manifest, Str, Tier, interfaces, status};
use crate::http::{FfiHttpHandler, HttpHandler};
use crate::object::{FfiError, panic_message};
use std::mem::ManuallyDrop;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

pub const RDF_FUSION_VERSION: &str = env!("RF_RDF_FUSION_VERSION");
pub const RUSTC_VERSION: &str = env!("RF_RUSTC_VERSION");
pub const TARGET: &str = env!("RF_TARGET");

/// The handlers of an extension with their names.
pub type Handlers = Vec<(String, Arc<dyn HttpHandler>)>;

/// The function that an extension implements.
pub type RegisterFn = fn() -> Result<Handlers, FfiError>;

/// Implements [`Manifest::register`] for an extension.
///
/// # Safety
/// `host` must point to a valid [`HostApi`].
pub unsafe fn export(host: *const HostApi, register: RegisterFn) -> u32 {
    let host = unsafe { &*host };
    let result = catch_unwind(AssertUnwindSafe(|| {
        for (name, handler) in register()? {
            let item = ManuallyDrop::new(FfiHttpHandler::new(handler));
            let result = unsafe {
                (host.register)(
                    host.context,
                    Str::new(interfaces::HTTP),
                    Str::new(&name),
                    std::ptr::from_ref(&item).cast(),
                )
            };
            if result != status::OK {
                drop(ManuallyDrop::into_inner(item));
                return Err(FfiError::from(match result {
                    status::UNKNOWN_INTERFACE => {
                        format!("The host does not support '{}'", interfaces::HTTP)
                    }
                    _ => format!("The host rejected the handler '{name}'"),
                }));
            }
        }
        Ok(())
    }));
    let message = match result {
        Ok(Ok(())) => return status::OK,
        Ok(Err(error)) => error.to_string(),
        Err(panic) => format!("panic: {}", panic_message(panic)),
    };
    unsafe { (host.error)(host.context, Str::new(&message)) };
    status::ERROR
}

pub const fn manifest(
    name: &str,
    version: &str,
    register: unsafe extern "C" fn(*const HostApi) -> u32,
) -> Manifest {
    /// The stable tier does not exchange encoded terms.
    unsafe extern "C" fn encodings(out: *mut u64) {
        unsafe { out.write(0) };
    }
    Manifest {
        magic: MAGIC,
        abi_version: ABI_VERSION,
        struct_size: size_of::<Manifest>() as u32,
        tier: Tier::Stable as u32,
        plan_format: 0,
        name: Str::new(name),
        version: Str::new(version),
        rdf_fusion_version: Str::new(RDF_FUSION_VERSION),
        datafusion_version: Str::new(""),
        arrow_version: Str::new(""),
        rustc_version: Str::new(RUSTC_VERSION),
        target: Str::new(TARGET),
        encodings,
        register,
    }
}

/// Defines the entry point of an extension that only provides HTTP handlers.
#[macro_export]
macro_rules! export_web_extension {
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
