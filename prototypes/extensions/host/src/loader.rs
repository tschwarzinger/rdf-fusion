//! Loads native libraries and checks their compatibility.

use datafusion::common::DataFusionError;
use rdf_fusion_ext_sdk::abi::{
    ABI_VERSION, ENTRY_POINT, EntryPoint, HostApi, MAGIC, Manifest, PLAN_FORMAT, Str,
    Tier, interfaces, status,
};
use rdf_fusion_ext_sdk::context::{FfiHostServices, HostServices};
use rdf_fusion_ext_sdk::extension::{
    ARROW_VERSION, ImportOptions, RDF_FUSION_VERSION, RUSTC_VERSION, Registrar, TARGET,
    import, registration_error,
};
use std::ffi::c_void;
use std::fmt::{Display, Formatter};
use std::mem::offset_of;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Which extensions the host accepts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Policy {
    /// Accepts extensions of another RDF Fusion version if everything that is exchanged via FFI
    /// matches.
    #[default]
    Compatible,
    /// Requires the same RDF Fusion version and the same compiler, similar to the C++ extensions of
    /// DuckDB.
    Exact,
}

#[derive(Debug)]
pub enum LoadError {
    /// The dynamic linker rejected the file (e.g., as it is for another platform).
    Library(PathBuf, libloading::Error),
    /// The library is not an extension.
    NoExtension(PathBuf, String),
    Incompatible {
        path: PathBuf,
        name: String,
        mismatches: Vec<Mismatch>,
    },
    Registration(DataFusionError),
}

/// A value of the manifest that does not match the host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    pub property: &'static str,
    pub extension: String,
    pub host: String,
}

impl Display for LoadError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            LoadError::Library(path, error) => {
                write!(
                    f,
                    "The library '{}' cannot be loaded: {error}",
                    path.display()
                )
            }
            LoadError::NoExtension(path, reason) => write!(
                f,
                "The library '{}' is not an RDF Fusion extension: {reason}",
                path.display()
            ),
            LoadError::Incompatible {
                path,
                name,
                mismatches,
            } => {
                write!(
                    f,
                    "The extension '{name}' ({}) is not compatible with this version of RDF Fusion \
                     ({RDF_FUSION_VERSION}):",
                    path.display()
                )?;
                for mismatch in mismatches {
                    write!(
                        f,
                        "\n- {}: the extension uses '{}', but '{}' is required",
                        mismatch.property, mismatch.extension, mismatch.host
                    )?;
                }
                write!(f, "\nInstall a build of the extension for this version.")
            }
            LoadError::Registration(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for LoadError {}

/// The metadata of a loaded extension.
#[derive(Clone, Debug)]
pub struct ExtensionInfo {
    pub name: String,
    pub version: String,
    pub path: PathBuf,
}

/// Loads the library and registers the extension.
///
/// Loading executes arbitrary native code with the permissions of this process, already before the
/// manifest is checked. Hence, the path must come from the administrator and never from a query or
/// a request.
pub fn load(
    path: &Path,
    policy: Policy,
    options: ImportOptions,
    services: Arc<dyn HostServices>,
    registrar: &mut Registrar,
) -> Result<ExtensionInfo, LoadError> {
    let error = |error| LoadError::Library(path.to_owned(), error);
    let library = unsafe { libloading::Library::new(path) }.map_err(error)?;
    let entry = unsafe { library.get::<EntryPoint>(ENTRY_POINT.as_bytes()) };
    let manifest = match entry {
        Ok(entry) => unsafe { entry() },
        Err(error) => {
            return Err(LoadError::NoExtension(path.to_owned(), error.to_string()));
        }
    };
    // Threads, thread-locals, vtables, and static strings of the library may be used until the end
    // of the process. Therefore, libraries are never unloaded.
    std::mem::forget(library);

    // Only the first fields can be read before their size has been checked.
    if manifest.is_null() || unsafe { (&raw const (*manifest).magic).read() } != MAGIC {
        let reason = "the manifest is invalid".to_owned();
        return Err(LoadError::NoExtension(path.to_owned(), reason));
    }
    let abi_version = unsafe { (&raw const (*manifest).abi_version).read() };
    let struct_size = unsafe { (&raw const (*manifest).struct_size).read() };
    if abi_version != ABI_VERSION || (struct_size as usize) < size_of::<Manifest>() {
        // The name has the same position in all versions.
        let name = match struct_size as usize >= offset_of!(Manifest, version) {
            true => unsafe { (&raw const (*manifest).name).read().as_str() }.to_owned(),
            false => "unknown".to_owned(),
        };
        return Err(LoadError::Incompatible {
            path: path.to_owned(),
            name,
            mismatches: vec![match abi_version != ABI_VERSION {
                true => Mismatch {
                    property: "ABI version",
                    extension: abi_version.to_string(),
                    host: ABI_VERSION.to_string(),
                },
                false => Mismatch {
                    property: "size of the manifest",
                    extension: struct_size.to_string(),
                    host: format!("at least {}", size_of::<Manifest>()),
                },
            }],
        });
    }
    let manifest = unsafe { &*manifest };
    let info = ExtensionInfo {
        name: unsafe { manifest.name.as_str() }.to_owned(),
        version: unsafe { manifest.version.as_str() }.to_owned(),
        path: path.to_owned(),
    };
    let mismatches = check(manifest, policy);
    if !mismatches.is_empty() {
        return Err(LoadError::Incompatible {
            path: path.to_owned(),
            name: info.name,
            mismatches,
        });
    }

    let mut context = RegisterContext {
        registrar: Registrar::default(),
        options,
        services,
        error: None,
        tier: manifest.tier,
    };
    let host = HostApi {
        struct_size: size_of::<HostApi>() as u32,
        abi_version: ABI_VERSION,
        context: std::ptr::from_mut(&mut context).cast(),
        register,
        service,
        error: report_error,
    };
    if unsafe { (manifest.register)(&raw const host) } != status::OK {
        let error = registration_error(&info.name, context.error);
        return Err(LoadError::Registration(error));
    }
    merge(registrar, context.registrar);
    Ok(info)
}

/// Compares the manifest with the host. Every property is part of at least one rule in
/// `misc/extensions/report.md`.
fn check(manifest: &Manifest, policy: Policy) -> Vec<Mismatch> {
    let mut mismatches = Vec::new();
    let mut compare = |property, extension: String, host: String| {
        if extension != host {
            mismatches.push(Mismatch {
                property,
                extension,
                host,
            });
        }
    };
    let str = |value: Str| unsafe { value.as_str() }.to_owned();
    let major = |version: String| version.split('.').next().unwrap_or("").to_owned();

    compare("target platform", str(manifest.target), TARGET.to_owned());
    if manifest.tier != Tier::Stable as u32 {
        // `datafusion-ffi` only guarantees compatibility within a major version. The structs did not
        // change between 55.0 and 55.3.
        compare(
            "DataFusion version",
            major(str(manifest.datafusion_version)),
            major(datafusion::DATAFUSION_VERSION.to_owned()),
        );
        compare(
            "Arrow major version",
            major(str(manifest.arrow_version)),
            major(ARROW_VERSION.to_owned()),
        );
        compare(
            "plan format",
            manifest.plan_format.to_string(),
            PLAN_FORMAT.to_string(),
        );
        let mut encodings = 0;
        unsafe { (manifest.encodings)(&raw mut encodings) };
        compare(
            "encodings",
            format!("{encodings:016x}"),
            format!("{:016x}", rdf_fusion_ext_sdk::encodings::fingerprint()),
        );
    }
    if policy == Policy::Exact {
        compare(
            "RDF Fusion version",
            str(manifest.rdf_fusion_version),
            RDF_FUSION_VERSION.to_owned(),
        );
        compare(
            "compiler",
            str(manifest.rustc_version),
            RUSTC_VERSION.to_owned(),
        );
    }
    mismatches
}

struct RegisterContext {
    registrar: Registrar,
    options: ImportOptions,
    services: Arc<dyn HostServices>,
    error: Option<String>,
    tier: u32,
}

unsafe extern "C" fn register(
    context: *mut c_void,
    interface: Str,
    name: Str,
    item: *const c_void,
) -> u32 {
    let context = unsafe { &mut *context.cast::<RegisterContext>() };
    let (interface, name) = unsafe { (interface.as_str(), name.as_str()) };
    // An extension of the stable tier has not passed the checks for the other interfaces.
    if context.tier == Tier::Stable as u32
        && !matches!(interface, interfaces::TEXT_FUNCTION | interfaces::HTTP)
    {
        return status::UNKNOWN_INTERFACE;
    }
    let result = unsafe {
        import(
            &mut context.registrar,
            context.options,
            interface,
            name,
            item,
        )
    };
    match result {
        Ok(true) => status::OK,
        Ok(false) => status::UNKNOWN_INTERFACE,
        Err(error) => {
            context.error = Some(error.to_string());
            status::ERROR
        }
    }
}

unsafe extern "C" fn service(
    context: *mut c_void,
    interface: Str,
    out: *mut c_void,
) -> u32 {
    let context = unsafe { &mut *context.cast::<RegisterContext>() };
    match unsafe { interface.as_str() } {
        interfaces::HOST_SERVICES => {
            let services = FfiHostServices::new(Arc::clone(&context.services));
            unsafe { out.cast::<FfiHostServices>().write(services) };
            status::OK
        }
        _ => status::UNKNOWN_INTERFACE,
    }
}

unsafe extern "C" fn report_error(context: *mut c_void, message: Str) {
    let context = unsafe { &mut *context.cast::<RegisterContext>() };
    let message = unsafe { message.as_str() }.to_owned();
    // Keep the original error of the host.
    context.error = Some(match context.error.take() {
        Some(error) => format!("{message}: {error}"),
        None => message,
    });
}

/// Appends the items of `other` to `registrar`.
pub fn merge(registrar: &mut Registrar, other: Registrar) {
    macro_rules! merge {
        ($($field:ident),*) => { $(registrar.$field.extend(other.$field);)* };
    }
    merge!(
        typed_families,
        scalar_functions,
        aggregate_functions,
        scan_sources,
        bgp_rules,
        plan_rules,
        operators,
        physical_rules,
        physical_planners,
        query_languages,
        storages,
        object_stores,
        indexes,
        commit_validators,
        http_handlers
    );
}
