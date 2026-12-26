//! The frozen part of the ABI: the manifest and the registration callback.
//!
//! Everything in this module is plain C (see `../../outside/c/rdf_fusion_extension.h`). Neither
//! Arrow, DataFusion, nor Rust-specific types are used, such that the host can read the manifest of
//! *any* extension and produce a clear error before it touches a versioned interface.

use std::ffi::c_void;

/// `RDFUSEXT` in ASCII.
pub const MAGIC: u64 = 0x5244_4655_5345_5854;

/// The version of the structs in this module and of the interfaces in [`interfaces`].
pub const ABI_VERSION: u32 = 1;

/// The version of the protobuf messages of the SDK.
pub const PLAN_FORMAT: u32 = 1;

/// The only symbol that an extension must export.
pub const ENTRY_POINT: &str = "rdf_fusion_extension_entry";

/// The type of the [`ENTRY_POINT`]. The manifest must live as long as the process.
pub type EntryPoint = unsafe extern "C" fn() -> *const Manifest;

/// A borrowed UTF-8 string.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Str {
    pub ptr: *const u8,
    pub len: usize,
}

unsafe impl Send for Str {}
unsafe impl Sync for Str {}

impl Str {
    pub const fn new(value: &str) -> Self {
        Self {
            ptr: value.as_ptr(),
            len: value.len(),
        }
    }

    /// # Safety
    /// `ptr` must point to `len` bytes that outlive `'a`.
    pub unsafe fn as_str<'a>(self) -> &'a str {
        if self.ptr.is_null() {
            return "";
        }
        let bytes = unsafe { std::slice::from_raw_parts(self.ptr, self.len) };
        std::str::from_utf8(bytes).unwrap_or("<invalid utf-8>")
    }
}

/// Which parts of the fingerprint in the [`Manifest`] must match the host.
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tier {
    /// Only uses C structs and the Arrow C data interface. Must match: ABI version and target.
    Stable = 0,
    /// Uses structs of `datafusion-ffi` and plans. Must match in addition: the major versions of
    /// DataFusion and Arrow, the plan format, and the encodings.
    DataFusion = 1,
}

/// Describes an extension.
///
/// The first four fields never change. New fields may only be appended. `struct_size` tells the
/// host which fields exist.
#[repr(C)]
pub struct Manifest {
    pub magic: u64,
    pub abi_version: u32,
    pub struct_size: u32,
    pub tier: u32,
    pub plan_format: u32,
    pub name: Str,
    pub version: Str,
    pub rdf_fusion_version: Str,
    pub datafusion_version: Str,
    pub arrow_version: Str,
    pub rustc_version: Str,
    pub target: Str,
    /// Describes the Arrow types of the encodings (see `encodings::fingerprint` of the SDK).
    pub encodings: unsafe extern "C" fn(out: *mut u64),
    /// Registers everything the extension provides. Called once per context.
    pub register: unsafe extern "C" fn(host: *const HostApi) -> u32,
}

unsafe impl Send for Manifest {}
unsafe impl Sync for Manifest {}

/// The status codes of [`HostApi::register`], [`HostApi::service`], and [`Manifest::register`].
pub mod status {
    pub const OK: u32 = 0;
    /// The host does not know the interface (e.g., as it is older than the extension). The
    /// extension decides whether it can work without it.
    pub const UNKNOWN_INTERFACE: u32 = 1;
    /// The error has been reported via [`super::HostApi::error`].
    pub const ERROR: u32 = 2;
}

/// The callbacks that the host passes to [`Manifest::register`]. Only valid during the call.
#[repr(C)]
pub struct HostApi {
    pub struct_size: u32,
    pub abi_version: u32,
    pub context: *mut c_void,
    /// Registers `item`, whose type is given by `interface` (see [`interfaces`]). The host takes
    /// ownership of the struct behind `item` by copying it, but only if it returns
    /// [`status::OK`]. All other extension points use this one callback.
    pub register: unsafe extern "C" fn(
        context: *mut c_void,
        interface: Str,
        name: Str,
        item: *const c_void,
    ) -> u32,
    /// Writes the service of the host (see [`interfaces`]) to `out`.
    pub service: unsafe extern "C" fn(
        context: *mut c_void,
        interface: Str,
        out: *mut c_void,
    ) -> u32,
    /// Reports the error message if [`Manifest::register`] is about to return
    /// [`status::ERROR`].
    pub error: unsafe extern "C" fn(context: *mut c_void, message: Str),
}

/// The names of the interfaces, each with its own version. An incompatible change of a struct
/// changes the name, such that the other interfaces are not affected.
pub mod interfaces {
    // Provided by extensions.
    pub const TEXT_FUNCTION: &str = "rdf-fusion.text-function/1";
    pub const SCALAR_FUNCTION: &str = "rdf-fusion.scalar-function/1";
    pub const AGGREGATE_FUNCTION: &str = "rdf-fusion.aggregate-function/1";
    pub const TYPED_FAMILY: &str = "rdf-fusion.typed-family/1";
    pub const SCAN_SOURCE: &str = "rdf-fusion.scan-source/1";
    pub const BGP_RULE: &str = "rdf-fusion.bgp-rule/1";
    pub const PLAN_RULE: &str = "rdf-fusion.plan-rule/1";
    pub const OPERATOR: &str = "rdf-fusion.operator/1";
    pub const PHYSICAL_RULE: &str = "rdf-fusion.physical-rule/1";
    pub const PHYSICAL_PLANNER: &str = "rdf-fusion.physical-planner/1";
    pub const QUERY_LANGUAGE: &str = "rdf-fusion.query-language/1";
    pub const STORAGE: &str = "rdf-fusion.storage/1";
    pub const OBJECT_STORE: &str = "rdf-fusion.object-store/1";
    pub const INDEX: &str = "rdf-fusion.index/1";
    pub const COMMIT_VALIDATOR: &str = "rdf-fusion.commit-validator/1";
    pub const HTTP: &str = "rdf-fusion.http/1";

    // Provided by the host.
    pub const HOST_SERVICES: &str = "rdf-fusion.host-services/1";
}

/// A scalar function on the lexical form of terms, for extensions that do not use Rust.
///
/// All arguments and the result are Arrow arrays of type `utf8`. See [`interfaces::TEXT_FUNCTION`].
#[cfg(feature = "datafusion")]
#[repr(C)]
#[derive(Clone, Copy)]
pub struct TextFunction {
    pub num_args: u32,
    pub private_data: *mut c_void,
    /// Consumes the `args` (an array of `num_args` arrays) and writes the result to `out`. Returns
    /// a non-zero value on errors.
    pub call: unsafe extern "C" fn(
        private_data: *mut c_void,
        num_rows: i64,
        args: *mut arrow::ffi::FFI_ArrowArray,
        out: *mut arrow::ffi::FFI_ArrowArray,
    ) -> u32,
}

#[cfg(feature = "datafusion")]
unsafe impl Send for TextFunction {}
#[cfg(feature = "datafusion")]
unsafe impl Sync for TextFunction {}
