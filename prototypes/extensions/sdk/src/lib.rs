//! A prototype of an SDK for native RDF Fusion extensions that are loaded at runtime.
//!
//! See `misc/extensions/report.md` for an overview.

pub mod codec;
pub mod compact;
pub mod context;
pub mod data;
pub mod encodings;
pub mod extension;
pub mod filter;
pub mod functions;
pub mod index;
pub mod object;
pub mod object_store;
pub mod physical_codec;
pub mod plan_scan;
pub mod relabel;
pub mod rules;
pub mod scan;
pub mod scan_exec;
pub mod storage;
pub use rdf_fusion_common::DFResult as Result;
pub use rdf_fusion_ext_core::{abi, ffi_object, http};
