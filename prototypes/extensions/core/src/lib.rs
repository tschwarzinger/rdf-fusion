//! The part of the SDK for native extensions that does not depend on DataFusion.
//!
//! Extensions that only use the interfaces of this crate (currently [`http`]) are small, and they do
//! not have to match the versions of DataFusion, Arrow, and the encodings.

pub mod abi;
pub mod extension;
pub mod http;
pub mod object;
