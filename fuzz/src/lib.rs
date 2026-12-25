//! A fuzzer for RDF Fusion that finds panics, hangs, internal errors, and wrong results.
//!
//! See the `README.md` for an introduction.

pub mod case;
pub mod engine;
pub mod extension;
pub mod failure;
pub mod generate;
pub mod known;
pub mod minimize;
pub mod oracle;
pub mod panics;
pub mod results;
pub mod rng;
pub mod runner;
pub mod supervisor;
pub mod targets;
