//! Measures the overhead of extensions that are loaded at runtime.
//!
//! All variants of an experiment run in the same process and alternate, such that changes of the
//! machine affect all of them. Each command prints a table in Markdown.

mod bsbm;
mod files;
mod micro;
mod usecases;

use clap::{Parser, Subcommand};
use rdf_fusion_ext_host::{Engine, EngineBuilder, LoadError};
use rdf_fusion_ext_sdk::extension::RegisterFn;
use rdf_fusion_ext_usecases as extensions;
use std::path::PathBuf;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Writes the BSBM dataset as Parquet and HDT-like files.
    Prepare,
    /// Compares the workarounds for the missing pushdown on BSBM.
    Pushdown(bsbm::PushdownArgs),
    /// Compares an engine without extensions with the plain RDF Fusion store.
    Baseline(bsbm::PushdownArgs),
    /// Cost of calling functions for different batch sizes.
    Functions,
    /// Cost of streams for different batch sizes.
    Streams,
    /// Cost of transferring filters.
    Filters,
    /// Compares each use case compiled in and loaded at runtime. `RDF_FUSION_EXT_VIEW` changes the
    /// cases "view" from the rule for graph patterns to the rule for entire plans.
    Usecases {
        /// Only runs the cases whose name contains this text.
        #[arg(long, default_value = "")]
        filter: String,
    },
    /// Compares object stores, indexes in Parquet files, and query languages.
    Files,
    /// The time for creating an engine.
    Load,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Static,
    Dynamic,
}

/// Adds the extension `ext_<name>`.
pub fn add(builder: EngineBuilder, mode: Mode, name: &str) -> EngineBuilder {
    match mode {
        Mode::Dynamic => builder.with_library(library(name)),
        Mode::Static => builder.with_static(name, register_fn(name)),
    }
}

fn register_fn(name: &str) -> RegisterFn {
    match name {
        "functions" => |registrar, services| {
            extensions::functions::register(registrar, services.clone())?;
            extensions::geo::register(registrar, services)
        },
        "indexes" => |registrar, services| {
            extensions::property_table::register(registrar, services.clone())?;
            extensions::geometry_index::register(registrar, services.clone())?;
            extensions::search::register(registrar, services.clone())?;
            extensions::view::register(registrar, services)
        },
        "storage" => |registrar, services| {
            extensions::parquet_storage::register(registrar, services.clone())?;
            extensions::hdt::register(registrar, services.clone())?;
            extensions::object_store::register(registrar, services.clone())?;
            extensions::ngram::register(registrar, services)
        },
        "planning" => |registrar, services| {
            extensions::tracing::register(registrar, services.clone())?;
            extensions::cypher::register(registrar, services)
        },
        "planner" => extensions::planner::register,
        "validator" => extensions::validator::register,
        name => panic!("Unknown extension {name}"),
    }
}

pub fn library(name: &str) -> PathBuf {
    let executable = std::env::current_exe().expect("Has a path");
    executable.with_file_name(format!(
        "{}ext_{name}{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    ))
}

pub async fn build(builder: EngineBuilder) -> anyhow::Result<Engine> {
    let result = builder.build().await;
    result.map_err(|error: LoadError| anyhow::anyhow!("{error}"))
}

/// The median and the relative difference between the quartiles, which shows the noise.
pub fn median(values: &mut [f64]) -> (f64, f64) {
    values.sort_by(f64::total_cmp);
    let quantile = |q: f64| values[((values.len() - 1) as f64 * q).round() as usize];
    let median = quantile(0.5);
    (median, (quantile(0.75) - quantile(0.25)) / median)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match Args::parse().command {
        Command::Prepare => bsbm::prepare().await,
        Command::Pushdown(args) => bsbm::pushdown(&args).await,
        Command::Baseline(args) => bsbm::baseline(&args).await,
        Command::Functions => micro::functions().await,
        Command::Streams => micro::streams().await,
        Command::Filters => micro::filters(),
        Command::Usecases { filter } => usecases::run(&filter).await,
        Command::Files => files::run().await,
        Command::Load => micro::load().await,
    }
}
