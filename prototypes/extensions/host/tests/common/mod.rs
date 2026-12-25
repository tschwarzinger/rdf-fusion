//! Runs the same test with an extension that is compiled in and one that is loaded at runtime.
//!
//! The libraries must be built before: `cargo build -p 'ext-*'`.
#![allow(dead_code, reason = "Not all tests use all helpers")]

use rdf_fusion::common::{GraphName, RdfFormat, RdfInput};
use rdf_fusion::storage::parquet::RdfParquetLoader;
use rdf_fusion_execution::results::{QueryResults, QueryResultsFormat};
use rdf_fusion_ext_host::{Engine, EngineBuilder};
use rdf_fusion_ext_sdk::extension::{ImportOptions, RegisterFn};
use rdf_fusion_ext_sdk::functions::CallMode;
use rdf_fusion_storage::rdf_files::RdfFileScanOptions;
use std::path::PathBuf;
use url::Url;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Static,
    Dynamic,
}

impl Mode {
    pub const ALL: [Mode; 2] = [Mode::Static, Mode::Dynamic];
}

/// Replaces the libraries of this workspace by one library that was built separately.
const OUTSIDE_LIBRARY: &str = "RDF_FUSION_EXT_OUTSIDE";

/// Returns the path of a library that was built with the same profile as the test.
pub fn library(name: &str) -> PathBuf {
    if let Some(path) = std::env::var_os(OUTSIDE_LIBRARY) {
        return path.into();
    }
    let executable = std::env::current_exe().expect("Has a path");
    let name = format!(
        "{}{name}{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    );
    // The depth of the executable in `target/<profile>` depends on the version of Cargo.
    let path = executable
        .ancestors()
        .map(|directory| directory.join(&name))
        .find(|path| path.exists());
    path.unwrap_or_else(|| {
        panic!("{name} is missing. Run `cargo build --workspace` first.")
    })
}

pub struct Setup {
    pub builder: EngineBuilder,
    data: Vec<String>,
}

impl Setup {
    pub fn new(mode: Mode, library_name: &str, register: RegisterFn) -> Self {
        let builder = EngineBuilder::new().expect("Valid environment");
        let builder = match mode {
            Mode::Static => builder.with_static(library_name, register),
            Mode::Dynamic => builder.with_library(library(library_name)),
        };
        Self {
            builder,
            data: Vec::new(),
        }
    }

    pub fn with_data(mut self, turtle: &str) -> Self {
        self.data.push(turtle.to_owned());
        self
    }

    pub fn with_call_mode(self, call_mode: CallMode) -> Self {
        self.with(|builder| {
            builder.with_import_options(ImportOptions {
                call_mode,
                ..ImportOptions::default()
            })
        })
    }

    pub fn with(mut self, f: impl FnOnce(EngineBuilder) -> EngineBuilder) -> Self {
        self.builder = f(self.builder);
        self
    }

    pub async fn build(self) -> Engine {
        let engine = match self.builder.build().await {
            Ok(engine) => engine,
            Err(error) => panic!("{error}"),
        };
        for data in self.data {
            engine
                .store()
                .load_from_reader(
                    std::io::Cursor::new(data.into_bytes()),
                    RdfFileScanOptions::with_format(RdfFormat::Turtle),
                )
                .await
                .expect("Valid data");
        }
        engine
    }

    pub async fn query(self, query: &str) -> String {
        csv(&self.build().await, query).await
    }
}

pub async fn csv(engine: &Engine, query: &str) -> String {
    try_csv(engine, query).await.expect("Valid query")
}

pub async fn try_csv(engine: &Engine, query: &str) -> anyhow::Result<String> {
    to_csv(engine.query(query).await?).await
}

pub async fn to_csv(results: QueryResults) -> anyhow::Result<String> {
    let mut output = Vec::new();
    results.write(&mut output, QueryResultsFormat::Csv).await?;
    Ok(String::from_utf8(output)?.replace('\r', ""))
}

/// Writes a Parquet dataset with one quad table for each of the `sort_orders`.
///
/// The Parquet storage is read-only, so the data is loaded before the engine is created.
pub async fn write_parquet(
    builder: EngineBuilder,
    turtle: &str,
    url: &Url,
    encoding: &str,
    sort_orders: &[&str],
) {
    let input = tempfile::Builder::new().suffix(".ttl").tempfile();
    let input = input.expect("Writable");
    std::fs::write(input.path(), turtle).expect("Writable");
    let input_url = Url::from_file_path(input.path()).expect("Is absolute");

    let engine = match builder.build().await {
        Ok(engine) => engine,
        Err(error) => panic!("{error}"),
    };
    let context = engine.store().context();
    let sort_orders = sort_orders
        .iter()
        .map(|order| order.parse().expect("Is valid"));
    let loader = RdfParquetLoader::try_new(
        context.session_context().clone(),
        context.create_view(),
        encoding.parse().expect("Is valid"),
        sort_orders.collect(),
    );
    let input = RdfInput::try_new(input_url, GraphName::DefaultGraph).expect("Is valid");
    let result = loader.expect("Is supported").load(input, url.clone()).await;
    result.expect("Valid data");
}
