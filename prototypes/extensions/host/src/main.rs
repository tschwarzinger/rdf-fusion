//! A CLI with extensions. In the production CLI, this would only be the flag `--extension`.

use anyhow::Context;
use clap::Parser;
use datafusion::physical_plan::displayable;
use rdf_fusion::common::RdfFormat;
use rdf_fusion_execution::results::{QueryResults, QueryResultsFormat};
use rdf_fusion_ext_host::web::{EXTENSIONS_PATH, create_router};
use rdf_fusion_ext_host::{EngineBuilder, Policy};
use rdf_fusion_ext_sdk::extension::ImportOptions;
use rdf_fusion_ext_sdk::functions::CallMode;
use rdf_fusion_ext_sdk::rules::PhysicalRuleMode;
use rdf_fusion_ext_sdk::storage::ScanTransport;
use rdf_fusion_storage::rdf_files::RdfFileScanOptions;
use rdf_fusion_web::AppState;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
struct Args {
    /// The path of a native extension. Extensions run with all permissions of this process, so only
    /// load libraries that you trust. Can be repeated. `RDF_FUSION_EXTENSIONS` adds further paths.
    #[arg(long = "extension")]
    extensions: Vec<PathBuf>,
    /// Only accepts extensions that were built for exactly this version.
    #[arg(long)]
    exact: bool,
    /// Calls functions and scans only via `datafusion-ffi`, which is slower and aborts on panics.
    #[arg(long)]
    stock_ffi: bool,
    /// The storage of an extension as `name=url`. Uses the in-memory storage by default.
    #[arg(long)]
    storage: Option<String>,
    /// Creates an index of an extension as `name=config`.
    #[arg(long = "index")]
    indexes: Vec<String>,
    /// RDF files to load.
    #[arg(long = "load")]
    files: Vec<PathBuf>,
    /// The query language of an extension.
    #[arg(long)]
    language: Option<String>,
    /// Prints the physical plan to stderr.
    #[arg(long)]
    explain: bool,
    /// Serves the HTTP API and the web applications of extensions at this address.
    #[arg(long, value_name = "ADDRESS")]
    serve: Option<String>,
    query: Option<String>,
}

fn split(value: &str) -> anyhow::Result<(&str, &str)> {
    value.split_once('=').context("Expected 'name=value'")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let mut builder = EngineBuilder::new()?.with_extensions_from_env();
    if args.exact {
        builder = builder.with_policy(Policy::Exact);
    }
    if args.stock_ffi {
        builder = builder.with_import_options(ImportOptions {
            call_mode: CallMode::DataFusionFfi,
            transport: ScanTransport::DataFusionFfi,
            physical_rules: PhysicalRuleMode::Opaque,
        });
    }
    for path in args.extensions {
        builder = builder.with_library(path);
    }
    if let Some(storage) = &args.storage {
        let (name, url) = split(storage)?;
        builder = builder.with_extension_storage(name, url);
    }
    for index in &args.indexes {
        let (name, config) = split(index)?;
        builder = builder.with_index(name, config);
    }
    let engine = builder.build().await?;
    for extension in engine.extensions() {
        eprintln!("Loaded extension {} {}", extension.name, extension.version);
    }

    for path in args.files {
        let format = path
            .extension()
            .and_then(|extension| RdfFormat::from_extension(extension.to_str()?))
            .context("Unknown file extension")?;
        let file = tokio::fs::File::open(&path).await?;
        engine
            .store()
            .load_from_reader(file, RdfFileScanOptions::with_format(format))
            .await?;
    }

    if let Some(mut query) = args.query {
        if let Some(language) = &args.language {
            query = engine.translate(language, &query)?;
            eprintln!("Translated query: {query}");
        }
        let (results, plan) = engine.explain(&query).await?;
        let mut output = Vec::new();
        match results {
            QueryResults::Graph(_) => anyhow::bail!("Only SELECT and ASK are supported"),
            results => results.write(&mut output, QueryResultsFormat::Csv).await?,
        };
        print!("{}", String::from_utf8(output)?);
        if args.explain {
            let plan = displayable(plan.as_ref());
            eprintln!("{}", plan.indent(false));
        }
    }

    if let Some(address) = &args.serve {
        let state = AppState {
            store: Arc::new(engine.store().clone()),
            read_only: true,
            union_default_graph: false,
        };
        let router = create_router(&engine, state);
        let listener = tokio::net::TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        eprintln!("Listening on http://{address}");
        for (name, _) in engine.http_handlers() {
            eprintln!("Serving http://{address}{EXTENSIONS_PATH}/{name}/");
        }
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await?;
    }
    Ok(())
}
