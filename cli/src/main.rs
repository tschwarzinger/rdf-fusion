#![allow(clippy::print_stderr, clippy::cast_precision_loss, clippy::use_debug)]
use crate::cli::{Args, Command, OptimizeModeArg};
use anyhow::{Context, bail};
use clap::Parser;
use datafusion::datasource::object_store::ObjectStoreRegistry;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::cache::cache_manager::CacheManagerConfig;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{FairSpillPool, TrackConsumersPool};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::object_store::memory::InMemory;
use datafusion::prelude::{SessionConfig, SessionContext};
use deltalake::delta_datafusion::engine::AsObjectStoreUrl;
use deltalake::logstore::{IORuntime, StorageConfig, logstore_with};
use object_store::aws::AmazonS3Builder;
use object_store::http::HttpBuilder;
use rdf_fusion::common::config::{RdfFusionOptions, RdfFusionSessionConfigExt};
use rdf_fusion::common::memory::available_memory;
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion::execution::{
    RdfFusionContext, RdfFusionContextBuilder, default_metadata_cache_limit,
    default_runtime_env_builder, session_config_from_env_for_rdf_fusion,
};
use rdf_fusion::storage::delta::{DeltaQuadsStorageBuilder, LoadMode};
use rdf_fusion::storage::parquet::ParquetQuadStorage;
use rdf_fusion::store::{OptimizeMode, Store};
use rdf_fusion_extensions::storage::QuadStorage;
use std::env;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use tokio::runtime::Handle;
use tracing::warn;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use url::Url;

mod cli;
mod commands;

#[cfg(not(feature = "perf-debugging"))]
#[global_allocator]
static ALLOC: snmalloc_rs::SnMalloc = snmalloc_rs::SnMalloc;

#[tokio::main]
pub async fn main() -> anyhow::Result<()> {
    #[cfg(feature = "perf-debugging")]
    console_subscriber::init();

    #[cfg(not(feature = "perf-debugging"))]
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .init();

    let args = Args::parse();

    match &args.command {
        Command::Serve {
            bind,
            cors,
            read_only,
            union_default_graph,
        } => {
            let store = create_store(&args).await?;
            let read_only = *read_only || store.is_read_only();
            commands::serve::serve(store, bind, read_only, *cors, *union_default_graph)
                .await
        }
        Command::Load { inputs } => {
            let location_str = resolve_location(&args.storage.location)?;
            let location_url = Url::parse(&location_str)?;
            let inputs = inputs
                .iter()
                .map(|u| Ok(Url::parse(&resolve_location(u)?)?))
                .collect::<Result<Vec<Url>, anyhow::Error>>()?;

            match args.storage.storage_type {
                cli::QuadStorageType::Parquet => {
                    let context = create_context_for_parquet_load(&args)?;
                    let session_context = context.session_context().clone();
                    let context_view = context.create_view();
                    let sort_orders =
                        context.options().storage.parquet.sort_orders.clone();
                    let encoding = resolve_default_encoding(&args.storage)?;

                    commands::load::load(
                        commands::load::LoadCommandType::Parquet {
                            session_context,
                            context_view,
                            encoding,
                            sort_orders,
                        },
                        &inputs,
                        location_url,
                    )
                    .await
                }
                cli::QuadStorageType::DeltaQuads => {
                    let store = create_store(&args).await?;
                    commands::load::load(
                        commands::load::LoadCommandType::Other(store),
                        &inputs,
                        location_url,
                    )
                    .await
                }
            }
        }
        Command::Optimize { mode } => {
            let store = create_store(&args).await?;
            let mode = match mode {
                OptimizeModeArg::Auto => OptimizeMode::Auto,
                OptimizeModeArg::Full => OptimizeMode::Full,
            };
            commands::optimize::optimize(store, mode).await
        }
        Command::Query {
            query,
            explain,
            analyze,
        } => {
            let store = create_store(&args).await?;
            commands::query::query(store, query.clone(), *explain, *analyze).await
        }
        Command::Update {
            update,
            explain,
            analyze,
        } => {
            let store = create_store(&args).await?;
            commands::update::update(store, update.clone(), *explain, *analyze).await
        }
        Command::Dump {
            output,
            format,
            graph,
            sort_by,
            triple_fallback,
            encoding,
        } => {
            let store = create_store(&args).await?;
            let output_url = resolve_location(output)?;
            commands::dump::dump(
                store,
                output_url,
                format.clone(),
                graph.clone(),
                sort_by.clone(),
                triple_fallback.clone(),
                encoding.clone(),
            )
            .await
        }
    }
}

/// Creates a [`Store`] instance from the given arguments.
async fn create_store(args: &Args) -> anyhow::Result<Store> {
    let location = Url::parse(&resolve_location(&args.storage.location)?)
        .context("Invalid object store URL")?;
    let session_config = create_cli_session_config(&location)?;
    let rdf_fusion_options = session_config
        .rdf_fusion_options()
        .expect("RDF fusion options must be set")
        .clone();

    let runtime_env = build_runtime_env(args, &rdf_fusion_options)?;

    let encoding = parse_encoding(&args.storage)?;

    let storage: Arc<dyn QuadStorage> = match args.storage.storage_type {
        cli::QuadStorageType::DeltaQuads => {
            create_delta_storage(
                &location,
                encoding,
                &runtime_env,
                &session_config,
                &rdf_fusion_options,
            )
            .await?
        }
        cli::QuadStorageType::Parquet => {
            if matches!(encoding, Some(QuadStorageEncodingName::ObjectId)) {
                bail!("ObjectId encoding is not supported for Parquet storage");
            }

            // Use the same runtime environment as the query engine, such that the eagerly loaded
            // Parquet footers are cached for querying.
            let loading_state = SessionStateBuilder::new()
                .with_runtime_env(Arc::clone(&runtime_env))
                .with_config(session_config.clone())
                .build();
            let mut builder = ParquetQuadStorage::builder(location)
                .with_options(rdf_fusion_options.storage.parquet.clone());
            if let Some(encoding) = encoding {
                builder = builder.with_encoding(encoding);
            }
            Arc::new(
                builder
                    .build(&loading_state)
                    .await
                    .context("Failed to create Parquet storage")?,
            )
        }
    };

    let context = RdfFusionContextBuilder::new()
        .with_storage(storage)
        .with_runtime_env(Some(runtime_env))
        .with_session_config(Some(session_config))
        .build()
        .context("Failed to create RDF Fusion Context")?;
    Ok(Store::new(context))
}

/// Creates the session config of the CLI for a store at `location`.
fn create_cli_session_config(location: &Url) -> anyhow::Result<SessionConfig> {
    let mut config = session_config_from_env_for_rdf_fusion()?;

    // CLI-specific overrides
    //
    // Executing small scans during planning overlaps their latency, which only pays off for
    // remote stores. Larger thresholds also execute broad patterns (e.g., all labels) that dynamic
    // filters would prune during execution.
    if env::var("RDF_FUSION_EXECUTION_SMALL_SCAN_THRESHOLD").is_err()
        && is_remote_location(location)
    {
        config = config.set_str("rdf_fusion.execution.small_scan_threshold", "256K")
    }

    // Bloom filters of Parquet storages are only cached in the data cache.
    if env::var("RDF_FUSION_STORAGE_PARQUET_DATA_CACHE_ENABLED").is_err() {
        config = config.set_str("rdf_fusion.storage.parquet.data_cache_enabled", "true")
    }

    Ok(config)
}

/// Helper to create a `DeltaQuadsStorage` instance.
async fn create_delta_storage(
    location: &Url,
    encoding: Option<QuadStorageEncodingName>,
    runtime_env: &Arc<RuntimeEnv>,
    session_config: &SessionConfig,
    rdf_fusion_options: &RdfFusionOptions,
) -> anyhow::Result<Arc<dyn QuadStorage>> {
    let object_store_url = location.as_object_store_url();

    let object_store = runtime_env
        .object_store(&object_store_url)
        .context("Failed to get object store")?;
    let log_store = logstore_with(
        Arc::clone(&object_store),
        location,
        StorageConfig::default().with_io_runtime(IORuntime::RT(Handle::current())),
    )
    .context("Failed to create log store")?;

    let loading_state = SessionStateBuilder::new()
        .with_runtime_env(Arc::clone(runtime_env))
        .with_config(session_config.clone())
        .build();

    let mut builder = DeltaQuadsStorageBuilder::new()
        .with_log_store(log_store)
        .with_load_mode(LoadMode::Load(Box::new(loading_state)))
        .with_log_max_age(rdf_fusion_options.storage.delta.log_max_age);
    if let Some(encoding) = encoding {
        builder = builder.with_encoding(encoding);
    }

    Ok(Arc::new(builder.build().await?))
}

/// Parses the optional `--encoding` CLI argument.
fn parse_encoding(
    storage: &cli::StorageConfigArgs,
) -> anyhow::Result<Option<QuadStorageEncodingName>> {
    storage
        .encoding
        .as_deref()
        .map(QuadStorageEncodingName::from_str)
        .transpose()
        .map_err(Into::into)
}

/// Resolves the storage encoding from CLI arguments, defaulting to `object-id` for `delta-quads`
/// and `string` for `parquet` when not provided.
fn resolve_default_encoding(
    storage: &cli::StorageConfigArgs,
) -> anyhow::Result<QuadStorageEncodingName> {
    match (parse_encoding(storage)?, &storage.storage_type) {
        (Some(encoding), _) => Ok(encoding),
        (None, cli::QuadStorageType::DeltaQuads) => Ok(QuadStorageEncodingName::ObjectId),
        (None, cli::QuadStorageType::Parquet) => Ok(QuadStorageEncodingName::String),
    }
}

/// Creates an [`RdfFusionContext`] backed by an in-memory quad storage for loading RDF files into
/// Parquet.
fn create_context_for_parquet_load(args: &Args) -> anyhow::Result<RdfFusionContext> {
    let rdf_fusion_options = RdfFusionOptions::from_env()?;
    let runtime_env = build_runtime_env(args, &rdf_fusion_options)?;
    let encoding = resolve_default_encoding(&args.storage)?;

    if matches!(encoding, QuadStorageEncodingName::ObjectId) {
        bail!("ObjectId encoding is not supported for Parquet storage");
    }

    let context = RdfFusionContextBuilder::new()
        .in_memory()
        .with_runtime_env(Some(runtime_env))
        .build()
        .context("Failed to create RDF Fusion Context")?;

    Ok(context)
}

/// Returns whether the store at `location` is accessed over the network (e.g., `s3a://`).
fn is_remote_location(location: &Url) -> bool {
    !matches!(location.scheme(), "file" | "memory")
}

/// Resolves a location string to a uniform absolute URL string.
///
/// If the location is a URL (other than `file://`), it is returned as is.
/// If the location is a local file path or a `file://` URL, it is resolved to an absolute `file://` URL.
fn resolve_location(location: &str) -> anyhow::Result<String> {
    let stripped = match location.strip_prefix("file://") {
        Some(path) if cfg!(windows) => strip_slash_before_drive(path),
        Some(path) => path,
        None => location,
    };
    if location.contains("://") && !location.starts_with("file://") {
        Ok(location.to_owned())
    } else {
        let path = PathBuf::from(stripped);
        let absolute_path = if path.is_absolute() {
            path
        } else {
            env::current_dir()?.join(path)
        };
        let mut url = Url::from_file_path(absolute_path)
            .map_err(|_| anyhow::anyhow!("Failed to convert path to URL: {location}"))?
            .to_string();
        // A trailing `/` denotes a directory, which `Url::from_file_path` drops.
        if location.ends_with('/') && !url.ends_with('/') {
            url.push('/');
        }
        Ok(url)
    }
}

/// Removes the leading `/` of the path of a `file://` URL if it is followed by a Windows drive letter
/// (e.g., `/C:/dataset` -> `C:/dataset`), as Windows would otherwise not treat the path as absolute.
fn strip_slash_before_drive(path: &str) -> &str {
    match path.as_bytes() {
        [b'/', drive, b':', ..] if drive.is_ascii_alphabetic() => &path[1..],
        _ => path,
    }
}

/// The fraction of the system memory that is shared by the memory pool and the caches.
///
/// The memory pool only tracks large allocations of operators (e.g., hash tables, sort buffers).
/// The remaining memory is left for untracked allocations (e.g., record batches in flight) and
/// other processes.
const DEFAULT_MEMORY_FRACTION: f64 = 0.8;

/// The smallest fraction of the system memory that is used as the default memory limit, even if
/// the caches use more memory.
const MIN_MEMORY_LIMIT_FRACTION: f64 = 0.1;

/// Returns the default memory limit of the memory pool.
///
/// The memory pool and the caches (`cache_memory` bytes) share a fraction of the total memory of
/// the system ([`DEFAULT_MEMORY_FRACTION`]). The caches are not tracked by the memory pool, so
/// their memory is subtracted from its limit.
///
/// If the process runs in a cgroup with a memory limit (e.g., a container), the limit of the
/// cgroup is used instead of the system's memory. Returns [`None`] if the memory cannot be
/// determined.
fn default_memory_limit(cache_memory: usize) -> Option<usize> {
    let Some(total_memory) = available_memory() else {
        warn!("Could not determine the system memory. Running without a memory limit.");
        return None;
    };
    Some(memory_limit_for(total_memory, cache_memory))
}

/// Returns the memory limit of the memory pool for the `total_memory` of the system and the
/// `cache_memory` of the caches (see [`default_memory_limit`]).
fn memory_limit_for(total_memory: usize, cache_memory: usize) -> usize {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let fraction_of_memory = |fraction: f64| (total_memory as f64 * fraction) as usize;
    let limit = fraction_of_memory(DEFAULT_MEMORY_FRACTION).saturating_sub(cache_memory);
    let min_limit = fraction_of_memory(MIN_MEMORY_LIMIT_FRACTION);
    if limit < min_limit {
        warn!(
            "The caches use {cache_memory} bytes of {total_memory} bytes of memory. Limiting the \
             memory pool to {min_limit} bytes."
        );
    }
    limit.max(min_limit)
}

/// Returns the memory of the caches of the storage of `args` that are not tracked by the memory
/// pool, except for the metadata cache.
fn storage_cache_memory(
    args: &Args,
    options: &RdfFusionOptions,
) -> anyhow::Result<usize> {
    let location = Url::parse(&resolve_location(&args.storage.location)?)
        .context("Invalid object store URL")?;
    let memory = match args.storage.storage_type {
        cli::QuadStorageType::DeltaQuads => {
            let encoding = resolve_default_encoding(&args.storage)?;
            let object_id_cache = match encoding {
                QuadStorageEncodingName::ObjectId => {
                    options.storage.delta.object_id_cache_memory()
                }
                _ => 0,
            };
            let block_cache = if is_remote_location(&location) {
                options.storage.delta.data_cache_memory()
            } else {
                0
            };
            object_id_cache + block_cache
        }
        cli::QuadStorageType::Parquet => options.storage.parquet.data_cache_memory(),
    };
    Ok(memory)
}

/// Creates a [`RuntimeEnvBuilder`] configured from the `DATAFUSION_RUNTIME_*` environment
/// variables.
///
/// Supported variables:
/// - `DATAFUSION_RUNTIME_MEMORY_LIMIT` (defaults to a fraction of the system memory minus the
///   memory of the caches, see [`default_memory_limit`])
/// - `DATAFUSION_RUNTIME_METADATA_CACHE_LIMIT` (defaults to a fraction of the system memory)
/// - `DATAFUSION_RUNTIME_TEMP_DIRECTORY`
/// - `DATAFUSION_RUNTIME_MAX_TEMP_DIRECTORY_SIZE`
fn runtime_env_builder_from_env(
    args: &Args,
    options: &RdfFusionOptions,
) -> anyhow::Result<RuntimeEnvBuilder> {
    let metadata_cache_limit =
        read_capacity_env("DATAFUSION_RUNTIME_METADATA_CACHE_LIMIT")?
            .unwrap_or_else(default_metadata_cache_limit);
    let cache_config =
        CacheManagerConfig::default().with_metadata_cache_limit(metadata_cache_limit);

    let mut disk_manager = DiskManagerBuilder::default();
    if let Ok(path) = env::var("DATAFUSION_RUNTIME_TEMP_DIRECTORY") {
        disk_manager = disk_manager
            .with_mode(DiskManagerMode::Directories(vec![PathBuf::from(path)]));
    }
    if let Some(size) = read_capacity_env("DATAFUSION_RUNTIME_MAX_TEMP_DIRECTORY_SIZE")? {
        disk_manager = disk_manager.with_max_temp_directory_size(size as u64);
    }

    let mut builder = default_runtime_env_builder()
        .with_disk_manager_builder(disk_manager)
        .with_cache_manager(cache_config);

    let memory_limit = match read_capacity_env("DATAFUSION_RUNTIME_MEMORY_LIMIT")? {
        Some(limit) => Some(limit),
        None => {
            let cache_memory =
                metadata_cache_limit.saturating_add(storage_cache_memory(args, options)?);
            default_memory_limit(cache_memory)
        }
    };
    if let Some(memory_limit) = memory_limit {
        builder = builder.with_memory_pool(Arc::new(TrackConsumersPool::new(
            FairSpillPool::new(memory_limit),
            NonZeroUsize::new(5).unwrap(),
        )));
    }

    Ok(builder)
}

/// Reads a capacity (e.g., `512M` or `2G`) from the environment variable `name`.
fn read_capacity_env(name: &str) -> anyhow::Result<Option<usize>> {
    env::var(name)
        .ok()
        .map(|value| SessionContext::parse_capacity_limit(name, &value))
        .transpose()
        .map_err(Into::into)
}

/// Builds the runtime environment from the given arguments.
fn build_runtime_env(
    args: &Args,
    options: &RdfFusionOptions,
) -> anyhow::Result<Arc<RuntimeEnv>> {
    let mut builder = runtime_env_builder_from_env(args, options)?;
    let registry = Arc::clone(&builder.object_store_registry);

    // Register s3-compatible object store if its in the arguments
    let mut locations = Vec::new();
    locations.push(resolve_location(&args.storage.location)?);

    if let Command::Dump { output, .. } = &args.command {
        locations.push(resolve_location(output)?);
    }
    if let Command::Load { inputs } = &args.command {
        for input in inputs {
            locations.push(resolve_location(input)?);
        }
    }

    for location in &locations {
        let url = Url::parse(location)
            .context("Failed to parse the S3 URL from the location argument")?;
        let schema = url.scheme();

        match schema {
            "file" => {}
            "http" | "https" => {
                let base_url = Url::parse(&url[..url::Position::AfterPort])?;
                let store = HttpBuilder::new().with_url(base_url.as_str()).build()?;
                registry.register_store(&base_url, Arc::new(store));
            }
            "s3a" => {
                register_s3_store(&registry, &url)?;
            }
            "memory" => {
                registry.register_store(&url, Arc::new(InMemory::new()));
            }
            _ => {
                warn!(
                    "Unknown location type: {}. Check usage information for supported storage locations",
                    location
                )
            }
        }
    }

    builder = builder.with_object_store_registry(registry);

    builder.build_arc().context("Failed to build RuntimeEnv")
}

fn register_s3_store(
    registry: &Arc<dyn ObjectStoreRegistry>,
    url: &Url,
) -> anyhow::Result<()> {
    let s3_domain = url
        .domain()
        .context("The S3 URL does not contain a domain")?;

    let (s3_bucket, s3_endpoint) = if let Some(index) = s3_domain.find('.') {
        (&s3_domain[..index], Some(&s3_domain[index + 1..]))
    } else {
        (s3_domain, None)
    };

    if env::var("AWS_ACCESS_KEY_ID").ok().is_none() {
        warn!("AWS_ACCESS_KEY_ID not set, using default credentials")
    }
    if env::var("AWS_SECRET_ACCESS_KEY").ok().is_none() {
        warn!("AWS_SECRET_ACCESS_KEY not set, using default credentials")
    }

    let mut s3_builder = AmazonS3Builder::from_env().with_bucket_name(s3_bucket);

    if s3_bucket.ends_with("--x-s3") || s3_bucket.ends_with("--xa-s3") {
        s3_builder = s3_builder.with_s3_express(true);
    }

    if let Some(endpoint) = s3_endpoint {
        s3_builder = s3_builder.with_endpoint(format!("https://{endpoint}"));
    }

    if let Ok(s3) = s3_builder.build() {
        registry.register_store(url, Arc::new(s3));
    } else {
        warn!(
            "Building the S3-compatible object store failed.
            Check if the endpoint and bucket name in location argument are valid.
            Check if the S3 credential environment variables are set correctly."
        )
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_location_keeps_trailing_slash_of_directories() {
        assert!(
            resolve_location("/tmp/dataset/")
                .unwrap()
                .ends_with("/tmp/dataset/")
        );
        assert!(
            resolve_location("/tmp/dataset.parquet")
                .unwrap()
                .ends_with("/tmp/dataset.parquet")
        );
        assert_eq!(
            resolve_location("s3a://bucket/dataset/").unwrap(),
            "s3a://bucket/dataset/"
        );
    }

    #[test]
    fn strip_slash_before_drive_only_changes_drive_paths() {
        assert_eq!(strip_slash_before_drive("/C:/dataset/"), "C:/dataset/");
        assert_eq!(strip_slash_before_drive("C:/dataset/"), "C:/dataset/");
        assert_eq!(strip_slash_before_drive("/tmp/dataset/"), "/tmp/dataset/");
        assert_eq!(strip_slash_before_drive("/"), "/");
    }

    #[cfg(windows)]
    #[test]
    fn resolve_location_supports_file_urls_with_drive() {
        assert_eq!(
            resolve_location("file:///C:/dataset/").unwrap(),
            "file:///C:/dataset/"
        );
    }

    #[test]
    fn only_object_stores_accessed_over_the_network_are_remote() {
        let is_remote = |location: &str| {
            is_remote_location(&Url::parse(&resolve_location(location).unwrap()).unwrap())
        };
        assert!(!is_remote("/tmp/dataset/"));
        assert!(!is_remote("file:///tmp/dataset/"));
        assert!(!is_remote("memory:///"));
        assert!(is_remote("s3a://bucket.endpoint/dataset/"));
    }

    #[test]
    fn memory_limit_leaves_memory_for_caches() {
        const GIB: usize = 1024 * 1024 * 1024;
        assert_eq!(memory_limit_for(10 * GIB, 0), 8 * GIB);
        assert_eq!(memory_limit_for(10 * GIB, 2 * GIB), 6 * GIB);
        assert_eq!(memory_limit_for(10 * GIB, 9 * GIB), GIB);
    }
}
