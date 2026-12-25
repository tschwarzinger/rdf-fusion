use crate::engine::RdfFusionContext;
use crate::planner::ExtensionPlannerRef;
use datafusion::common::config::ConfigExtension;
use datafusion::execution::cache::cache_manager::CacheManagerConfig;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::prelude::SessionConfig;
use rdf_fusion_common::DFResult;
use rdf_fusion_common::config::RdfFusionOptions;
use rdf_fusion_common::memory::{MemoryFraction, saturating_bytes};
use rdf_fusion_encoding::typed_family::{TypedFamilyEncoding, TypedFamilyRef};
use rdf_fusion_extensions::storage::QuadStorage;
use rdf_fusion_extensions::{FnAggregateUDF, FnScalarUDF};
use rdf_fusion_logical::bgp::BgpExtraction;
use rdf_fusion_storage::memory::MemoryQuadStorage;
use std::iter::once;
use std::sync::Arc;
use url::Url;

/// A builder for creating a new [`RdfFusionContext`] instance.
pub struct RdfFusionContextBuilder {
    storage: Option<Arc<dyn QuadStorage>>,
    session_config: Option<SessionConfig>,
    query_runtime: Option<Arc<RuntimeEnv>>,
    register_in_memory_store: bool,
    scalar_functions: Vec<FnScalarUDF>,
    aggregate_functions: Vec<FnAggregateUDF>,
    typed_families: Vec<TypedFamilyRef>,
    bgp_extractions: Vec<Arc<dyn BgpExtraction>>,
    extension_planners: Vec<ExtensionPlannerRef>,
    config_extensions: Vec<ConfigureSession>,
}

/// Changes a [`SessionConfig`].
type ConfigureSession = Box<dyn FnOnce(&mut SessionConfig) + Send + Sync>;

impl Default for RdfFusionContextBuilder {
    fn default() -> Self {
        Self::new().with_single_partition_session_config()
    }
}

impl RdfFusionContextBuilder {
    /// Creates a new builder.
    pub fn new() -> Self {
        Self {
            storage: None,
            session_config: None,
            query_runtime: None,
            register_in_memory_store: true,
            scalar_functions: Vec::new(),
            aggregate_functions: Vec::new(),
            typed_families: Vec::new(),
            bgp_extractions: Vec::new(),
            extension_planners: Vec::new(),
            config_extensions: Vec::new(),
        }
    }

    /// Creates a new builder and loads its [`SessionConfig`] from the environment.
    pub fn new_from_env() -> DFResult<Self> {
        Ok(Self::new()
            .with_session_config(Some(session_config_from_env_for_rdf_fusion()?)))
    }

    /// Sets the DataFusion [`SessionConfig`] for this RDF Fusion instance.
    pub fn with_session_config(mut self, session_config: Option<SessionConfig>) -> Self {
        self.session_config = session_config;
        self
    }

    /// Sets the DataFusion [`SessionConfig`] for this RDF Fusion instance.
    pub fn with_single_partition_session_config(self) -> Self {
        let mut session_config = SessionConfig::new()
            .with_batch_size(DEFAULT_BATCH_SIZE)
            .with_target_partitions(1);
        apply_rdf_fusion_parquet_defaults(&mut session_config);
        let options = session_config.options_mut();
        options.execution.parquet.pushdown_filters = true;
        // The BGP planner orders the inner joins itself (see
        // `session_config_from_env_for_rdf_fusion`).
        options.optimizer.join_reordering = false;
        options.optimizer.hash_join_inlist_pushdown_max_size =
            HASH_JOIN_INLIST_PUSHDOWN_MAX_SIZE;
        self.with_session_config(Some(session_config))
    }

    /// Sets the [`RuntimeEnv`] for this RDF Fusion instance. This can be used to limit the amount
    /// of memory used by the instance. Use [`default_runtime_env_builder`] as a starting point to
    /// keep RDF Fusion's defaults.
    pub fn with_runtime_env(mut self, query_runtime: Option<Arc<RuntimeEnv>>) -> Self {
        self.query_runtime = query_runtime;
        self
    }

    /// Sets the storage backend of this RDF Fusion instance.
    pub fn with_storage(mut self, storage: Arc<dyn QuadStorage>) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Creates a simple in-memory storage for small datasets (e.g., in tests).
    ///
    /// The storage keeps all quads in an indexed in-memory dataset. It is not designed for large
    /// datasets. See [`MemoryQuadStorage`] for details.
    ///
    /// For larger datasets, use [`Self::with_storage`] with a scalable storage (e.g., the Delta
    /// Lake storage).
    pub fn in_memory(self) -> Self {
        self.with_storage(Arc::new(MemoryQuadStorage::new()))
    }

    /// Sets whether an in-memory object store should be registered.
    ///
    /// This in-memory store is used by the Parquet and DeltaQuads storage backends.
    ///
    /// Enabled by default.
    pub fn with_in_memory_object_store(mut self, register_in_memory_store: bool) -> Self {
        self.register_in_memory_store = register_in_memory_store;
        self
    }

    /// Add extra [typed families](rdf_fusion_encoding::typed_family::TypedFamily) to this RDF Fusion instance.
    ///
    /// This controls the types of [`TypedFamily`](rdf_fusion_encoding::typed_family::TypedFamily) RDF Fusion is
    /// able to process, e.g. [`DateTime`](rdf_fusion_encoding::typed_family::DateTimeFamily).
    ///
    /// # Important
    /// The [default families](TypedFamilyEncoding::default_families) are always registered and must not
    /// be supplied as argument to this method.
    pub fn with_typed_families(mut self, families: Vec<TypedFamilyRef>) -> Self {
        self.typed_families.extend(families);
        self
    }

    /// Add extra scalar functions to this RDF Fusion instance.
    ///
    /// This is mostly useful for users seeking to integrate their functions with RDF Fusion.
    ///
    /// # Important
    /// The default scalar functions are always registered and must not
    /// be supplied as argument to this method.
    pub fn with_scalar_functions(mut self, functions: Vec<FnScalarUDF>) -> Self {
        self.scalar_functions.extend(functions);
        self
    }

    /// Add extra aggregate functions to this RDF Fusion instance.
    ///
    /// This is mostly useful for users seeking to integrate their functions with RDF Fusion.
    ///
    /// # Important
    /// The default aggregate functions are always registered and must not
    /// be supplied as argument to this method.
    pub fn with_aggregate_functions(mut self, functions: Vec<FnAggregateUDF>) -> Self {
        self.aggregate_functions.extend(functions);
        self
    }

    /// Adds extractions that can take over the evaluation of a part of a basic graph pattern.
    ///
    /// Extractions are tried in the order of their registration. See [`BgpExtraction`] for details.
    /// If the extractions use custom logical nodes, their planners must be registered with
    /// [`Self::with_extension_planners`].
    pub fn with_bgp_extractions(
        mut self,
        extractions: Vec<Arc<dyn BgpExtraction>>,
    ) -> Self {
        self.bgp_extractions.extend(extractions);
        self
    }

    /// Adds planners that translate the custom logical nodes of extensions to physical plans.
    pub fn with_extension_planners(mut self, planners: Vec<ExtensionPlannerRef>) -> Self {
        self.extension_planners.extend(planners);
        self
    }

    /// Adds the options of an extension to the [`SessionConfig`].
    ///
    /// The options are ignored if the [`SessionConfig`] already contains options of this type.
    pub fn with_config_extension<T: ConfigExtension>(mut self, options: T) -> Self {
        self.config_extensions.push(Box::new(move |config| {
            let extensions = &mut config.options_mut().extensions;
            if extensions.get::<T>().is_none() {
                extensions.insert(options);
            }
        }));
        self
    }

    /// Consumes the builder to create the [`RdfFusionContext`].
    pub fn build(self) -> DFResult<RdfFusionContext> {
        let mut session_config = match self.session_config {
            None => session_config_from_env_for_rdf_fusion()?,
            Some(session_config) => session_config,
        };

        for configure in self.config_extensions {
            configure(&mut session_config);
        }

        // Ensure RdfFusionConfig is registered
        if session_config
            .options()
            .extensions
            .get::<RdfFusionOptions>()
            .is_none()
        {
            session_config
                .options_mut()
                .extensions
                .insert(RdfFusionOptions::from_env()?);
        }

        let query_runtime = self.query_runtime.unwrap_or_else(|| {
            default_runtime_env_builder()
                .build_arc()
                .expect("Default runtime env")
        });

        // Ensure that we have an in-memory object store registered.
        if self.register_in_memory_store {
            let memory_url = Url::parse("memory://").unwrap();
            if query_runtime
                .object_store_registry
                .get_store(&memory_url)
                .is_err()
            {
                query_runtime.register_object_store(
                    &memory_url,
                    Arc::new(object_store::memory::InMemory::new()),
                );
            }
        }

        // Ensure the unknown family is always last.
        let families = {
            let mut default_families = TypedFamilyEncoding::default_families();
            let unknown_family = default_families
                .pop()
                .expect("default families should exist");
            default_families
                .into_iter()
                .chain(self.typed_families)
                .chain(once(unknown_family))
                .collect()
        };

        let encoding = Arc::new(TypedFamilyEncoding::new_with_families(families)?);

        let storage = self
            .storage
            .unwrap_or_else(|| Arc::new(MemoryQuadStorage::new()));

        let ctx = RdfFusionContext::new_with_extensions(
            session_config,
            query_runtime,
            storage,
            encoding,
            self.bgp_extractions,
            self.extension_planners,
        );

        // Register custom functions.
        let registry = ctx.functions();
        for udf in self.scalar_functions {
            registry.register_udf(udf(ctx.encodings().clone()))?;
        }
        for udaf in self.aggregate_functions {
            registry.register_udaf(udaf(ctx.encodings().clone()))?;
        }

        Ok(ctx)
    }
}

/// The limit of the memory of an IN list that a hash join pushes into its probe side (1 MiB).
///
/// DataFusion compares the allocated capacity of the IN list's array against this limit. Its
/// default (128 KiB) is too small for the IN lists of multi-column joins, which contain structs of
/// RDF terms. Without an IN list, the probe side only gets the range of the build side, which
/// prunes less (e.g., when looking up the values in another quad table).
const HASH_JOIN_INLIST_PUSHDOWN_MAX_SIZE: usize = 1024 * 1024;

/// Loads a [`SessionConfig`] from the environment with RDF Fusion defaults and [`RdfFusionOptions`]
/// installed.
pub fn session_config_from_env_for_rdf_fusion() -> DFResult<SessionConfig> {
    let mut session_config = SessionConfig::from_env()?;

    // The BGP planner orders the joins (and chooses their build sides) itself. Swapping the
    // inputs of all joins based on DataFusion's statistics is disabled by default. The inputs of
    // non-inner joins are still swapped (see `FastJoinSelection`).
    if std::env::var("DATAFUSION_EXECUTION_BATCH_SIZE").is_err() {
        session_config = session_config.with_batch_size(DEFAULT_BATCH_SIZE);
    }
    if std::env::var("DATAFUSION_OPTIMIZER_JOIN_REORDERING").is_err() {
        session_config.options_mut().optimizer.join_reordering = false;
    }
    if std::env::var("DATAFUSION_OPTIMIZER_HASH_JOIN_INLIST_PUSHDOWN_MAX_SIZE").is_err() {
        session_config
            .options_mut()
            .optimizer
            .hash_join_inlist_pushdown_max_size = HASH_JOIN_INLIST_PUSHDOWN_MAX_SIZE;
    }
    apply_rdf_fusion_parquet_defaults(&mut session_config);

    session_config
        .options_mut()
        .extensions
        .insert(RdfFusionOptions::from_env()?);

    Ok(session_config)
}

/// The memory of the Parquet metadata cache: 5% of the system's memory, between 64 MiB and 8 GiB.
///
/// The cache holds the metadata of the Parquet files, including their page indexes. With the
/// default page size ([`DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT`]), the page indexes of the three quad
/// tables of 1B quads take about 150 MiB. Queries must not reload the metadata from the files,
/// which is the case if the cache is too small for the metadata of all files.
const METADATA_CACHE_MEMORY: MemoryFraction = MemoryFraction {
    fraction: 0.05,
    min: 64 * 1024 * 1024,
    max: saturating_bytes(8 * 1024 * 1024 * 1024),
};

/// Returns the default size of DataFusion's metadata cache in bytes, which is sized based on the
/// system's memory.
pub fn default_metadata_cache_limit() -> usize {
    METADATA_CACHE_MEMORY.bytes()
}

/// Returns a [`RuntimeEnvBuilder`] with RDF Fusion's defaults.
///
/// Compared to DataFusion's defaults, the metadata cache is larger (see
/// [`default_metadata_cache_limit`]), such that the metadata of large graphs stays cached.
/// Furthermore, on Unix, local files are read with the [`OsPageCacheObjectStore`].
///
/// [`OsPageCacheObjectStore`]: rdf_fusion_storage::os_page_cache::OsPageCacheObjectStore
pub fn default_runtime_env_builder() -> RuntimeEnvBuilder {
    let builder = RuntimeEnvBuilder::new().with_cache_manager(
        CacheManagerConfig::default()
            .with_metadata_cache_limit(default_metadata_cache_limit()),
    );

    #[cfg(unix)]
    builder.object_store_registry.register_store(
        &Url::parse("file:///").expect("Valid URL"),
        Arc::new(rdf_fusion_storage::os_page_cache::OsPageCacheObjectStore::default()),
    );

    builder
}

/// The default number of rows of a data page in Parquet files.
///
/// Larger pages make the page indexes smaller, but selective lookups read more rows. With 4096
/// rows, the page indexes of 1B quads in three quad tables take about 150 MiB, which fits into
/// the default metadata cache of machines with 8 GiB of memory or more. Compared to pages of 1024
/// rows, the point lookups of BSBM Explore (10k products) need about 40% more instructions.
pub const DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT: usize = 4 * 1024;

/// The default target batch size for query execution.
///
/// Matches [`DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT`] (`4096`) so Parquet scans align with data page
/// boundaries, which is important for effective predicate caching.
pub const DEFAULT_BATCH_SIZE: usize = DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT;

/// The default number of rows of a row group in Parquet files.
pub const DEFAULT_MAX_ROW_GROUP_SIZE: usize = 256 * 1024;

/// The default maximum number of values in an `IN` list that DataFusion's Parquet pruning uses.
///
/// DataFusion's default (`20`) is small for selective join lookups whose dynamic `IN` lists often
/// contain dozens of keys. Raising it lets the Parquet reader prune row groups and pages directly
/// on open without falling back to range-only pruning or a second planning step.
pub const DEFAULT_MAX_IN_LIST_SIZE: usize = 150;

/// Applies RDF Fusion's defaults for reading and writing Parquet files to the `session_config`.
///
/// An option is only changed if it has not been set via its environment variable (e.g.,
/// `DATAFUSION_EXECUTION_PARQUET_MAX_ROW_GROUP_SIZE`). The defaults differ from DataFusion's
/// defaults as follows:
/// - Smaller pages and row groups allow more fine-grained pruning for selective lookups. They are
///   still large enough to keep the metadata of graphs with billions of quads small (see
///   [`DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT`] and [`DEFAULT_MAX_ROW_GROUP_SIZE`]).
/// - Longer statistics, as IRIs often share long prefixes.
/// - Bloom filters are written, with a number of distinct values that fits the row group size.
/// - Larger `max_in_list_size` ([`DEFAULT_MAX_IN_LIST_SIZE`]) so DataFusion's Parquet pruning can
///   prune larger dynamic `IN` lists directly.
pub fn apply_rdf_fusion_parquet_defaults(session_config: &mut SessionConfig) {
    let is_unset = |name: &str| {
        std::env::var(format!("DATAFUSION_EXECUTION_PARQUET_{name}")).is_err()
    };
    let parquet = &mut session_config.options_mut().execution.parquet;

    if is_unset("DATA_PAGE_ROW_COUNT_LIMIT") {
        parquet.data_page_row_count_limit = DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT;
    }
    if is_unset("MAX_ROW_GROUP_SIZE") {
        parquet.max_row_group_size = DEFAULT_MAX_ROW_GROUP_SIZE;
    }
    if is_unset("STATISTICS_TRUNCATE_LENGTH") {
        parquet.statistics_truncate_length = Some(256);
    }
    if is_unset("COLUMN_INDEX_TRUNCATE_LENGTH") {
        parquet.column_index_truncate_length = Some(256);
    }
    if is_unset("BLOOM_FILTER_ON_WRITE") {
        parquet.bloom_filter_on_write = true;
    }
    if is_unset("BLOOM_FILTER_NDV") && parquet.bloom_filter_on_write {
        parquet.bloom_filter_ndv = Some((parquet.max_row_group_size / 4) as u64);
    }
    if is_unset("MAX_IN_LIST_SIZE") {
        parquet.max_in_list_size = DEFAULT_MAX_IN_LIST_SIZE;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_max_in_list_size_is_applied_to_both_session_configs() {
        let single = RdfFusionContextBuilder::default()
            .build()
            .expect("builds default context");
        assert_eq!(
            single
                .session_context()
                .copied_config()
                .options()
                .execution
                .parquet
                .max_in_list_size,
            DEFAULT_MAX_IN_LIST_SIZE
        );

        let from_env = session_config_from_env_for_rdf_fusion()
            .expect("builds session config from env");
        assert_eq!(
            from_env.options().execution.parquet.max_in_list_size,
            DEFAULT_MAX_IN_LIST_SIZE
        );
    }

    #[test]
    fn default_batch_size_is_applied_to_both_session_configs() {
        let single = RdfFusionContextBuilder::default()
            .build()
            .expect("builds default context");
        assert_eq!(
            single.session_context().copied_config().batch_size(),
            DEFAULT_BATCH_SIZE
        );

        let from_env = session_config_from_env_for_rdf_fusion()
            .expect("builds session config from env");
        assert_eq!(from_env.batch_size(), DEFAULT_BATCH_SIZE);
    }
}
