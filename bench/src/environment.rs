use crate::benchmarks::BenchmarkName;
use crate::requirement::BenchRequirement;
use crate::utils::print_store_stats;
use crate::{BenchQuadStorageTypeArg, BenchmarkingConfig, QuadStorageLocationArg};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::object_store::memory::InMemory;
use datafusion::prelude::SessionConfig;
use deltalake::logstore::{IORuntime, StorageConfig, logstore_with};
use rdf_fusion::common::config::{RdfFusionOptions, RdfFusionSessionConfigExt};
use rdf_fusion::common::{GraphName, RdfFormat, RdfInput};
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion::execution::{
    RdfFusionContextBuilder, default_runtime_env_builder,
    session_config_from_env_for_rdf_fusion,
};
use rdf_fusion::storage::delta::{DeltaQuadsStorageBuilder, LoadMode};
use rdf_fusion::storage::parquet::ParquetQuadStorage;
use rdf_fusion::storage::parquet::RdfParquetLoader;
use rdf_fusion::storage::rdf_files::{RdfFileScanOptions, RdfFileSourceConfig};
use rdf_fusion::store::Store;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::runtime::Handle;
use url::Url;

pub struct RdfFusionBenchContext {
    /// General options for the benchmarks.
    config: BenchmarkingConfig,
    /// The path to existing benchmark files. This will always point to the root of the bench_files
    /// directory.
    bench_files_dir: PathBuf,
    /// The path to the data dir.
    data_dir: PathBuf,
    /// The path to the database dir.
    databases_dir: PathBuf,
    /// The path to the results dir.
    results_dir: PathBuf,
    /// The in-memory object store (`memory://`). It is shared by all runtime environments of this
    /// context, such that data written by one (e.g., a dumped Parquet file) can be read by another.
    memory_object_store: Arc<InMemory>,
}

/// A builder for [`RdfFusionBenchContext`].
pub struct RdfFusionBenchContextBuilder {
    config: BenchmarkingConfig,
    bench_files_dir: PathBuf,
    data_dir: PathBuf,
    databases_dir: PathBuf,
    results_dir: PathBuf,
}

impl RdfFusionBenchContextBuilder {
    pub fn new(
        config: BenchmarkingConfig,
        bench_files_dir: PathBuf,
        data_dir: PathBuf,
        databases_dir: PathBuf,
        results_dir: PathBuf,
    ) -> Self {
        Self {
            config,
            bench_files_dir,
            data_dir,
            databases_dir,
            results_dir,
        }
    }

    pub fn with_storage_type(mut self, storage_type: BenchQuadStorageTypeArg) -> Self {
        self.config.storage_type = storage_type;
        self
    }

    pub fn with_storage_location(
        mut self,
        storage_location: QuadStorageLocationArg,
    ) -> Self {
        self.config.storage_location = storage_location;
        self
    }

    /// Allows configuring the engine.
    pub fn with_configure_engine(
        mut self,
        engine_config: impl FnOnce(SessionConfig) -> SessionConfig,
    ) -> Self {
        let config = engine_config(self.config.data_fusion_config);
        self.config.data_fusion_config = config;
        self
    }

    pub fn build(mut self) -> RdfFusionBenchContext {
        if self
            .config
            .data_fusion_config
            .rdf_fusion_options()
            .is_none()
        {
            self.config
                .data_fusion_config
                .options_mut()
                .extensions
                .insert(RdfFusionOptions::default());
        }

        RdfFusionBenchContext {
            config: self.config,
            bench_files_dir: self.bench_files_dir,
            data_dir: self.data_dir,
            databases_dir: self.databases_dir,
            results_dir: self.results_dir,
            memory_object_store: Arc::new(InMemory::new()),
        }
    }
}

impl RdfFusionBenchContext {
    /// Creates a new [RdfFusionBenchContextBuilder].
    pub fn builder(
        options: BenchmarkingConfig,
        bench_files_dir: PathBuf,
        data_dir: PathBuf,
        database_dir: PathBuf,
        results_dir: PathBuf,
    ) -> RdfFusionBenchContextBuilder {
        RdfFusionBenchContextBuilder::new(
            options,
            bench_files_dir,
            data_dir,
            database_dir,
            results_dir,
        )
    }

    /// Creates a new [RdfFusionBenchContext] used in the criterion benchmarks.
    pub fn new_for_criterion(
        data_dir: PathBuf,
        storage_encoding: QuadStorageEncodingName,
        target_partitions: usize,
    ) -> RdfFusionBenchContextBuilder {
        let mut config = session_config_from_env_for_rdf_fusion()
            .expect("Could not create session config");
        config.options_mut().execution.target_partitions = target_partitions;
        config.options_mut().execution.parquet.pushdown_filters = true;
        // A fixed writer identifier keeps the size of the Parquet files (and, hence, the
        // snapshots) independent of the crate version.
        config.options_mut().execution.parquet.created_by = "rdf-fusion test".to_owned();

        let mut options = RdfFusionOptions::from_env().expect("Could not create options");
        options.storage.delta.assume_single_node = true;
        config.options_mut().extensions.insert(options);

        let options = BenchmarkingConfig::new()
            .with_storage_encoding(storage_encoding)
            .with_storage_location(QuadStorageLocationArg::InMemory)
            .with_storage_type(BenchQuadStorageTypeArg::DeltaQuads)
            .with_data_fusion_config(config);

        let database_dir = tempfile::tempdir().unwrap().keep();
        let results_dir = tempfile::tempdir().unwrap().keep();

        RdfFusionBenchContextBuilder::new(
            options,
            PathBuf::from("./bench_files"),
            data_dir,
            database_dir,
            results_dir,
        )
    }

    /// Returns the [BenchmarkingConfig] for this context.
    pub fn options(&self) -> &BenchmarkingConfig {
        &self.config
    }

    pub fn bench_files_dir(&self) -> &Path {
        &self.bench_files_dir
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn databases_dir(&self) -> &Path {
        &self.databases_dir
    }

    pub fn results_dir(&self) -> &Path {
        &self.results_dir
    }

    /// Resolves a path to a `file://` URL.
    pub fn resolve_path_to_url(&self, path: &Path) -> anyhow::Result<String> {
        let full_path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()?.join(path)
        };
        Ok(format!("file://{}", full_path.display()))
    }

    /// Creates a new bencher and modifies the context for this benchmark.
    pub fn create_benchmark_context(
        &self,
        benchmark_name: BenchmarkName,
    ) -> anyhow::Result<BenchmarkContext<'_>> {
        Ok(BenchmarkContext {
            context: self,
            benchmark_name,
        })
    }
}

/// A benchmarker that can be used to execute benchmarks.
///
/// It holds a reference to the current context to store its results.
pub struct BenchmarkContext<'ctx> {
    /// Reference to the benchmarking context.
    context: &'ctx RdfFusionBenchContext,
    /// Name of the benchmark that is being executed.
    benchmark_name: BenchmarkName,
}

impl<'ctx> BenchmarkContext<'ctx> {
    /// Returns a reference to the benchmarking context.
    pub fn parent(&self) -> &RdfFusionBenchContext {
        self.context
    }

    /// Returns the name of the benchmark that is being executed.
    pub fn benchmark_name(&self) -> BenchmarkName {
        self.benchmark_name
    }

    /// Provides access to the benchmark files. This will always point to the root of the
    /// bench_files directory.
    pub fn bench_files_dir(&self) -> PathBuf {
        self.context.bench_files_dir.clone()
    }

    /// Returns the path to the results directory of this benchmark.
    pub fn data_dir(&self) -> PathBuf {
        self.context
            .data_dir
            .join(self.benchmark_name.data_dir_name())
    }

    /// Returns the path to the database directory of this benchmark.
    pub fn databases_dir(&self) -> PathBuf {
        self.context
            .databases_dir
            .join(self.benchmark_name.data_dir_name())
    }

    /// Returns the path to the results directory of this benchmark.
    pub fn results_dir(&self) -> PathBuf {
        let mut name = self.benchmark_name.results_dir_name();
        if let Some(postfix) = &self.context.config.results_postfix {
            name = format!("{name}-{postfix}");
        }
        self.context.results_dir.join(name)
    }

    /// Returns the RDF Fusion configuration.
    pub fn rdf_fusion_options(&self) -> &RdfFusionOptions {
        self.context
            .config
            .data_fusion_config
            .options()
            .extensions
            .get::<RdfFusionOptions>()
            .expect("Failed to get RDF Fusion options")
    }

    /// Creates a [RuntimeEnv] with the configured memory limits and caching.
    pub async fn create_runtime_env(&self) -> Arc<RuntimeEnv> {
        let mut builder = default_runtime_env_builder();
        if let Some(memory_limit) = self.context.config.memory_limit {
            builder = builder.with_memory_limit(memory_limit, 1.0);
        }

        let registry = Arc::clone(&builder.object_store_registry);
        registry.register_store(
            &Url::parse("memory:///").unwrap(),
            Arc::clone(&self.context.memory_object_store) as _,
        );

        builder = builder.with_object_store_registry(registry);

        builder.build_arc().expect("Failed to build RuntimeEnv")
    }

    /// Resolves a path to a `file://` URL.
    pub fn resolve_path_to_url(&self, path: &Path) -> anyhow::Result<String> {
        self.context.resolve_path_to_url(path)
    }

    /// Dumps the given sources to a Parquet dataset (`dataset/`) in the database directory.
    ///
    /// The dataset is a directory that contains one quad table for each sort order of the RDF
    /// Fusion options, or a single unsorted quad table if there is none (see
    /// [`RdfParquetLoader::load_many`]).
    pub async fn dump_to_parquet(
        &self,
        sources: Vec<(GraphName, RdfFileSourceConfig)>,
    ) -> anyhow::Result<()> {
        let sort_orders = self
            .rdf_fusion_options()
            .storage
            .parquet
            .sort_orders
            .clone();

        // The trailing `/` marks the URL as the directory of a dataset.
        let url_raw = match self.context.config.storage_location {
            QuadStorageLocationArg::InMemory => {
                format!(
                    "memory:///databases/{}/dataset/",
                    self.benchmark_name.data_dir_name()
                )
            }
            QuadStorageLocationArg::OnDisk => {
                let dataset_path = self.databases_dir().join("dataset");
                if dataset_path.exists() {
                    std::fs::remove_dir_all(&dataset_path)?;
                }
                std::fs::create_dir_all(self.databases_dir())?;
                format!("{}/", self.resolve_path_to_url(&dataset_path)?)
            }
        };
        let url = Url::parse(&url_raw).expect("Invalid URL");

        let delta_storage = Arc::new(DeltaQuadsStorageBuilder::new().build().await?);
        let runtime_env = self.create_runtime_env().await;

        let session_config = self.context.config.data_fusion_config.clone();
        let context = RdfFusionContextBuilder::new()
            .with_storage(delta_storage)
            .with_session_config(Some(session_config))
            .with_runtime_env(Some(runtime_env))
            .build()?;

        let loader = RdfParquetLoader::try_new(
            context.session_context().clone(),
            context.create_view(),
            QuadStorageEncodingName::String,
            sort_orders,
        )?;
        let inputs: Vec<_> = sources
            .into_iter()
            .map(|(_, s)| {
                RdfInput::new_with_format(s.url, GraphName::DefaultGraph, s.format)
            })
            .collect();

        loader.load_many(inputs, url).await?;
        Ok(())
    }

    pub async fn create_store(&self) -> Store {
        let runtime_env = self.create_runtime_env().await;
        let rdf_fusion_config = self.rdf_fusion_options();

        let (base_url, object_store_url) = match self.context.config.storage_location {
            QuadStorageLocationArg::InMemory => (
                format!(
                    "memory:///databases/{}",
                    self.benchmark_name.data_dir_name()
                ),
                "memory://".to_string(),
            ),
            QuadStorageLocationArg::OnDisk => {
                let full_iri = self.prepare_database_directory();
                (full_iri, "file://".to_string())
            }
        };

        let session_state = SessionStateBuilder::new()
            .with_runtime_env(Arc::clone(&runtime_env))
            .with_config(self.context.config.data_fusion_config.clone())
            .build();

        let storage_backend: Arc<dyn rdf_fusion::extensions::storage::QuadStorage> =
            match self.context.config.storage_type {
                BenchQuadStorageTypeArg::DeltaQuads => {
                    let url = Url::parse(&base_url).unwrap();
                    let object_store_url =
                        ObjectStoreUrl::parse(&object_store_url).unwrap();

                    let object_store = runtime_env
                        .object_store(&object_store_url)
                        .expect("Failed to get object store");
                    let log_store = logstore_with(
                        Arc::clone(&object_store),
                        &url,
                        StorageConfig::default()
                            .with_io_runtime(IORuntime::RT(Handle::current())),
                    )
                    .expect("Failed to create log store");

                    Arc::new(
                        DeltaQuadsStorageBuilder::new()
                            .with_log_store(log_store)
                            .with_load_mode(LoadMode::Load(Box::new(session_state)))
                            .with_encoding(self.context.config.storage_encoding)
                            .with_log_max_age(rdf_fusion_config.storage.delta.log_max_age)
                            .build()
                            .await
                            .expect("Failed to create DeltaQuadsStorage"),
                    )
                }
                BenchQuadStorageTypeArg::Parquet => {
                    if matches!(
                        self.context.config.storage_encoding,
                        QuadStorageEncodingName::ObjectId
                    ) {
                        panic!("Parquet encoding not supported for ObjectId");
                    }

                    let url = Url::parse(&format!("{base_url}/dataset/")).unwrap();
                    let storage = ParquetQuadStorage::builder(url)
                        .with_encoding(self.context.config.storage_encoding)
                        .with_options(rdf_fusion_config.storage.parquet.clone())
                        .build(&session_state)
                        .await
                        .expect("Failed to create ParquetQuadStorage");
                    Arc::new(storage)
                }
            };

        let context = RdfFusionContextBuilder::new()
            .with_storage(storage_backend)
            .with_session_config(Some(self.context.config.data_fusion_config.clone()))
            .with_runtime_env(Some(runtime_env))
            .build()
            .expect("Failed to create RdfFusionContext");
        Store::new(context)
    }

    /// Creates a [`Store`] that contains the triples of the N-Triples file at `path`.
    ///
    /// For Delta Quads, the triples are loaded into a fresh store that is then optimized. For
    /// Parquet, the triples are dumped to a Parquet dataset that backs the store.
    pub async fn prepare_store_from_ntriples(
        &self,
        path: &Path,
        print_info: bool,
    ) -> anyhow::Result<Store> {
        match self.context.config.storage_type {
            BenchQuadStorageTypeArg::DeltaQuads => {
                self.prepare_delta_store(path, print_info).await
            }
            BenchQuadStorageTypeArg::Parquet => {
                self.prepare_parquet_store(path, print_info).await
            }
        }
    }

    async fn prepare_parquet_store(
        &self,
        path: &Path,
        print_info: bool,
    ) -> anyhow::Result<Store> {
        if print_info {
            println!("Generating Parquet dataset ...");
        }
        let url = self.resolve_path_to_url(path)?;

        let source = RdfFileSourceConfig {
            url: Url::parse(&url)?,
            format: RdfFormat::NTriples,
        };

        self.dump_to_parquet(vec![(GraphName::DefaultGraph, source)])
            .await?;

        if print_info {
            println!("Parquet dataset generated.");
        }
        Ok(self.create_store().await)
    }

    async fn prepare_delta_store(
        &self,
        path: &Path,
        print_info: bool,
    ) -> anyhow::Result<Store> {
        let start = datafusion::common::instant::Instant::now();
        if print_info {
            println!("Creating store and loading data ...");
        }

        let data = tokio::fs::File::open(path).await?;

        let store: Store = self.create_store().await;
        store
            .load_from_reader(data, RdfFileScanOptions::with_format(RdfFormat::NTriples))
            .await?;
        let duration = start.elapsed();

        if print_info {
            println!(
                "Store created and data loaded. Took {} ms.",
                duration.as_millis()
            );
        }

        let start = datafusion::common::instant::Instant::now();
        store.optimize().await?;

        if print_info {
            let duration = start.elapsed();
            println!("Store optimized. Took {} ms.", duration.as_millis());
            print_store_stats(&store).await?;
        }

        Ok(store)
    }

    /// Prepares the directory where the database is stored.
    fn prepare_database_directory(&self) -> String {
        let database_dir = self.databases_dir();

        let full_path = if database_dir.is_absolute() {
            database_dir.clone()
        } else {
            std::env::current_dir()
                .expect("Failed to get current directory")
                .join(database_dir.as_path())
        };

        match self.context.config.storage_type {
            BenchQuadStorageTypeArg::DeltaQuads => {
                if full_path.exists() {
                    std::fs::remove_dir_all(&full_path)
                        .expect("Failed to remove existing directory");
                }
                std::fs::create_dir_all(&full_path).expect("Failed to create directory");
            }
            BenchQuadStorageTypeArg::Parquet => {
                if !full_path.exists() {
                    std::fs::create_dir_all(&full_path)
                        .expect("Failed to create directory");
                }
            }
        }

        let full_path = full_path
            .canonicalize()
            .expect("Failed to resolve absolute path");

        format!("file://{}", full_path.display())
    }

    /// Ensures that the `requirement` is fulfilled in this context.
    pub fn ensure_requirement(
        &self,
        requirement: BenchRequirement,
    ) -> anyhow::Result<()> {
        match requirement {
            BenchRequirement::FileExists(path) => {
                if !path.exists() {
                    anyhow::bail!(
                        "File {} does not exist. Please run the preparation script.",
                        path.display()
                    );
                }
                Ok(())
            }
            BenchRequirement::DirectoryExists(path) => {
                if !path.exists() {
                    anyhow::bail!(
                        "Directory {} does not exist. Please run the preparation script.",
                        path.display()
                    );
                }
                Ok(())
            }
        }
    }
}
