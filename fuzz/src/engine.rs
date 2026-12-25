//! The different configurations of RDF Fusion that are compared with each other.

use crate::extension::Extensions;
use crate::rng::Rng;
use anyhow::Context;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::SessionConfig;
use deltalake::logstore::{IORuntime, StorageConfig, logstore_with};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use oxigraph::model::Quad;
use rdf_fusion::common::config::{OptimizationLevel, RdfFusionOptions};
use rdf_fusion::common::{GraphName, RdfFormat, RdfInput, RdfSortOrder};
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion::execution::{
    RdfFusionContextBuilder, default_runtime_env_builder,
    session_config_from_env_for_rdf_fusion,
};
use rdf_fusion::storage::delta::{DeltaQuadsStorageBuilder, LoadMode};
use rdf_fusion::storage::parquet::{ParquetQuadStorage, RdfParquetLoader};
use rdf_fusion::store::Store;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use std::str::FromStr;
use std::sync::Arc;
use tokio::runtime::Handle;
use url::Url;

/// The storage of an engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Storage {
    Memory,
    ParquetString,
    ParquetPlainTerm,
    DeltaString,
    DeltaPlainTerm,
    DeltaObjectId,
}

impl Storage {
    /// All storages.
    pub const ALL: &[Storage] = &[
        Storage::Memory,
        Storage::ParquetString,
        Storage::ParquetPlainTerm,
        Storage::DeltaString,
        Storage::DeltaPlainTerm,
        Storage::DeltaObjectId,
    ];

    /// The storages that support updates.
    pub const UPDATABLE: &[Storage] = &[
        Storage::Memory,
        Storage::DeltaString,
        Storage::DeltaPlainTerm,
        Storage::DeltaObjectId,
    ];

    /// Returns whether this is a Parquet storage. Its loader renames blank nodes.
    pub fn is_parquet(self) -> bool {
        matches!(self, Self::ParquetString | Self::ParquetPlainTerm)
    }

    /// Returns whether this is a Delta Lake storage.
    pub fn is_delta(self) -> bool {
        matches!(
            self,
            Self::DeltaString | Self::DeltaPlainTerm | Self::DeltaObjectId
        )
    }

    fn encoding(self) -> QuadStorageEncodingName {
        match self {
            Self::ParquetPlainTerm | Self::DeltaPlainTerm => {
                QuadStorageEncodingName::PlainTerm
            }
            Self::DeltaObjectId => QuadStorageEncodingName::ObjectId,
            Self::Memory | Self::ParquetString | Self::DeltaString => {
                QuadStorageEncodingName::String
            }
        }
    }
}

/// How much of the data has been compacted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Compaction {
    /// All quads are only in the log.
    None,
    /// The first half of the quads is in the quad tables, the remaining ones are in the log.
    Half,
    /// All quads are in the quad tables.
    Full,
}

/// A configuration of RDF Fusion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineSpec {
    pub storage: Storage,
    /// One of `none`, `default`, and `full`.
    pub optimization_level: String,
    pub compaction: Compaction,
    pub partitions: usize,
    pub batch_size: usize,
    /// Whether small scans are executed during planning.
    pub eager_scans: bool,
    /// The number of sort orders of a Parquet storage.
    pub sort_orders: usize,
}

impl EngineSpec {
    /// The default configuration on the in-memory storage.
    pub fn memory() -> Self {
        Self::new(Storage::Memory)
    }

    /// The default configuration on `storage`.
    pub fn new(storage: Storage) -> Self {
        Self {
            storage,
            optimization_level: OptimizationLevel::Default.to_string(),
            compaction: Compaction::Full,
            partitions: 1,
            batch_size: 4096,
            eager_scans: false,
            sort_orders: 1,
        }
    }

    /// Generates a random configuration.
    pub fn random(rng: &mut Rng, storages: &[Storage]) -> Self {
        Self {
            storage: *rng.pick(storages),
            optimization_level: (*rng.pick(&["none", "default", "full"])).to_owned(),
            compaction: *rng.pick(&[
                Compaction::None,
                Compaction::Half,
                Compaction::Full,
            ]),
            partitions: *rng.pick(&[1, 1, 3]),
            batch_size: *rng.pick(&[4096, 4096, 2]),
            eager_scans: rng.chance(30),
            sort_orders: rng.below(4),
        }
    }

    /// Returns whether the engine keeps the labels of the blank nodes in the data.
    pub fn keeps_blank_nodes(&self) -> bool {
        !self.storage.is_parquet()
    }

    /// Creates the session configuration for this engine.
    pub fn session_config(&self) -> anyhow::Result<SessionConfig> {
        let mut options = RdfFusionOptions::default();
        // The default directory is shared between all stores on this machine.
        options.local.work_dir = None;
        options.execution.optimization_level =
            OptimizationLevel::from_str(&self.optimization_level)
                .map_err(anyhow::Error::msg)?;
        options.execution.small_scan_threshold =
            if self.eager_scans { 1024 * 1024 } else { 0 };

        if self.partitions > 1 {
            // Split even tiny files into chunks.
            options.storage.rdf_files.parallel_parsing_min_chunk_size = 1;
        }

        let mut config = session_config_from_env_for_rdf_fusion()?
            .with_target_partitions(self.partitions)
            .with_batch_size(self.batch_size);
        config.options_mut().execution.parquet.pushdown_filters = true;
        config.options_mut().extensions.insert(options);
        Ok(config)
    }

    /// Creates a store with the given quads.
    pub async fn create_store(
        &self,
        quads: &[Quad],
        extensions: &Extensions,
    ) -> anyhow::Result<Store> {
        if self.storage.is_parquet() {
            return self.create_parquet_store(quads, extensions).await;
        }

        let store = OpenedStore::create(self, extensions, Arc::new(InMemory::new()))
            .await?
            .store;
        match self.compaction {
            Compaction::None => store.extend(quads.iter().cloned()).await?,
            Compaction::Half => {
                let (first, second) = quads.split_at(quads.len() / 2);
                store.extend(first.iter().cloned()).await?;
                store.optimize().await?;
                store.extend(second.iter().cloned()).await?;
            }
            Compaction::Full => {
                store.extend(quads.iter().cloned()).await?;
                store.optimize().await?;
            }
        }
        store.validate().await?;
        Ok(store)
    }

    async fn create_parquet_store(
        &self,
        quads: &[Quad],
        extensions: &Extensions,
    ) -> anyhow::Result<Store> {
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        self.write_parquet(quads, &object_store).await?;
        self.open_parquet(&object_store, extensions).await
    }

    /// Writes the quads into a Parquet storage in `object_store`.
    pub async fn write_parquet(
        &self,
        quads: &[Quad],
        object_store: &Arc<dyn ObjectStore>,
    ) -> anyhow::Result<()> {
        let data = quads
            .iter()
            .map(|quad| format!("{quad} .\n"))
            .collect::<String>();
        object_store
            .put(&"input/data.nq".into(), PutPayload::from(data.into_bytes()))
            .await?;
        let context = RdfFusionContextBuilder::new()
            .with_runtime_env(Some(create_runtime_env(object_store)?))
            .with_session_config(Some(self.session_config()?))
            .build()?;
        let sort_orders = ["NATIVE(GSPO)", "NATIVE(GPOS)", "NATIVE(GOSP)"]
            .iter()
            .take(self.sort_orders)
            .map(|order| RdfSortOrder::from_str(order))
            .collect::<Result<_, _>>()?;
        RdfParquetLoader::try_new(
            context.session_context().clone(),
            context.create_view(),
            self.storage.encoding(),
            sort_orders,
        )?
        .load_many(
            vec![RdfInput::new_with_format(
                Url::parse("memory:///input/data.nq")?,
                GraphName::DefaultGraph,
                RdfFormat::NQuads,
            )],
            self.parquet_url(),
        )
        .await?;
        Ok(())
    }

    /// Opens the Parquet storage in `object_store`.
    pub async fn open_parquet(
        &self,
        object_store: &Arc<dyn ObjectStore>,
        extensions: &Extensions,
    ) -> anyhow::Result<Store> {
        let runtime_env = create_runtime_env(object_store)?;
        let config = self.session_config()?;
        let context = RdfFusionContextBuilder::new()
            .with_runtime_env(Some(Arc::clone(&runtime_env)))
            .with_session_config(Some(config.clone()))
            .build()?;
        let storage = ParquetQuadStorage::builder(self.parquet_url())
            .with_encoding(self.storage.encoding())
            .build(&context.session_context().state())
            .await?;
        let builder = RdfFusionContextBuilder::new()
            .with_storage(Arc::new(storage))
            .with_runtime_env(Some(runtime_env))
            .with_session_config(Some(config));
        Ok(Store::new(extensions.configure(builder).build()?))
    }

    fn parquet_url(&self) -> Url {
        // A directory is a dataset that supports multiple sort orders.
        let url = if self.sort_orders == 0 {
            "memory:///dataset.parquet"
        } else {
            "memory:///dataset/"
        };
        Url::parse(url).expect("The URL is valid")
    }
}

impl Display for EngineSpec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}/{}", self.storage, self.optimization_level)?;
        if self.storage.is_delta() {
            write!(f, "/compaction={:?}", self.compaction)?;
        }
        if self.storage.is_parquet() {
            write!(f, "/sort_orders={}", self.sort_orders)?;
        }
        if self.partitions != 1 {
            write!(f, "/partitions={}", self.partitions)?;
        }
        if self.batch_size != 4096 {
            write!(f, "/batch_size={}", self.batch_size)?;
        }
        if self.eager_scans {
            f.write_str("/eager_scans")?;
        }
        Ok(())
    }
}

/// A store that can be closed and opened again.
pub struct OpenedStore {
    pub store: Store,
    spec: EngineSpec,
    extensions: Extensions,
    object_store: Arc<dyn ObjectStore>,
}

impl OpenedStore {
    /// Opens the store in `object_store`, or creates it if the object store is empty.
    pub async fn create(
        spec: &EngineSpec,
        extensions: &Extensions,
        object_store: Arc<dyn ObjectStore>,
    ) -> anyhow::Result<Self> {
        let runtime_env = create_runtime_env(&object_store)?;
        let config = spec.session_config()?;
        let builder = RdfFusionContextBuilder::new()
            .with_runtime_env(Some(Arc::clone(&runtime_env)))
            .with_session_config(Some(config));
        let builder = if spec.storage.is_delta() {
            // Only used for its session state.
            let context = RdfFusionContextBuilder::new()
                .with_runtime_env(Some(runtime_env))
                .with_session_config(Some(spec.session_config()?))
                .build()?;
            let log_store = logstore_with(
                Arc::clone(&object_store),
                &Url::parse("memory:///")?,
                StorageConfig::default()
                    .with_io_runtime(IORuntime::RT(Handle::current())),
            )?;
            let storage = DeltaQuadsStorageBuilder::new()
                .with_encoding(spec.storage.encoding())
                .with_log_store(log_store)
                .with_load_mode(LoadMode::Load(Box::new(
                    context.session_context().state(),
                )))
                .build()
                .await
                .context("Could not open the Delta storage")?;
            builder.with_storage(Arc::new(storage))
        } else {
            builder.in_memory()
        };
        Ok(Self {
            store: Store::new(extensions.configure(builder).build()?),
            spec: spec.clone(),
            extensions: extensions.clone(),
            object_store,
        })
    }

    /// Closes the store and opens it again. In-memory stores are not persistent and stay open.
    pub async fn reopen(self) -> anyhow::Result<Self> {
        if !self.spec.storage.is_delta() {
            return Ok(self);
        }
        drop(self.store);
        Self::create(&self.spec, &self.extensions, self.object_store).await
    }
}

/// Creates a runtime environment that resolves `memory:///` to `object_store`.
fn create_runtime_env(
    object_store: &Arc<dyn ObjectStore>,
) -> anyhow::Result<Arc<RuntimeEnv>> {
    let runtime_env = default_runtime_env_builder().build_arc()?;
    runtime_env
        .register_object_store(&Url::parse("memory:///")?, Arc::clone(object_store));
    Ok(runtime_env)
}
