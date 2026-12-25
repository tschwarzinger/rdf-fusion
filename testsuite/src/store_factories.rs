use crate::w3c::files::W3CTestRuntime;
use crate::w3c::utils::W3CTestUtils;
use crate::w3c::{StoreConfig, StoreFactory};
use ::rdf_fusion::encoding::QuadStorageEncodingName;
use ::rdf_fusion::execution::RdfFusionContextBuilder;
use ::rdf_fusion::storage::delta::DeltaQuadsStorageBuilder;
use ::rdf_fusion::storage::parquet::{ParquetQuadStorage, RdfParquetLoader};
use ::rdf_fusion::storage::rdf_files::RdfFileScanOptions;
use ::rdf_fusion::store::Store;
use datafusion::execution::runtime_env::RuntimeEnv;
use deltalake::logstore::{IORuntime, LogStoreRef, StorageConfig, logstore_with};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use rdf_fusion_common::{GraphName, RdfFormat, RdfInput};
use std::io::Cursor;
use std::mem::take;
use std::sync::Arc;
use tokio::runtime::Handle;

/// Registers a shared [`InMemory`] object store in the given runtime environment and returns a
/// log store backed by it. The same object store must be used both when writing the delta data
/// files and when scanning them (delta scans resolve `memory:///` through the session's object
/// store registry), otherwise the written files are not found during querying.
fn in_memory_delta_log_store(runtime_env: &RuntimeEnv) -> anyhow::Result<LogStoreRef> {
    let memory_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let registry = &runtime_env.object_store_registry;
    let url = url::Url::parse("memory:///").unwrap();
    registry.register_store(&url, Arc::clone(&memory_store));
    let log_store = logstore_with(
        memory_store,
        &url,
        StorageConfig::default().with_io_runtime(IORuntime::RT(Handle::current())),
    )?;
    Ok(log_store)
}

/// Creates the [`Store`] using an in-memory [`DeltaQuadsStorage`](rdf_fusion::storage::delta::DeltaQuadsStorage)
/// with the given `encoding`.
pub fn delta_quads_store_factory(encoding: QuadStorageEncodingName) -> StoreFactory {
    Arc::new(move |mut store_config| {
        Box::pin(async move {
            let log_store = in_memory_delta_log_store(&store_config.runtime_env)?;

            let delta_storage = DeltaQuadsStorageBuilder::new()
                .with_encoding(encoding)
                .with_log_store(log_store)
                .build()
                .await?;

            let store = take(&mut store_config.builder)
                .unwrap_or_default()
                .with_storage(Arc::new(delta_storage))
                .with_runtime_env(Some(Arc::clone(&store_config.runtime_env)))
                .with_single_partition_session_config()
                .try_into()?;
            load_test_graphs(&store, store_config).await?;

            Ok(store)
        })
    })
}

/// Creates the [`Store`] using the [`MemoryQuadStorage`](rdf_fusion::storage::memory::MemoryQuadStorage).
pub fn memory_store_factory() -> StoreFactory {
    Arc::new(|mut store_config| {
        Box::pin(async move {
            let store = take(&mut store_config.builder)
                .unwrap_or_default()
                .in_memory()
                .with_runtime_env(Some(Arc::clone(&store_config.runtime_env)))
                .with_single_partition_session_config()
                .try_into()?;
            load_test_graphs(&store, store_config).await?;

            Ok(store)
        })
    })
}

/// Loads the default and named graphs of `config` into `store`.
async fn load_test_graphs(store: &Store, config: StoreConfig) -> anyhow::Result<()> {
    let utils = W3CTestUtils::new(W3CTestRuntime::new(config.runtime_env));
    for (name, source) in config.default_graphs {
        utils
            .load_to_store_from_source(&source, store, name)
            .await?;
    }
    for (name, source) in config.named_graphs {
        utils
            .load_to_store_from_source(&source, store, name)
            .await?;
    }
    Ok(())
}

/// Creates the [`Store`] using the data dump storage.
pub fn parquet_store_factory(encoding: QuadStorageEncodingName) -> StoreFactory {
    Arc::new(move |mut store_config| {
        Box::pin(async move {
            let output_url = url::Url::parse("memory:///dataset.parquet").unwrap();

            let context = take(&mut store_config.builder)
                .unwrap_or_default()
                .in_memory()
                .with_runtime_env(Some(Arc::clone(&store_config.runtime_env)))
                .with_single_partition_session_config()
                .build()
                .unwrap();

            let loader = RdfParquetLoader::try_new(
                context.session_context().clone(),
                context.create_view(),
                encoding,
                Vec::new(),
            )
            .unwrap();
            let mut inputs = Vec::new();
            for (name, source) in store_config.default_graphs {
                inputs.push(RdfInput::new_with_format(source.url, name, source.format));
            }
            for (name, source) in store_config.named_graphs {
                inputs.push(RdfInput::new_with_format(source.url, name, source.format));
            }

            loader.load_many(inputs, output_url.clone()).await.unwrap();

            let state = context.session_context().state();
            let storage = ParquetQuadStorage::builder(output_url)
                .with_encoding(encoding)
                .build(&state)
                .await
                .unwrap();

            let context = RdfFusionContextBuilder::new()
                .with_storage(Arc::new(storage))
                .with_runtime_env(Some(store_config.runtime_env))
                .with_single_partition_session_config()
                .build()
                .unwrap();

            Ok(Store::new(context))
        })
    })
}

/// A function that registers extensions in a [`RdfFusionContextBuilder`].
pub type ConfigureBuilder = dyn Fn(RdfFusionContextBuilder) -> RdfFusionContextBuilder;

/// Creates stores with all storages and encodings that contain the given TriG `data`.
///
/// `configure` is applied to the [`RdfFusionContextBuilder`] of each store. In contrast to the
/// [`StoreFactory`]s, this includes the final store of the Parquet storage. The result contains a
/// name for each store.
pub async fn create_all_stores(
    data: &str,
    configure: &ConfigureBuilder,
) -> anyhow::Result<Vec<(String, Store)>> {
    let load = async |store: &Store| {
        let options = RdfFileScanOptions::with_format(RdfFormat::TriG);
        store
            .load_from_reader(Cursor::new(data.to_owned()), options)
            .await
    };

    let store: Store = configure(RdfFusionContextBuilder::default())
        .in_memory()
        .try_into()?;
    load(&store).await?;
    let mut stores = vec![("memory".to_owned(), store)];

    for encoding in [
        QuadStorageEncodingName::PlainTerm,
        QuadStorageEncodingName::String,
        QuadStorageEncodingName::ObjectId,
    ] {
        let runtime_env = Arc::new(RuntimeEnv::default());
        let storage = DeltaQuadsStorageBuilder::new()
            .with_encoding(encoding)
            .with_log_store(in_memory_delta_log_store(&runtime_env)?)
            .build()
            .await?;
        let store: Store = configure(RdfFusionContextBuilder::default())
            .with_storage(Arc::new(storage))
            .with_runtime_env(Some(runtime_env))
            .try_into()?;
        load(&store).await?;
        stores.push((format!("delta-{encoding}"), store));
    }

    // The Parquet storage does not support object ids.
    for encoding in [
        QuadStorageEncodingName::PlainTerm,
        QuadStorageEncodingName::String,
    ] {
        let runtime_env = Arc::new(RuntimeEnv::default());
        let object_store = Arc::new(InMemory::new());
        object_store
            .put(&"data.trig".into(), data.to_owned().into())
            .await?;
        runtime_env
            .object_store_registry
            .register_store(&url::Url::parse("memory:///")?, object_store);

        let context = RdfFusionContextBuilder::default()
            .with_runtime_env(Some(Arc::clone(&runtime_env)))
            .build()?;
        let output_url = url::Url::parse("memory:///dataset.parquet")?;
        let input = RdfInput::try_new(
            url::Url::parse("memory:///data.trig")?,
            GraphName::DefaultGraph,
        )?;
        RdfParquetLoader::try_new(
            context.session_context().clone(),
            context.create_view(),
            encoding,
            Vec::new(),
        )?
        .load_many(vec![input], output_url.clone())
        .await?;
        let storage = ParquetQuadStorage::builder(output_url)
            .with_encoding(encoding)
            .build(&context.session_context().state())
            .await?;
        let store: Store = configure(RdfFusionContextBuilder::default())
            .with_storage(Arc::new(storage))
            .with_runtime_env(Some(runtime_env))
            .try_into()?;
        stores.push((format!("parquet-{encoding}"), store));
    }

    Ok(stores)
}
