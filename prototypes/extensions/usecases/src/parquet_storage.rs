//! Use case 8 and phase 3: the Parquet storage of RDF Fusion as an extension.
//!
//! This allows comparing the same storage compiled in and loaded at runtime.

use async_trait::async_trait;
use datafusion::common::plan_datafusion_err;
use rdf_fusion_common::DFResult;
use rdf_fusion_common::config::RdfFusionSessionConfigExt;
use rdf_fusion_ext_sdk::context::{Environment, HostServices};
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::object::from_storage_error;
use rdf_fusion_ext_sdk::storage::StorageFactory;
use rdf_fusion_extensions::storage::QuadStorage;
use rdf_fusion_storage::memory::MemoryQuadStorage;
use rdf_fusion_storage_parquet::ParquetQuadStorage;
use std::sync::Arc;
use url::Url;

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    for (name, uses_host) in [("parquet", false), ("parquet-host-io", true)] {
        let factory = Arc::new(ParquetFactory { uses_host });
        registrar.storages.push((name.to_owned(), factory));
    }
    registrar
        .storages
        .push(("memory".to_owned(), Arc::new(MemoryFactory)));
    Ok(())
}

/// The storage in memory. In contrast to the Parquet storage, it supports transactions.
struct MemoryFactory;

#[async_trait]
impl StorageFactory for MemoryFactory {
    async fn create(&self, _: Environment, _: &str) -> DFResult<Arc<dyn QuadStorage>> {
        Ok(Arc::new(MemoryQuadStorage::new()))
    }
}

/// Opens the dataset at `<url>#<encoding>`.
struct ParquetFactory {
    /// Whether the files are read with the object store of the host. Otherwise, the storage uses
    /// its own object stores.
    uses_host: bool,
}

#[async_trait]
impl StorageFactory for ParquetFactory {
    async fn create(
        &self,
        environment: Environment,
        url: &str,
    ) -> DFResult<Arc<dyn QuadStorage>> {
        let (url, encoding) = url.split_once('#').unwrap_or((url, "string"));
        let url = Url::parse(url)
            .map_err(|error| plan_datafusion_err!("Invalid URL {url}: {error}"))?;
        let encoding = encoding
            .parse()
            .map_err(|_| plan_datafusion_err!("Unknown encoding {encoding}"))?;
        if self.uses_host {
            let store = environment.services.object_store(&url)?;
            environment.runtime_env.register_object_store(&url, store);
        }
        let options = environment.config.rdf_fusion_options_or_default();
        let storage = ParquetQuadStorage::builder(url)
            .with_encoding(encoding)
            .with_options(options.storage.parquet.clone())
            .build(&environment.session_state())
            .await
            .map_err(from_storage_error)?;
        Ok(Arc::new(storage))
    }
}
