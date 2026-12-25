//! Storage layers, an object store, and an index in Parquet files.

use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use std::sync::Arc;

fn register(
    registrar: &mut Registrar,
    services: Arc<dyn HostServices>,
) -> rdf_fusion_ext_sdk::Result<()> {
    rdf_fusion_ext_usecases::parquet_storage::register(registrar, Arc::clone(&services))?;
    rdf_fusion_ext_usecases::hdt::register(registrar, Arc::clone(&services))?;
    rdf_fusion_ext_usecases::object_store::register(registrar, Arc::clone(&services))?;
    rdf_fusion_ext_usecases::ngram::register(registrar, Arc::clone(&services))?;
    Ok(())
}

rdf_fusion_ext_sdk::export_extension!("storage", register);
