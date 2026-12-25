//! Registers most use cases, such that the tests can run with a library that was built with another
//! compiler and other versions of the dependencies.

use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_usecases as usecases;
use std::sync::Arc;

fn register(
    registrar: &mut Registrar,
    services: Arc<dyn HostServices>,
) -> rdf_fusion_ext_sdk::Result<()> {
    for register in [
        usecases::functions::register,
        usecases::geo::register,
        usecases::property_table::register,
        usecases::geometry_index::register,
        usecases::search::register,
        usecases::view::register,
        usecases::parquet_storage::register,
        usecases::hdt::register,
        usecases::object_store::register,
        usecases::cypher::register,
    ] {
        register(registrar, Arc::clone(&services))?;
    }
    Ok(())
}

rdf_fusion_ext_sdk::export_extension!("outside", register);
