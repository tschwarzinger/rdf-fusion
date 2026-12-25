//! Index tables, a materialized view, and search.

use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use std::sync::Arc;

fn register(
    registrar: &mut Registrar,
    services: Arc<dyn HostServices>,
) -> rdf_fusion_ext_sdk::Result<()> {
    rdf_fusion_ext_usecases::property_table::register(registrar, Arc::clone(&services))?;
    rdf_fusion_ext_usecases::geometry_index::register(registrar, Arc::clone(&services))?;
    rdf_fusion_ext_usecases::search::register(registrar, Arc::clone(&services))?;
    rdf_fusion_ext_usecases::view::register(registrar, Arc::clone(&services))?;
    Ok(())
}

rdf_fusion_ext_sdk::export_extension!("indexes", register);
