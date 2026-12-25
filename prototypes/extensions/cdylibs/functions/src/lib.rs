//! Custom functions, aggregates, and a custom datatype.

use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use std::sync::Arc;

fn register(
    registrar: &mut Registrar,
    services: Arc<dyn HostServices>,
) -> rdf_fusion_ext_sdk::Result<()> {
    rdf_fusion_ext_usecases::functions::register(registrar, Arc::clone(&services))?;
    rdf_fusion_ext_usecases::geo::register(registrar, services)
}

rdf_fusion_ext_sdk::export_extension!("functions", register);
