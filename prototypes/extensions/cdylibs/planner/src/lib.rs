//! A physical planner. It is separate, as it would otherwise plan the queries of all tests.

use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use std::sync::Arc;

fn register(
    registrar: &mut Registrar,
    services: Arc<dyn HostServices>,
) -> rdf_fusion_ext_sdk::Result<()> {
    rdf_fusion_ext_usecases::planner::register(registrar, Arc::clone(&services))?;
    Ok(())
}

rdf_fusion_ext_sdk::export_extension!("planner", register);
