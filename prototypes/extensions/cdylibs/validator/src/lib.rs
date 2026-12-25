//! A validator that is called before each commit.

use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use std::sync::Arc;

fn register(
    registrar: &mut Registrar,
    services: Arc<dyn HostServices>,
) -> rdf_fusion_ext_sdk::Result<()> {
    rdf_fusion_ext_usecases::validator::register(registrar, Arc::clone(&services))?;
    Ok(())
}

rdf_fusion_ext_sdk::export_extension!("validator", register);
