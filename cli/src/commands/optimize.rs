use rdf_fusion::store::{OptimizeMode, Store};
use tracing::info;

/// Optimizes a store.
pub async fn optimize(store: Store, mode: OptimizeMode) -> anyhow::Result<()> {
    info!("Optimizing database ({mode:?}) ....");
    store.optimize_with_mode(mode).await?;
    info!("Database optimized.");
    Ok(())
}
