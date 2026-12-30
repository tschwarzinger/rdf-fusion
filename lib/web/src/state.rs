use rdf_fusion::store::Store;
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<Store>,
    pub read_only: bool,
    pub union_default_graph: bool,
}

impl AppState {
    /// Returns whether write operations are disabled, either because the server was configured as
    /// read-only or because the underlying storage is read-only.
    pub fn is_read_only(&self) -> bool {
        self.read_only || self.store.is_read_only()
    }
}
