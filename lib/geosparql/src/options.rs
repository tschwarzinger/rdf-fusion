//! The options of the GeoSPARQL extension.

use datafusion::common::config::ConfigExtension;
use datafusion::common::extensions_options;

extensions_options! {
    /// The options of the GeoSPARQL extension. See
    /// [`SedonaOptions`](sedona_common::SedonaOptions) for the options of spatial joins.
    pub struct GeoSparqlOptions {
        /// Whether topological properties (e.g., `?a geo:sfWithin ?b`) are computed from the geometries.
        /// Otherwise, they only match existing triples.
        pub query_rewriting: bool, default = true
    }
}

impl ConfigExtension for GeoSparqlOptions {
    const PREFIX: &'static str = "geosparql";
}
