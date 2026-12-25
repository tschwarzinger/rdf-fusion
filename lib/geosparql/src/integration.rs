use crate::family::GeometryFamily;
use crate::functions::geosparql_functions;
use crate::join::{GeoSparqlJoinPlanner, SpatialJoinExtraction};
use crate::options::GeoSparqlOptions;
use crate::topology::TopologicalPropertyExtraction;
use rdf_fusion_encoding::typed_family::TypedFamilyRef;
use rdf_fusion_execution::RdfFusionContextBuilder;
use sedona_common::SedonaOptions;
use sedona_query_planner::spatial_join_physical_planner::SpatialJoinExtensionPlanner;
use std::sync::Arc;

/// Adds GeoSPARQL support to an [`RdfFusionContextBuilder`].
pub trait GeoSparqlExt: Sized {
    /// Registers the geometry literals, the `geof:` functions, the topological properties, and the
    /// spatial joins.
    ///
    /// Topological properties can be disabled with [`GeoSparqlOptions`].
    /// Spatial joins are configured with [`SedonaOptions`], unless the session already has these
    /// options. They always use GEOS, like the functions. The options for the other libraries that
    /// SedonaDB supports are ignored.
    fn with_geosparql(self) -> Self;
}

impl GeoSparqlExt for RdfFusionContextBuilder {
    fn with_geosparql(self) -> Self {
        self.with_typed_families(vec![TypedFamilyRef::new::<GeometryFamily>()])
            .with_scalar_functions(geosparql_functions())
            .with_config_extension(SedonaOptions::default())
            .with_config_extension(GeoSparqlOptions::default())
            .with_bgp_extractions(vec![
                Arc::new(TopologicalPropertyExtraction),
                Arc::new(
                    SpatialJoinExtraction::try_new()
                        .expect("SedonaDB's version is fixed and tested"),
                ),
            ])
            .with_extension_planners(vec![Arc::new(SpatialJoinExtensionPlanner::new(
                vec![Arc::new(GeoSparqlJoinPlanner)],
            ))])
    }
}
