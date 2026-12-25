use crate::family::GeometryFamily;
use crate::functions::geosparql_functions;
use crate::join::SpatialJoinExtraction;
use rdf_fusion_encoding::typed_family::TypedFamilyRef;
use rdf_fusion_execution::RdfFusionContextBuilder;
use sedona_common::SedonaOptions;
use sedona_common::option::SpatialLibrary;
use sedona_query_planner::spatial_join_physical_planner::SpatialJoinExtensionPlanner;
use sedona_spatial_join::physical_planner::DefaultSpatialJoinPhysicalPlanner;
use std::sync::Arc;

/// Adds GeoSPARQL support to an [`RdfFusionContextBuilder`].
pub trait GeoSparqlExt: Sized {
    /// Registers the geometry literals, the `geof:` functions, and the spatial joins.
    ///
    /// Spatial joins are configured with [`SedonaOptions`]. Unless the session already has these
    /// options, spatial joins use GEOS, which is also used by the functions. The other libraries
    /// that SedonaDB supports can have slightly different results.
    fn with_geosparql(self) -> Self;
}

impl GeoSparqlExt for RdfFusionContextBuilder {
    fn with_geosparql(self) -> Self {
        self.with_typed_families(vec![TypedFamilyRef::new::<GeometryFamily>()])
            .with_scalar_functions(geosparql_functions())
            .with_config_extension(sedona_options())
            .with_bgp_extractions(vec![Arc::new(
                SpatialJoinExtraction::try_new()
                    .expect("SedonaDB's version is fixed and tested"),
            )])
            .with_extension_planners(vec![Arc::new(SpatialJoinExtensionPlanner::new(
                vec![Arc::new(DefaultSpatialJoinPhysicalPlanner::new())],
            ))])
    }
}

fn sedona_options() -> SedonaOptions {
    let mut options = SedonaOptions::default();
    options.spatial_join.spatial_library = SpatialLibrary::Geos;
    options
}
