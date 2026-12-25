use crate::family::GeometryFamily;
use crate::functions::geosparql_functions;
use rdf_fusion_encoding::typed_family::TypedFamilyRef;
use rdf_fusion_execution::RdfFusionContextBuilder;

/// Adds GeoSPARQL support to an [`RdfFusionContextBuilder`].
pub trait GeoSparqlExt: Sized {
    /// Registers the geometry literals and the `geof:` functions.
    fn with_geosparql(self) -> Self;
}

impl GeoSparqlExt for RdfFusionContextBuilder {
    fn with_geosparql(self) -> Self {
        self.with_typed_families(vec![TypedFamilyRef::new::<GeometryFamily>()])
            .with_scalar_functions(geosparql_functions())
    }
}
