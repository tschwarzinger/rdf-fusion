//! The IRIs of the GeoSPARQL vocabulary that are used by this crate.

/// The datatype of WKT literals.
pub const WKT_LITERAL: &str = "http://www.opengis.net/ont/geosparql#wktLiteral";

/// The datatype of GML literals.
pub const GML_LITERAL: &str = "http://www.opengis.net/ont/geosparql#gmlLiteral";

/// The namespace of the GeoSPARQL ontology.
pub const GEO: &str = "http://www.opengis.net/ont/geosparql#";

/// The property that links a geometry to its WKT literal.
pub const AS_WKT: &str = "http://www.opengis.net/ont/geosparql#asWKT";

/// The property that links a geometry to its GML literal.
pub const AS_GML: &str = "http://www.opengis.net/ont/geosparql#asGML";

/// The property that links a feature to the geometry that is used for topological properties.
pub const HAS_DEFAULT_GEOMETRY: &str =
    "http://www.opengis.net/ont/geosparql#hasDefaultGeometry";

/// The namespace of the GeoSPARQL functions.
pub const GEOF: &str = "http://www.opengis.net/def/function/geosparql/";

/// The default CRS of WKT literals: WGS84 longitude and latitude (in this order).
pub const CRS84: &str = "http://www.opengis.net/def/crs/OGC/1.3/CRS84";

/// The prefix of the CRSs in the EPSG dataset.
pub const EPSG: &str = "http://www.opengis.net/def/crs/EPSG/0/";

/// WGS84 latitude and longitude (in this order).
pub const EPSG_4326: &str = "http://www.opengis.net/def/crs/EPSG/0/4326";
