//! The IRIs of the GeoSPARQL vocabulary that are used by this crate.

/// The datatype of WKT literals.
pub const WKT_LITERAL: &str = "http://www.opengis.net/ont/geosparql#wktLiteral";

/// The namespace of the GeoSPARQL functions.
pub const GEOF: &str = "http://www.opengis.net/def/function/geosparql/";

/// The default CRS of WKT literals: WGS84 longitude and latitude (in this order).
pub const CRS84: &str = "http://www.opengis.net/def/crs/OGC/1.3/CRS84";

/// The prefix of the CRSs in the EPSG dataset.
pub const EPSG: &str = "http://www.opengis.net/def/crs/EPSG/0/";

/// WGS84 latitude and longitude (in this order).
pub const EPSG_4326: &str = "http://www.opengis.net/def/crs/EPSG/0/4326";
