//! GeoSPARQL support for RDF Fusion.
//!
//! See the [README](https://codeberg.org/rdf-fusion/rdf-fusion/src/branch/main/lib/geosparql) for an overview.

pub mod crs;
pub mod family;
pub mod functions;
pub mod geometry;
pub mod gml;
pub mod join;
pub mod metric;
pub mod options;
pub mod relation;
pub mod sedona;
pub mod topology;
pub mod units;
pub mod vocab;

mod integration;

pub use integration::GeoSparqlExt;
