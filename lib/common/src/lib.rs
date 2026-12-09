#![doc(test(attr(deny(warnings))))]
#![doc(
    html_favicon_url = "https://codeberg.org/tschwarzinger/rdf-fusion/raw/branch/main/misc/logo/logo-thumbnail.png"
)]
#![doc(
    html_logo_url = "https://codeberg.org/tschwarzinger/rdf-fusion/raw/branch/main/misc/logo/logo.png"
)]

//! This crate contains the RDF Fusion common components, including the data model (terms, quads, and RDF graphs)
//! as well as the hierarchical configuration system.
//! Note that the data representation based on Arrow arrays is *not* part of this crate.
//!
//! Large portions of the available types are re-exported from [Oxigraph](https://github.com/oxigraph/oxigraph).

mod active_graph;
mod blank_node_mode;
pub mod config;
mod error;
mod input;
mod measure_poll;
mod quad_component;
mod quad_pattern;
pub mod quads;
mod query_parameter;
mod rdf;
mod sort_order;
pub mod sparql;
mod typed_value;
mod url;
pub mod vocab;
mod xsd;

pub use active_graph::{ActiveGraph, EnumeratedActiveGraph};
pub use blank_node_mode::BlankNodeMatchingMode;
pub use error::*;
pub use input::*;
pub use measure_poll::MeasurePoll;
pub use quad_component::*;
pub use quad_pattern::{QuadPattern, blank_node_column_name, is_blank_node_column_name};
pub use query_parameter::{MaybePlaceholder, QueryParameter};
pub use rdf::*;
pub use sort_order::*;
pub use typed_value::*;
pub use url::*;
pub use xsd::*;

// Re-export some oxrdf types.
pub use crate::rdf::RdfDumpFormat;
pub use crate::sparql::{
    GroundTerm, NamedNodePattern, PropertyPathExpression, TermPattern, TriplePattern,
};
pub use oxiri::Iri;
pub use oxrdf::{
    BlankNode, BlankNodeRef, Dataset, Graph, GraphName, GraphNameRef, IriParseError,
    Literal, LiteralRef, NamedNode, NamedNodeRef, NamedOrBlankNode, NamedOrBlankNodeRef,
    Quad, QuadRef, Term, TermParseError, TermRef, Triple, TripleRef, Variable,
    VariableNameParseError, VariableRef, dataset,
};
pub use oxrdfio::RdfFormat;

use datafusion::arrow::error::ArrowError;

pub type AResult<T> = Result<T, ArrowError>;
pub type DFResult<T> = datafusion::error::Result<T>;
