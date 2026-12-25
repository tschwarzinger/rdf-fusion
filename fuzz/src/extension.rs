//! Extension points of the fuzzer.
//!
//! The fuzzer only knows the literals and functions of SPARQL 1.1. A [`FuzzExtension`] adds the
//! literals and functions of an extension (e.g., GeoSPARQL). The generated data and queries then
//! mix them with everything else, and all oracles apply to them.

use oxigraph::model::{NamedNode, Term};
use rdf_fusion::execution::RdfFusionContextBuilder;
use std::fmt::Debug;
use std::sync::Arc;

/// The kind of value that an expression most likely evaluates to.
///
/// The generators use it to create mostly meaningful expressions. Without it, almost all random
/// expressions would evaluate to an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Boolean,
    Number,
    String,
    DateTime,
    Iri,
    /// Any RDF term.
    Any,
    /// A value that is specific to an extension (e.g., a geometry). The name must be unique.
    Custom(&'static str),
}

/// A function of an extension.
#[derive(Debug, Clone)]
pub struct FunctionSpec {
    /// The IRI of the function.
    pub iri: &'static str,
    /// The kinds of the arguments.
    pub arguments: Vec<Kind>,
    /// The kind of the result.
    pub result: Kind,
}

/// A custom function for Oxigraph. Returns [`None`] if the evaluation fails.
pub type ReferenceFunction = Arc<dyn Fn(&[Term]) -> Option<Term> + Send + Sync>;

/// Extends the fuzzer with additional literals and functions.
///
/// See `tests/extension.rs` for an example.
pub trait FuzzExtension: Debug + Send + Sync {
    /// The literals of the extension in N-Triples syntax. They are used in the data and in the
    /// queries.
    fn literals(&self) -> Vec<(Kind, String)> {
        Vec::new()
    }

    /// The functions that are used in the queries.
    fn functions(&self) -> Vec<FunctionSpec> {
        Vec::new()
    }

    /// Registers the extension in RDF Fusion.
    fn configure(&self, builder: RdfFusionContextBuilder) -> RdfFusionContextBuilder {
        builder
    }

    /// Reference implementations of the functions for Oxigraph.
    ///
    /// Queries that use a function without a reference implementation are only compared between
    /// the different configurations of RDF Fusion.
    fn reference_functions(&self) -> Vec<(NamedNode, ReferenceFunction)> {
        Vec::new()
    }
}

/// The extensions that are used in a run.
#[derive(Debug, Clone, Default)]
pub struct Extensions(pub Vec<Arc<dyn FuzzExtension>>);

impl Extensions {
    /// Returns the literals of all extensions.
    pub fn literals(&self) -> Vec<(Kind, String)> {
        self.0.iter().flat_map(|e| e.literals()).collect()
    }

    /// Returns the functions of all extensions.
    pub fn functions(&self) -> Vec<FunctionSpec> {
        self.0.iter().flat_map(|e| e.functions()).collect()
    }

    /// Returns the reference functions of all extensions.
    pub fn reference_functions(&self) -> Vec<(NamedNode, ReferenceFunction)> {
        self.0
            .iter()
            .flat_map(|e| e.reference_functions())
            .collect()
    }

    /// Registers all extensions in RDF Fusion.
    pub fn configure(&self, builder: RdfFusionContextBuilder) -> RdfFusionContextBuilder {
        self.0.iter().fold(builder, |b, e| e.configure(b))
    }

    /// Returns whether `query` uses a function that has no reference implementation.
    pub fn lacks_reference(&self, query: &str) -> bool {
        self.0.iter().any(|extension| {
            let references = extension.reference_functions();
            extension.functions().iter().any(|function| {
                query.contains(function.iri)
                    && !references
                        .iter()
                        .any(|(iri, _)| iri.as_str() == function.iri)
            })
        })
    }
}
