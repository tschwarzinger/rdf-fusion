//! Evaluates queries with RDF Fusion and Oxigraph.

use crate::extension::Extensions;
use crate::generate::data::iri;
use crate::results::{Results, Solutions};
use futures::StreamExt;
use oxigraph::model::{GraphName, Literal, NamedNode, Quad, Term};
use oxigraph::sparql::{QueryResults as OxigraphResults, SparqlEvaluator};
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryEvaluationError;
use rdf_fusion::store::Store;
use regex::{Captures, Regex};
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex, PoisonError};

/// An error of an evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvaluationError {
    /// The query is not valid.
    Syntax(String),
    /// The query uses a feature that is documented as not implemented.
    Unsupported(String),
    /// The evaluation failed. SPARQL queries cannot fail, so this is always a bug.
    Internal(String),
}

/// Evaluates a query with RDF Fusion.
pub async fn query_rdf_fusion(
    store: &Store,
    query: &str,
) -> Result<Results, EvaluationError> {
    evaluate_rdf_fusion(store, query)
        .await
        .map_err(|error| convert_error(&error))
}

/// Classifies an error of RDF Fusion.
pub fn convert_error(error: &QueryEvaluationError) -> EvaluationError {
    let message = error.to_string();
    match error {
        _ if message.contains("not implemented")
            || message.contains("not yet implemented")
            // RDF Fusion rejects these functions during the planning.
            || message.contains("Unknown function or aggregate")
            || message.contains("No function matches the given name")
            || message.contains("elements are not supported")
            || message.contains("operators are not supported") =>
        {
            EvaluationError::Unsupported(message)
        }
        QueryEvaluationError::NotImplemented(_) => EvaluationError::Unsupported(message),
        QueryEvaluationError::Parsing(_) => EvaluationError::Syntax(message),
        _ => EvaluationError::Internal(message),
    }
}

async fn evaluate_rdf_fusion(
    store: &Store,
    query: &str,
) -> Result<Results, QueryEvaluationError> {
    Ok(match store.query(query).await? {
        QueryResults::Solutions(mut solutions) => {
            let variables = solutions
                .variables()
                .iter()
                .map(|v| v.as_str().to_owned())
                .collect();
            let mut rows = Vec::new();
            while let Some(solution) = solutions.next().await {
                rows.push(solution?.values().to_vec());
            }
            Results::Solutions(Solutions { variables, rows })
        }
        QueryResults::Boolean(value) => Results::Boolean(value),
        QueryResults::Graph(mut triples) => {
            let mut rows = Vec::new();
            while let Some(triple) = triples.next().await {
                let triple = triple?;
                rows.push(triple_to_row(
                    triple.subject.into(),
                    triple.predicate.into(),
                    triple.object,
                ));
            }
            Results::Graph(graph(rows))
        }
    })
}

/// The reference implementation.
pub struct Oxigraph {
    store: oxigraph::store::Store,
    extensions: Extensions,
}

impl Oxigraph {
    /// Creates a store with the given quads.
    pub fn new(quads: &[Quad], extensions: &Extensions) -> anyhow::Result<Self> {
        let store = oxigraph::store::Store::new()?;
        store.extend(quads.iter().cloned())?;
        Ok(Self {
            store,
            extensions: extensions.clone(),
        })
    }

    fn evaluator(&self) -> SparqlEvaluator {
        self.extensions.reference_functions().into_iter().fold(
            SparqlEvaluator::new(),
            |evaluator, (name, function)| {
                evaluator.with_custom_function(name, move |arguments| function(arguments))
            },
        )
    }

    /// Evaluates a query.
    pub fn query(&self, query: &str) -> Result<Results, EvaluationError> {
        let internal =
            |e: &dyn std::error::Error| EvaluationError::Internal(e.to_string());
        let results = self
            .evaluator()
            .parse_query(query)
            .map_err(|e| EvaluationError::Syntax(e.to_string()))?
            .on_store(&self.store)
            .execute()
            .map_err(|e| internal(&e))?;
        Ok(match results {
            OxigraphResults::Solutions(solutions) => {
                let variables = solutions
                    .variables()
                    .iter()
                    .map(|v| v.as_str().to_owned())
                    .collect();
                let mut rows = Vec::new();
                for solution in solutions {
                    rows.push(solution.map_err(|e| internal(&e))?.values().to_vec());
                }
                Results::Solutions(Solutions { variables, rows })
            }
            OxigraphResults::Boolean(value) => Results::Boolean(value),
            OxigraphResults::Graph(triples) => {
                let mut rows = Vec::new();
                for triple in triples {
                    let triple = triple.map_err(|e| internal(&e))?;
                    rows.push(triple_to_row(
                        triple.subject.into(),
                        triple.predicate.into(),
                        triple.object,
                    ));
                }
                Results::Graph(graph(rows))
            }
        })
    }

    /// Executes an update.
    pub fn update(&self, update: &str) -> Result<(), EvaluationError> {
        self.evaluator()
            .parse_update(update)
            .map_err(|e| EvaluationError::Syntax(e.to_string()))?
            .on_store(&self.store)
            .execute()
            .map_err(|e| EvaluationError::Internal(e.to_string()))
    }

    /// Returns all quads.
    pub fn quads(&self) -> anyhow::Result<Vec<Quad>> {
        Ok(self.store.iter().collect::<Result<_, _>>()?)
    }
}

/// Returns the term that Oxigraph returns after storing `term`.
///
/// Oxigraph stores the values of literals and not their lexical forms. For example, it replaces
/// `"+1"^^xsd:integer` with `"1"^^xsd:integer`.
fn stored_by_oxigraph(term: &Term) -> Term {
    static TERMS: LazyLock<Mutex<HashMap<Term, Term>>> = LazyLock::new(Mutex::default);
    if !term.is_literal() {
        return term.clone();
    }
    let mut terms = TERMS.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(stored) = terms.get(term) {
        return stored.clone();
    }
    let store = oxigraph::store::Store::new().expect("Can create an in-memory store");
    let quad = Quad::new(iri("a"), iri("a"), term.clone(), GraphName::DefaultGraph);
    store.insert(&quad).expect("Can insert into memory");
    let quad = store.iter().next().expect("The store contains a quad");
    let stored = quad.expect("Can read from memory").object;
    terms.insert(term.clone(), stored.clone());
    stored
}

/// Replaces the terms of RDF Fusion with the ones that Oxigraph stores.
pub fn results_stored_by_oxigraph(results: &Results) -> Results {
    let convert = |solutions: &Solutions| Solutions {
        variables: solutions.variables.clone(),
        rows: solutions
            .rows
            .iter()
            .map(|row| {
                let convert = |term: &Option<Term>| term.as_ref().map(stored_by_oxigraph);
                row.iter().map(convert).collect()
            })
            .collect(),
    };
    match results {
        Results::Solutions(solutions) => Results::Solutions(convert(solutions)),
        Results::Boolean(value) => Results::Boolean(*value),
        Results::Graph(triples) => Results::Graph(convert(triples)),
    }
}

/// Matches literals with a datatype in SPARQL and N-Quads syntax.
static TYPED_LITERAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#""([^"\\\n]*)"\s*\^\^\s*(?:xsd:|<http://www\.w3\.org/2001/XMLSchema#)(\w+)>?"#,
    )
    .expect("The regex is valid")
});

fn typed_literal(value: &str, datatype: &str) -> Term {
    let datatype = format!("http://www.w3.org/2001/XMLSchema#{datatype}");
    Literal::new_typed_literal(value, NamedNode::new_unchecked(datatype)).into()
}

/// Replaces literals in `text` with the literals that Oxigraph stores.
pub fn use_canonical_literals(text: &str) -> String {
    TYPED_LITERAL
        .replace_all(text, |captures: &Captures<'_>| {
            stored_by_oxigraph(&typed_literal(&captures[1], &captures[2])).to_string()
        })
        .into_owned()
}

/// Returns whether Oxigraph can return the correct result for a query over `data`.
///
/// As Oxigraph does not store lexical forms, two different terms may become the same term. This
/// changes the results of joins, `DISTINCT`, etc.
pub fn is_reference_exact(data: &[String], query: &str) -> bool {
    static SHOWS_LEXICAL_FORM: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b(STR|DATATYPE|GROUP_CONCAT|SAMETERM|xsd:string|IRI|URI)\s*\(")
            .expect("The regex is valid")
    });
    static NUMBER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"[\s(,]([+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)\b")
            .expect("The regex is valid")
    });
    let mut originals = HashMap::new();
    let mut is_canonical = true;
    let mut is_injective = true;
    let typed_literals = data
        .iter()
        .map(String::as_str)
        .chain([query])
        .flat_map(|text| TYPED_LITERAL.captures_iter(text))
        .map(|captures| typed_literal(&captures[1], &captures[2]));
    let numbers = NUMBER.captures_iter(query).map(|captures| {
        let value = &captures[1];
        let datatype = match value {
            value if value.contains(['e', 'E']) => "double",
            value if value.contains('.') => "decimal",
            _ => "integer",
        };
        typed_literal(value, datatype)
    });
    for term in typed_literals.chain(numbers) {
        let stored = stored_by_oxigraph(&term);
        is_canonical &= term == stored;
        is_injective &= *originals.entry(stored).or_insert_with(|| term.clone()) == term;
    }
    is_canonical || (is_injective && !SHOWS_LEXICAL_FORM.is_match(query))
}

fn triple_to_row(subject: Term, predicate: Term, object: Term) -> Vec<Option<Term>> {
    vec![Some(subject), Some(predicate), Some(object)]
}

fn graph(rows: Vec<Vec<Option<Term>>>) -> Solutions {
    Solutions {
        variables: vec!["s".to_owned(), "p".to_owned(), "o".to_owned()],
        rows,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_is_not_exact_for_equal_numbers() {
        let data = [
            r#"<s> <p> "+1"^^<http://www.w3.org/2001/XMLSchema#integer> ."#.to_owned(),
        ];
        assert!(!is_reference_exact(&data, "SELECT ?s { ?s :p 1 }"));
        assert!(is_reference_exact(&data, "SELECT ?s { ?s :p 2 }"));
        assert!(!is_reference_exact(&[], "SELECT (1.0 = 1.00 AS ?x) { }"));
    }

    #[test]
    fn literals_are_canonicalized() {
        assert_eq!(
            use_canonical_literals(r#"("007"^^xsd:integer "a"^^xsd:integer "a" 007)"#),
            r#"("7"^^<http://www.w3.org/2001/XMLSchema#integer> "a"^^<http://www.w3.org/2001/XMLSchema#integer> "a" 007)"#
        );
    }

    #[test]
    fn reference_is_inexact_for_different_terms_with_the_same_value() {
        let data = [
            r#"<a> <b> "+1"^^<http://www.w3.org/2001/XMLSchema#integer> ."#.to_owned(),
        ];
        assert!(is_reference_exact(&data, "SELECT * { ?s ?p ?o }"));
        assert!(!is_reference_exact(
            &data,
            "SELECT (STR(?o) AS ?x) { ?s ?p ?o }"
        ));
        assert!(!is_reference_exact(
            &data,
            r#"SELECT * { ?s ?p "1"^^xsd:integer }"#
        ));
    }
}
