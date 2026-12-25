//! Compares the results of queries with Oxigraph and between the configurations of RDF Fusion.

use crate::case::{Minimize, Part, parse_quads, quad_lines, write_section};
use crate::engine::{EngineSpec, Storage};
use crate::extension::Extensions;
use crate::failure::{Failure, FailureKind};
use crate::generate::data::Vocabulary;
use crate::generate::text::QueryTraits;
use crate::oracle::{
    EvaluationError, Oxigraph, is_reference_exact, query_rdf_fusion,
    results_stored_by_oxigraph, use_canonical_literals,
};
use crate::results::{Comparison, Results, order_violation};
use crate::rng::Rng;
use crate::targets::{evaluation_failure, generate_query, internal_error};
use oxigraph::model::{NamedOrBlankNode, Quad, Term};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt::{Display, Formatter};

/// A query over a small dataset.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryCase {
    /// The dataset in N-Quads.
    pub data: Vec<String>,
    pub query: String,
    /// The engines in addition to the in-memory storage with the default configuration.
    pub engines: Vec<EngineSpec>,
}

impl QueryCase {
    /// Generates a case.
    pub fn generate(rng: &mut Rng, extensions: &Extensions) -> Self {
        let data = Vocabulary::new(extensions).dataset(rng);
        let mut data = quad_lines(&data);
        let mut query = generate_query(rng, extensions);
        if rng.chance(60) {
            data = data
                .iter()
                .map(|line| use_canonical_literals(line))
                .collect();
            data.sort();
            data.dedup();
            query = use_canonical_literals(&query);
        }
        let mut engines = Vec::new();
        for _ in 0..rng.weighted(&[(4, 0), (5, 1), (1, 3)]) {
            engines.push(EngineSpec::random(rng, Storage::ALL));
        }
        Self {
            data,
            query,
            engines,
        }
    }

    /// Runs the case.
    pub async fn run(&self, extensions: &Extensions) -> Result<(), Failure> {
        let quads = parse_quads(&self.data);
        let traits = QueryTraits::new(&self.query);
        let comparison = Comparison {
            blank_nodes: blank_nodes(&quads),
            group_concat: traits.group_concat,
        };
        let comparison_without_labels = Comparison {
            blank_nodes: HashSet::new(),
            ..comparison.clone()
        };

        let oxigraph = Oxigraph::new(&quads, extensions)
            .map_err(|e| internal_error("oxigraph", e))?;
        let expected = if extensions.lacks_reference(&self.query) {
            None
        } else {
            Some(oxigraph.query(&self.query))
        };

        let memory = EngineSpec::memory();
        let store = memory
            .create_store(&quads, extensions)
            .await
            .map_err(|e| internal_error("create store", format!("{e:#}")))?;
        let actual = query_rdf_fusion(&store, &self.query).await;
        self.check_errors(expected.as_ref(), &actual)?;
        let Ok(actual) = actual else {
            return Ok(());
        };
        if let Some(message) = order_violation(&traits, &actual) {
            return Err(wrong_result("order", message));
        }

        if let Some(slice) = traits.slice
            && !traits.nondeterministic
        {
            let all = query_rdf_fusion(&store, &traits.without_slice)
                .await
                .map_err(|e| internal_error("without slice", format!("{e:?}")))?;
            if let Some(message) = comparison.slice_difference(&all, &actual, slice) {
                return Err(wrong_result("slice", message));
            }
        }

        // The results of a query with a `LIMIT` are not unique.
        let is_comparable = !traits.nondeterministic && traits.slice.is_none();
        if is_comparable
            && let Some(Ok(expected)) = &expected
            && is_reference_exact(&self.data, &self.query)
            && let Some(message) = comparison.difference(
                &results_stored_by_oxigraph(expected),
                &results_stored_by_oxigraph(&actual),
            )
        {
            return Err(wrong_result("oxigraph", message));
        }

        for engine in &self.engines {
            if quads.is_empty() && engine.storage.is_parquet() {
                // No files are written for an empty dataset. Opening this storage is an error.
                continue;
            }
            let store = engine.create_store(&quads, extensions).await.map_err(|e| {
                internal_error("create store", format!("{engine}: {e:#}"))
            })?;
            let other = match query_rdf_fusion(&store, &self.query).await {
                Ok(results) => results,
                Err(EvaluationError::Unsupported(_)) => continue,
                Err(error) => {
                    return Err(internal_error(
                        "engine",
                        format!("{error:?} ({engine})"),
                    ));
                }
            };
            if let Some(message) = order_violation(&traits, &other) {
                return Err(wrong_result("order", format!("{message} ({engine})")));
            }
            let comparison = if engine.keeps_blank_nodes() {
                &comparison
            } else {
                &comparison_without_labels
            };
            if is_comparable && let Some(message) = comparison.difference(&actual, &other)
            {
                return Err(wrong_result(&format!("engine: {engine}"), message));
            }
            if !traits.nondeterministic
                && let (Results::Solutions(actual), Results::Solutions(other)) =
                    (&actual, &other)
                && actual.rows.len() != other.rows.len()
            {
                return Err(wrong_result(
                    &format!("engine: {engine}"),
                    "the number of solutions differs".to_owned(),
                ));
            }
        }
        Ok(())
    }

    fn check_errors(
        &self,
        expected: Option<&Result<Results, EvaluationError>>,
        actual: &Result<Results, EvaluationError>,
    ) -> Result<(), Failure> {
        match (expected, actual) {
            (Some(Err(EvaluationError::Syntax(error))), Ok(_)) => Err(Failure::new(
                FailureKind::Acceptance,
                "invalid",
                format!("accepted an invalid query: {error}"),
            )),
            (Some(Err(EvaluationError::Syntax(_))), Err(EvaluationError::Syntax(_))) => {
                Ok(())
            }
            (_, Err(error)) => match evaluation_failure("memory", error) {
                Some(failure) => Err(failure),
                None => Ok(()),
            },
            _ => Ok(()),
        }
    }
}

fn wrong_result(check: &str, message: String) -> Failure {
    Failure::new(FailureKind::WrongResult, check, message)
}

/// Returns the labels of the blank nodes in the data.
pub fn blank_nodes(quads: &[Quad]) -> HashSet<String> {
    let mut result = HashSet::new();
    for quad in quads {
        if let NamedOrBlankNode::BlankNode(node) = &quad.subject {
            result.insert(node.as_str().to_owned());
        }
        if let Term::BlankNode(node) = &quad.object {
            result.insert(node.as_str().to_owned());
        }
    }
    result
}

impl Minimize for QueryCase {
    fn parts(&self) -> Vec<Part> {
        vec![
            Part::Items(engines_to_items(&self.engines)),
            Part::Items(self.data.clone()),
            Part::Sparql(self.query.clone()),
        ]
    }

    fn with_part(&self, index: usize, part: Part) -> Option<Self> {
        let mut result = self.clone();
        match (index, part) {
            (0, Part::Items(engines)) => result.engines = engines_from_items(&engines)?,
            (1, Part::Items(data)) => result.data = data,
            (2, Part::Sparql(query)) => result.query = query,
            _ => return None,
        }
        Some(result)
    }
}

/// Converts engines to items for the minimizer.
pub fn engines_to_items(engines: &[EngineSpec]) -> Vec<String> {
    engines
        .iter()
        .map(|engine| serde_json::to_string(engine).expect("Can be serialized"))
        .collect()
}

/// Converts items of the minimizer to engines.
pub fn engines_from_items(items: &[String]) -> Option<Vec<EngineSpec>> {
    items
        .iter()
        .map(|item| serde_json::from_str(item).ok())
        .collect()
}

impl Display for QueryCase {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_section(f, "Data", &self.data)?;
        write_section(f, "Query", self.query.lines())?;
        write_section(f, "Engines", &self.engines)
    }
}
