//! Checks that rewriting a query does not change its results.
//!
//! In contrast to comparing the results with Oxigraph, this also finds bugs in functions of
//! extensions and bugs that both engines share.

use crate::case::{Minimize, Part, parse_quads, quad_lines, write_section};
use crate::engine::{EngineSpec, Storage};
use crate::extension::{Extensions, Kind};
use crate::failure::{Failure, FailureKind};
use crate::generate::data::{PROLOGUE, Vocabulary};
use crate::generate::query::QueryGenerator;
use crate::generate::text::{QueryTraits, tokenize};
use crate::oracle::{EvaluationError, query_rdf_fusion};
use crate::results::{Comparison, Results, Solutions};
use crate::rng::Rng;
use crate::targets::internal_error;
use crate::targets::query::{blank_nodes, engines_from_items, engines_to_items};
use rdf_fusion::store::Store;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};

/// A rule for creating equivalent queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Rule {
    /// `P FILTER(e)`, `P FILTER(!e)`, and the solutions for which `e` is an error partition the
    /// solutions of `P`. The parts are `P` and `e`.
    FilterPartition,
    /// The order of triple patterns is irrelevant. The parts are the triple patterns.
    ReorderTriples,
    /// Joins are commutative. The parts are two groups.
    SwapJoin,
    /// Unions are commutative. The parts are two groups.
    SwapUnion,
    /// Projecting all variables in a subquery does not change anything. The part is a group.
    Subquery,
    /// `COUNT(*)` returns the number of solutions. The part is a group.
    Count,
    /// `DISTINCT` returns every solution once. The part is a group.
    Distinct,
    /// `P` consists of the solutions with and without a match in `Q`. The parts are two groups.
    ExistsPartition,
    /// `FILTER(e)` keeps the solutions for which `BIND(e AS ?v)` has a true effective boolean
    /// value. The parts are a group and `e`.
    BindFilter,
    /// Every solution of `P` occurs in `P OPTIONAL { Q }`. The parts are two groups.
    Optional,
}

const RULES: &[Rule] = &[
    Rule::FilterPartition,
    Rule::FilterPartition,
    Rule::ReorderTriples,
    Rule::SwapJoin,
    Rule::SwapUnion,
    Rule::Subquery,
    Rule::Count,
    Rule::Distinct,
    Rule::ExistsPartition,
    Rule::BindFilter,
    Rule::Optional,
];

/// A rule with the parts of its queries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MetamorphicCase {
    /// The dataset in N-Quads.
    pub data: Vec<String>,
    pub rule: Rule,
    pub parts: Vec<String>,
    /// The engine. Contains at most one engine. Otherwise, the default engine is used.
    pub engines: Vec<EngineSpec>,
}

impl MetamorphicCase {
    /// Generates a case.
    pub fn generate(rng: &mut Rng, extensions: &Extensions) -> Self {
        let vocabulary = Vocabulary::new(extensions);
        let data = vocabulary.dataset(rng);
        let rule = *rng.pick(RULES);
        let mut generator = QueryGenerator::new(rng, &vocabulary, extensions);
        let parts = match rule {
            Rule::ReorderTriples => generator.triple_patterns(3).0,
            Rule::FilterPartition | Rule::BindFilter => {
                let group = generator.group(2);
                let expression = generator.expression(Kind::Boolean, 3, &group.variables);
                vec![group.text, expression]
            }
            Rule::SwapJoin | Rule::SwapUnion | Rule::ExistsPartition | Rule::Optional => {
                vec![generator.group(1).text, generator.group(1).text]
            }
            Rule::Subquery | Rule::Count | Rule::Distinct => {
                vec![generator.group(2).text]
            }
        };
        let mut engines = Vec::new();
        if rng.chance(30) {
            engines.push(EngineSpec::random(rng, Storage::ALL));
        }
        Self {
            data: quad_lines(&data),
            rule,
            parts,
            engines,
        }
    }

    /// Runs the case.
    pub async fn run(&self, extensions: &Extensions) -> Result<(), Failure> {
        let quads = parse_quads(&self.data);
        // The parts are used as groups. Thus, a `LIMIT` is always part of a subquery.
        let traits = QueryTraits::new(&format!("{{ {} }}", self.parts.join(" ")));
        if traits.nondeterministic {
            return Ok(());
        }
        let engine = self
            .engines
            .first()
            .cloned()
            .unwrap_or_else(EngineSpec::memory);
        if quads.is_empty() && engine.storage.is_parquet() {
            // No files are written for an empty dataset. Opening this storage is an error.
            return Ok(());
        }
        let store = engine
            .create_store(&quads, extensions)
            .await
            .map_err(|e| internal_error("create store", format!("{e:#}")))?;
        let comparison = Comparison {
            blank_nodes: if engine.keeps_blank_nodes() {
                blank_nodes(&quads)
            } else {
                Default::default()
            },
            group_concat: traits.group_concat,
        };

        let (left, right) = match self.evaluate(&store).await {
            Ok(Some(results)) => results,
            // A rewritten query may be invalid (e.g., if both groups use the same label for a
            // blank node). The other targets check whether queries are rejected correctly.
            Ok(None)
            | Err(EvaluationError::Syntax(_) | EvaluationError::Unsupported(_)) => {
                return Ok(());
            }
            Err(EvaluationError::Internal(message)) => {
                return Err(internal_error("metamorphic", message));
            }
        };
        match comparison.difference(&Results::Solutions(left), &Results::Solutions(right))
        {
            Some(message) => Err(Failure::new(
                FailureKind::WrongResult,
                format!("{:?}", self.rule),
                message,
            )),
            None => Ok(()),
        }
    }

    /// Returns two results that must be equivalent.
    async fn evaluate(
        &self,
        store: &Store,
    ) -> Result<Option<(Solutions, Solutions)>, EvaluationError> {
        let select = async |group: String| {
            solutions(store, &format!("{PROLOGUE}SELECT * WHERE {{ {group} }}")).await
        };
        Ok(Some(match (self.rule, self.parts.as_slice()) {
            (Rule::FilterPartition, [group, expression]) => {
                let is_valid = format!("COALESCE(IF({expression}, true, true), false)");
                let mut parts = Vec::new();
                for condition in [
                    expression.clone(),
                    format!("!({expression})"),
                    format!("!{is_valid}"),
                ] {
                    parts.push(
                        select(format!("{{ {group} }} FILTER({condition})")).await?,
                    );
                }
                (select(format!("{{ {group} }}")).await?, concat(parts))
            }
            (Rule::BindFilter, [group, expression]) => (
                select(format!("{{ {group} }} FILTER({expression})")).await?,
                without_variable(
                    select(format!(
                        "{{ {group} }} BIND(({expression}) AS ?bound) FILTER(?bound)"
                    ))
                    .await?,
                    "bound",
                ),
            ),
            (Rule::ExistsPartition, [group, other]) => (
                select(format!("{{ {group} }}")).await?,
                concat(vec![
                    select(format!("{{ {group} }} FILTER EXISTS {{ {other} }}")).await?,
                    select(format!("{{ {group} }} FILTER NOT EXISTS {{ {other} }}"))
                        .await?,
                ]),
            ),
            (Rule::ReorderTriples, triples) => {
                let reversed = triples.iter().rev().cloned().collect::<Vec<_>>();
                (
                    select(triples.join(" . ")).await?,
                    select(reversed.join(" . ")).await?,
                )
            }
            (Rule::SwapJoin, [left, right]) => (
                select(format!("{{ {left} }} {{ {right} }}")).await?,
                select(format!("{{ {right} }} {{ {left} }}")).await?,
            ),
            (Rule::SwapUnion, [left, right]) => (
                select(format!("{{ {left} }} UNION {{ {right} }}")).await?,
                select(format!("{{ {right} }} UNION {{ {left} }}")).await?,
            ),
            (Rule::Subquery, [group]) => (
                select(format!("{{ {group} }}")).await?,
                select(format!("{{ SELECT * WHERE {{ {{ {group} }} }} }}")).await?,
            ),
            (Rule::Count, [group]) => {
                let expected = select(format!("{{ {group} }}")).await?.rows.len();
                let count = solutions(
                    store,
                    &format!(
                        "{PROLOGUE}SELECT (COUNT(*) AS ?count) WHERE {{ {{ {group} }} }}"
                    ),
                )
                .await?;
                let expected = oxigraph::model::Literal::from(expected as i64).into();
                (
                    Solutions {
                        variables: vec!["count".to_owned()],
                        rows: vec![vec![Some(expected)]],
                    },
                    count,
                )
            }
            (Rule::Distinct, [group]) => {
                let mut all = select(format!("{{ {group} }}")).await?;
                let mut rows = Vec::new();
                for row in all.rows {
                    if !rows.contains(&row) {
                        rows.push(row);
                    }
                }
                all.rows = rows;
                let distinct = solutions(
                    store,
                    &format!("{PROLOGUE}SELECT DISTINCT * WHERE {{ {{ {group} }} }}"),
                )
                .await?;
                (all, distinct)
            }
            (Rule::Optional, [group, other]) => {
                // Joining with the empty solution on the right side keeps all solutions.
                let joined = select(format!(
                    "{{ {group} }} OPTIONAL {{ {{ {other} }} FILTER(false) }}"
                ))
                .await?;
                let mut all = select(format!("{{ {group} }}")).await?;
                for variable in &joined.variables {
                    if !all.variables.contains(variable) {
                        all.variables.push(variable.clone());
                        all.rows.iter_mut().for_each(|row| row.push(None));
                    }
                }
                (all, joined)
            }
            _ => return Ok(None),
        }))
    }
}

async fn solutions(store: &Store, query: &str) -> Result<Solutions, EvaluationError> {
    match query_rdf_fusion(store, query).await? {
        Results::Solutions(solutions) => Ok(solutions),
        _ => Err(EvaluationError::Internal(
            "A SELECT query must return solutions".to_owned(),
        )),
    }
}

/// Concatenates solutions with the same variables.
fn concat(parts: Vec<Solutions>) -> Solutions {
    let mut parts = parts.into_iter();
    let mut result = parts.next().expect("There is at least one part");
    for part in parts {
        // The order of the variables of SELECT * is not defined.
        let columns = result
            .variables
            .iter()
            .map(|variable| part.variables.iter().position(|v| v == variable))
            .collect::<Option<Vec<_>>>()
            .expect("The parts have the same variables");
        let rows = part.rows.into_iter();
        result.rows.extend(
            rows.map(|row| columns.iter().map(|column| row[*column].clone()).collect()),
        );
    }
    result
}

fn without_variable(mut solutions: Solutions, variable: &str) -> Solutions {
    if let Some(i) = solutions.variables.iter().position(|v| v == variable) {
        solutions.variables.remove(i);
        for row in &mut solutions.rows {
            row.remove(i);
        }
    }
    solutions
}

impl Minimize for MetamorphicCase {
    fn parts(&self) -> Vec<Part> {
        let mut result = vec![
            Part::Items(engines_to_items(&self.engines)),
            Part::Items(self.data.clone()),
        ];
        result.extend(self.parts.iter().cloned().map(Part::Sparql));
        result
    }

    fn with_part(&self, index: usize, part: Part) -> Option<Self> {
        let mut result = self.clone();
        match (index, part) {
            (0, Part::Items(engines)) => result.engines = engines_from_items(&engines)?,
            (1, Part::Items(data)) => result.data = data,
            (_, Part::Sparql(text)) => {
                // Otherwise, the part could close the group in which it is placed.
                let mut depth = 0;
                for token in tokenize(&text) {
                    match token.as_str() {
                        "(" | "{" | "[" => depth += 1,
                        ")" | "}" | "]" => depth -= 1,
                        _ => {}
                    }
                    if depth < 0 {
                        return None;
                    }
                }
                if depth != 0 {
                    return None;
                }
                *result.parts.get_mut(index - 2)? = text;
            }
            _ => return None,
        }
        Some(result)
    }
}

impl Display for MetamorphicCase {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_section(f, "Data", &self.data)?;
        writeln!(f, "Rule: {:?}", self.rule)?;
        write_section(f, "Parts", &self.parts)?;
        write_section(f, "Engines", &self.engines)
    }
}
