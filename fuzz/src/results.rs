//! Comparison of query results.

use crate::generate::text::{QueryTraits, Slice};
use oxigraph::model::{Literal, Term, vocab::xsd};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::fmt::Write;

/// The solutions of a query.
#[derive(Debug, Clone, PartialEq)]
pub struct Solutions {
    pub variables: Vec<String>,
    pub rows: Vec<Vec<Option<Term>>>,
}

/// The results of a query.
#[derive(Debug, Clone, PartialEq)]
pub enum Results {
    Solutions(Solutions),
    Boolean(bool),
    /// The triples of a graph as solutions.
    Graph(Solutions),
}

/// Determines which differences between two results are legitimate.
#[derive(Debug, Clone, Default)]
pub struct Comparison {
    /// The labels of blank nodes that both sides know. All other blank nodes were created during
    /// the evaluation and have arbitrary labels.
    pub blank_nodes: HashSet<String>,
    /// `GROUP_CONCAT` does not define the order of the values.
    pub group_concat: bool,
}

impl Comparison {
    /// Returns a description of the differences or [`None`] if the results are equivalent.
    pub fn difference(&self, expected: &Results, actual: &Results) -> Option<String> {
        match (expected, actual) {
            (Results::Boolean(expected), Results::Boolean(actual)) => (expected
                != actual)
                .then(|| format!("expected {expected}, but got {actual}")),
            (Results::Solutions(expected), Results::Solutions(actual)) => {
                difference(&self.bag(expected), &self.bag(actual))
            }
            (Results::Graph(expected), Results::Graph(actual)) => {
                // A graph is a set. RDF Fusion may return a triple multiple times.
                let set = |solutions| {
                    let mut bag = self.bag(solutions);
                    bag.values_mut().for_each(|count| *count = 1);
                    bag
                };
                difference(&set(expected), &set(actual))
            }
            _ => Some("the query forms of the results differ".to_owned()),
        }
    }

    /// Checks that `sliced` is a valid result for the query with a `LIMIT` and an `OFFSET` if
    /// `all` contains all solutions.
    pub fn slice_difference(
        &self,
        all: &Results,
        sliced: &Results,
        slice: Slice,
    ) -> Option<String> {
        let (Results::Solutions(all), Results::Solutions(sliced)) = (all, sliced) else {
            return None;
        };
        let remaining = all.rows.len().saturating_sub(slice.offset);
        let expected = slice.limit.map_or(remaining, |limit| limit.min(remaining));
        if sliced.rows.len() != expected {
            return Some(format!(
                "expected {expected} solutions after applying {slice:?}, but got {}",
                sliced.rows.len()
            ));
        }
        let all = self.bag(all);
        self.bag(sliced)
            .into_iter()
            .find(|(row, count)| all.get(row).is_none_or(|c| c < count))
            .map(|(row, _)| {
                format!("the solution {row} is not part of the results without the slice")
            })
    }

    /// Returns the rows and how often they occur.
    fn bag(&self, solutions: &Solutions) -> BTreeMap<String, usize> {
        // The order of the variables is not defined for `SELECT *`.
        let mut columns = solutions.variables.iter().enumerate().collect::<Vec<_>>();
        columns.sort_by_key(|(_, variable)| *variable);

        let mut result = BTreeMap::new();
        for row in &solutions.rows {
            let mut text = String::new();
            for (i, variable) in &columns {
                if let Some(term) = &row[*i] {
                    let _ = write!(text, "?{variable}={} ", self.canonicalize(term));
                }
            }
            *result.entry(text).or_default() += 1;
        }
        result
    }

    fn canonicalize(&self, term: &Term) -> String {
        match term {
            Term::BlankNode(node) if !self.blank_nodes.contains(node.as_str()) => {
                "_:unknown".to_owned()
            }
            Term::Literal(literal) => {
                let value = canonical_value(literal);
                let value = if self.group_concat {
                    let mut characters = value.chars().collect::<Vec<_>>();
                    characters.sort_unstable();
                    characters.into_iter().collect()
                } else {
                    value
                };
                match literal.language() {
                    Some(language) => format!("{value:?}@{language}"),
                    None => format!("{value:?}^^{}", literal.datatype()),
                }
            }
            _ => term.to_string(),
        }
    }
}

/// Returns the lexical form of `literal` without the formatting differences of floating point
/// numbers and decimals.
fn canonical_value(literal: &Literal) -> String {
    let value = literal.value();
    let datatype = literal.datatype();
    if datatype == xsd::DOUBLE || datatype == xsd::FLOAT {
        // The sum of floating point numbers depends on the order of the additions.
        let digits = if datatype == xsd::DOUBLE { 11 } else { 4 };
        match value.parse::<f64>() {
            Ok(number) if number == 0.0 => return format!("{number}"),
            Ok(number) if number.is_finite() => return format!("{number:.digits$e}"),
            Ok(number) if number.is_infinite() && value.contains("INF") => {
                return value.replace('+', "");
            }
            _ => return value.to_owned(),
        }
    }
    if datatype == xsd::DECIMAL && value.contains('.') {
        let value = value.trim_end_matches('0').trim_end_matches('.');
        return if value.is_empty() || value == "-" {
            "0".to_owned()
        } else {
            value.to_owned()
        };
    }
    value.to_owned()
}

fn difference(
    expected: &BTreeMap<String, usize>,
    actual: &BTreeMap<String, usize>,
) -> Option<String> {
    let mut lines = Vec::new();
    for (row, count) in expected {
        let actual = actual.get(row).copied().unwrap_or(0);
        if actual < *count {
            lines.push(format!("missing {}x: {row}", count - actual));
        }
    }
    for (row, count) in actual {
        let expected = expected.get(row).copied().unwrap_or(0);
        if expected < *count {
            lines.push(format!("unexpected {}x: {row}", count - expected));
        }
    }
    if lines.is_empty() {
        return None;
    }
    let len = lines.len();
    lines.truncate(10);
    if len > lines.len() {
        lines.push(format!("... and {} more differences", len - lines.len()));
    }
    Some(lines.join("\n"))
}

/// Checks that the solutions are ordered by the leading plain variables of the `ORDER BY`.
pub fn order_violation(traits: &QueryTraits, results: &Results) -> Option<String> {
    let Results::Solutions(solutions) = results else {
        return None;
    };
    let mut keys = Vec::new();
    for (variable, ascending) in &traits.order_by {
        let Some(column) = solutions.variables.iter().position(|v| v == variable) else {
            break;
        };
        keys.push((column, *ascending));
    }
    for rows in solutions.rows.windows(2) {
        for (column, ascending) in &keys {
            let (left, right) = (&rows[0][*column], &rows[1][*column]);
            match compare_for_order_by(left.as_ref(), right.as_ref()) {
                Some(Ordering::Equal) if left == right => {}
                Some(Ordering::Less) if *ascending => break,
                Some(Ordering::Greater) if !*ascending => break,
                // Terms may be equal or incomparable. The engine can order them as it likes and
                // hence does not need to consider the next key.
                Some(Ordering::Equal) | None => break,
                Some(_) => {
                    let print = |term: &Option<Term>| {
                        term.as_ref()
                            .map_or_else(|| "unbound".to_owned(), ToString::to_string)
                    };
                    return Some(format!(
                        "{} and {} are in the wrong order",
                        print(left),
                        print(right)
                    ));
                }
            }
        }
    }
    None
}

/// Compares two terms as defined for
/// [`ORDER BY`](https://www.w3.org/TR/sparql11-query/#modOrderBy). Returns [`None`] if the order is
/// not defined.
fn compare_for_order_by(left: Option<&Term>, right: Option<&Term>) -> Option<Ordering> {
    let rank = |term: Option<&Term>| match term {
        None => 0,
        Some(Term::BlankNode(_)) => 1,
        Some(Term::NamedNode(_)) => 2,
        Some(_) => 3,
    };
    match (left, right) {
        (Some(Term::BlankNode(left)), Some(Term::BlankNode(right))) => {
            (left == right).then_some(Ordering::Equal)
        }
        (Some(Term::NamedNode(left)), Some(Term::NamedNode(right))) => {
            Some(left.as_str().cmp(right.as_str()))
        }
        (Some(Term::Literal(left)), Some(Term::Literal(right))) => {
            compare_literals(left, right)
        }
        _ if rank(left) == rank(right) => Some(Ordering::Equal),
        _ => Some(rank(left).cmp(&rank(right))),
    }
}

fn compare_literals(left: &Literal, right: &Literal) -> Option<Ordering> {
    if left == right {
        return Some(Ordering::Equal);
    }
    if left.datatype() == xsd::STRING && right.datatype() == xsd::STRING {
        return Some(left.value().cmp(right.value()));
    }
    let number = |literal: &Literal| {
        // Only consider valid numbers for which the comparison as doubles is exact.
        let datatype = literal.datatype();
        let is_valid = if datatype == xsd::INTEGER || datatype == xsd::INT {
            literal.value().parse::<i32>().is_ok()
        } else {
            datatype == xsd::DOUBLE
                || datatype == xsd::DECIMAL && !literal.value().contains(['e', 'E'])
        };
        is_valid
            .then(|| literal.value().parse::<f64>().ok())
            .flatten()
            .filter(|number| number.abs() < 1e15)
    };
    number(left)?.partial_cmp(&number(right)?)
}
