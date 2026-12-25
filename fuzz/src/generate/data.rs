//! The vocabulary of the generated datasets and queries.
//!
//! The vocabulary is deliberately tiny, such that random patterns match random data.

use crate::extension::{Extensions, Kind};
use crate::rng::Rng;
use oxigraph::model::{
    BlankNode, GraphName, NamedNode, NamedOrBlankNode, Quad, Term, vocab::xsd,
};
use oxrdfio::{RdfFormat, RdfParser};
use std::str::FromStr;

/// The namespace of all generated IRIs.
pub const NAMESPACE: &str = "http://example.org/";

/// The prologue of all generated queries and updates.
pub const PROLOGUE: &str =
    "PREFIX : <http://example.org/>\nPREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n";

/// The IRIs for subjects and objects. The numeric names match the vocabulary of `sparql-smith`.
pub const RESOURCES: &[&str] = &["a", "b", "c", "1", "2", "3"];
/// The IRIs for predicates.
pub const PREDICATES: &[&str] = &["p", "q", "r", "2", "4"];
/// The IRIs for graph names.
pub const GRAPHS: &[&str] = &["g1", "g2", "1", "2"];

const NUMBERS: &[&str] = &[
    "\"0\"^^xsd:integer",
    "\"1\"^^xsd:integer",
    "\"2\"^^xsd:integer",
    "\"-1\"^^xsd:integer",
    "\"10\"^^xsd:integer",
    "\"007\"^^xsd:integer",
    "\"+1\"^^xsd:integer",
    "\"9223372036854775807\"^^xsd:integer",
    "\"-9223372036854775808\"^^xsd:integer",
    "\"1.0\"^^xsd:decimal",
    "\"0.0\"^^xsd:decimal",
    "\"1.5\"^^xsd:decimal",
    "\"-2.5\"^^xsd:decimal",
    "\"0.333333333333333333\"^^xsd:decimal",
    "\"100000000000000000000\"^^xsd:decimal",
    "\"1\"^^xsd:double",
    "\"1.0E0\"^^xsd:double",
    "\"-0.0\"^^xsd:double",
    "\"0\"^^xsd:double",
    "\"2.5\"^^xsd:double",
    "\"1.0E300\"^^xsd:double",
    "\"NaN\"^^xsd:double",
    "\"INF\"^^xsd:double",
    "\"-INF\"^^xsd:double",
    "\"1\"^^xsd:float",
    "\"0.1\"^^xsd:float",
    "\"NaN\"^^xsd:float",
    "\"16777217\"^^xsd:float",
    "\"1\"^^xsd:int",
    "\"2147483647\"^^xsd:int",
    "\"1\"^^xsd:byte",
    "\"1\"^^xsd:unsignedInt",
    "\"2\"^^xsd:nonNegativeInteger",
];

const INVALID: &[&str] = &[
    "\"abc\"^^xsd:integer",
    "\"\"^^xsd:integer",
    "\"1.5\"^^xsd:integer",
    "\"99999999999999999999\"^^xsd:integer",
    "\"300\"^^xsd:byte",
    "\"-1\"^^xsd:nonNegativeInteger",
    "\"1e0\"^^xsd:decimal",
    "\"x\"^^xsd:double",
    "\"maybe\"^^xsd:boolean",
    "\"TRUE\"^^xsd:boolean",
    "\"2020-13-01T00:00:00Z\"^^xsd:dateTime",
    "\"2021-02-29T00:00:00\"^^xsd:dateTime",
    "\"yesterday\"^^xsd:date",
    "\"99999999999999999999-01-01\"^^xsd:date",
    "\"99999999999999999999\"^^xsd:gYear",
];

const BOOLEANS: &[&str] = &[
    "\"true\"^^xsd:boolean",
    "\"false\"^^xsd:boolean",
    "\"1\"^^xsd:boolean",
    "\"0\"^^xsd:boolean",
];

const STRINGS: &[&str] = &[
    "\"\"",
    "\"a\"",
    "\"b\"",
    "\"abc\"",
    "\"A\"",
    "\"abcabc\"",
    "\"1\"",
    "\"true\"",
    "\"a b\"",
    "\"\\u00E4\\u00DF\"",
    "\"\\u65E5\\u672C\"",
    "\"\\U0001F600x\"",
    "\"e\\u0301\"",
    "\"q\\\"\\\\n\\n\"",
    "\"http://example.org/a\"",
    "\"a\"@en",
    "\"a\"@fr",
    "\"abc\"@en",
    "\"abc\"@en-us",
    "\"\"@en",
];

const DATE_TIMES: &[&str] = &[
    "\"2020-01-01T00:00:00Z\"^^xsd:dateTime",
    "\"2020-01-01T00:00:00\"^^xsd:dateTime",
    "\"2020-01-01T02:00:00+02:00\"^^xsd:dateTime",
    "\"2020-02-29T23:59:59.999Z\"^^xsd:dateTime",
    "\"2019-12-31T24:00:00Z\"^^xsd:dateTime",
    "\"-0044-03-15T12:30:00-05:30\"^^xsd:dateTime",
    "\"1970-01-01T00:00:00.5-14:00\"^^xsd:dateTime",
];

const OTHERS: &[&str] = &[
    "\"2020-01-01\"^^xsd:date",
    "\"2020-01-01Z\"^^xsd:date",
    "\"2020-01-02+01:00\"^^xsd:date",
    "\"01:02:03\"^^xsd:time",
    "\"01:02:03Z\"^^xsd:time",
    "\"P1Y\"^^xsd:duration",
    "\"P12M\"^^xsd:yearMonthDuration",
    "\"PT24H\"^^xsd:dayTimeDuration",
    "\"P1D\"^^xsd:dayTimeDuration",
    "\"P1D\"^^xsd:duration",
    "\"PT2H\"^^xsd:dayTimeDuration",
    "\"-PT1.5S\"^^xsd:dayTimeDuration",
    "\"-P1Y1M\"^^xsd:yearMonthDuration",
    "\"P0M\"^^xsd:yearMonthDuration",
    "\"P1M\"^^xsd:duration",
    "\"P1Y2M3DT4H\"^^xsd:duration",
    "\"2020\"^^xsd:gYear",
    "\"2021\"^^xsd:gYear",
    "\"--02-29\"^^xsd:gMonthDay",
    "\"x\"^^<http://example.org/dt>",
    "\"\"^^<http://example.org/dt>",
];

/// Creates RDF terms from the vocabulary of the fuzzer.
#[derive(Debug, Clone)]
pub struct Vocabulary {
    custom: Vec<(Kind, String)>,
}

impl Vocabulary {
    /// Creates the vocabulary with the literals of the extensions.
    pub fn new(extensions: &Extensions) -> Self {
        Self {
            custom: extensions.literals(),
        }
    }

    /// Returns a random literal of the given kind in SPARQL syntax.
    pub fn literal(&self, rng: &mut Rng, kind: Kind) -> String {
        if let Kind::Custom(_) = kind {
            let literals = self
                .custom
                .iter()
                .filter(|(k, _)| *k == kind)
                .collect::<Vec<_>>();
            if !literals.is_empty() {
                return rng.pick(&literals).1.clone();
            }
        }
        if rng.chance(4) {
            return (*rng.pick(INVALID)).to_owned();
        }
        let literals = match kind {
            Kind::Boolean => BOOLEANS,
            Kind::Number => NUMBERS,
            Kind::String => STRINGS,
            Kind::DateTime => DATE_TIMES,
            Kind::Iri | Kind::Any | Kind::Custom(_) => {
                if !self.custom.is_empty() && rng.chance(20) {
                    return rng.pick(&self.custom).1.clone();
                }
                rng.weighted(&[
                    (4, NUMBERS),
                    (4, STRINGS),
                    (2, BOOLEANS),
                    (2, DATE_TIMES),
                    (2, OTHERS),
                    (1, INVALID),
                ])
            }
        };
        (*rng.pick(literals)).to_owned()
    }

    /// Returns a random object term.
    pub fn object(&self, rng: &mut Rng) -> Term {
        match rng.below(10) {
            0..=3 => iri(rng.pick(RESOURCES)).into(),
            4 => blank_node(rng).into(),
            _ => parse_term(&self.literal(rng, Kind::Any)),
        }
    }

    /// Returns a random quad.
    pub fn quad(&self, rng: &mut Rng) -> Quad {
        let subject: NamedOrBlankNode = if rng.chance(10) {
            blank_node(rng).into()
        } else {
            iri(rng.pick(RESOURCES)).into()
        };
        let graph = if rng.chance(60) {
            GraphName::DefaultGraph
        } else {
            iri(rng.pick(GRAPHS)).into()
        };
        Quad::new(subject, iri(rng.pick(PREDICATES)), self.object(rng), graph)
    }

    /// Returns a random dataset without duplicates.
    pub fn dataset(&self, rng: &mut Rng) -> Vec<Quad> {
        let len = rng.weighted(&[(1, 0), (4, 6), (6, 16), (2, 40)]);
        let mut result = Vec::new();
        for _ in 0..rng.between(len / 2, len) {
            let quad = self.quad(rng);
            if !result.contains(&quad) {
                result.push(quad);
            }
        }
        result
    }
}

/// Returns the IRI with the given local name.
pub fn iri(name: &str) -> NamedNode {
    NamedNode::new_unchecked(format!("{NAMESPACE}{name}"))
}

fn blank_node(rng: &mut Rng) -> BlankNode {
    BlankNode::new_unchecked(*rng.pick(&["x", "y", "z"]))
}

/// Parses a term in SPARQL syntax that may use the `xsd` prefix.
pub fn parse_term(term: &str) -> Term {
    let term = match term.rsplit_once("^^xsd:") {
        Some((value, datatype)) => format!(
            "{value}^^<{}{datatype}>",
            xsd::STRING.as_str().trim_end_matches("string")
        ),
        None => term.to_owned(),
    };
    Term::from_str(&term).expect("The vocabulary only contains valid terms")
}

/// Parses a single quad in N-Quads syntax.
pub fn parse_quad(line: &str) -> Quad {
    RdfParser::from_format(RdfFormat::NQuads)
        .for_slice(line.as_bytes())
        .next()
        .expect("The line contains a quad")
        .expect("The quad is valid")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_literals_are_valid_terms() {
        for literals in [NUMBERS, INVALID, BOOLEANS, STRINGS, DATE_TIMES, OTHERS] {
            for literal in literals {
                assert!(parse_term(literal).is_literal(), "{literal}");
            }
        }
    }
}
