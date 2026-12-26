//! Generates SPARQL updates.

use crate::extension::{Extensions, Kind};
use crate::generate::data::{GRAPHS, PREDICATES, RESOURCES, Vocabulary};
use crate::generate::query::QueryGenerator;
use crate::rng::Rng;
use std::fmt::Write;

/// Generates a single valid operation without a prologue.
pub fn update_operation(rng: &mut Rng, extensions: &Extensions) -> String {
    let vocabulary = Vocabulary::new(extensions);
    match rng.below(20) {
        0..=6 => format!("INSERT DATA {{ {}}}", quad_data(rng, &vocabulary)),
        7..=9 => format!("DELETE DATA {{ {}}}", quad_data(rng, &vocabulary)),
        10 | 11 => format!("DELETE WHERE {{ {}}}", template(rng, &vocabulary, false)),
        12..=15 => modify(rng, &vocabulary, extensions),
        16 => {
            let silent = silent(rng);
            let operation = *rng.pick(&["CLEAR", "DROP"]);
            let graph = match rng.below(6) {
                0 => "DEFAULT".to_owned(),
                1 => "NAMED".to_owned(),
                2 => "ALL".to_owned(),
                _ => format!("GRAPH :{}", rng.pick(GRAPHS)),
            };
            format!("{operation} {silent}{graph}")
        }
        17 => format!("CREATE {}GRAPH :{}", silent(rng), rng.pick(GRAPHS)),
        _ => {
            let operation = *rng.pick(&["ADD", "COPY", "MOVE"]);
            let silent = silent(rng);
            let source = graph_or_default(rng);
            let destination = graph_or_default(rng);
            format!("{operation} {silent}{source} TO {destination}")
        }
    }
}

fn silent(rng: &mut Rng) -> &'static str {
    // Most graphs do not exist, which is an error without `SILENT`.
    if rng.chance(70) { "SILENT " } else { "" }
}

fn graph_or_default(rng: &mut Rng) -> String {
    if rng.chance(30) {
        "DEFAULT".to_owned()
    } else {
        format!(":{}", rng.pick(GRAPHS))
    }
}

fn quad_data(rng: &mut Rng, vocabulary: &Vocabulary) -> String {
    let mut result = String::new();
    for _ in 0..rng.between(1, 4) {
        let object = if rng.chance(50) {
            format!(":{}", rng.pick(RESOURCES))
        } else {
            vocabulary.literal(rng, Kind::Any)
        };
        let triple = format!(
            ":{} :{} {object}",
            rng.pick(RESOURCES),
            rng.pick(PREDICATES)
        );
        write_quad(rng, &mut result, &triple);
    }
    result
}

fn write_quad(rng: &mut Rng, result: &mut String, triple: &str) {
    let _ = if rng.chance(40) {
        write!(result, "GRAPH :{} {{ {triple} }} ", rng.pick(GRAPHS))
    } else {
        write!(result, "{triple} . ")
    };
}

/// Generates quad patterns.
fn template(rng: &mut Rng, vocabulary: &Vocabulary, blank_nodes: bool) -> String {
    let mut result = String::new();
    for _ in 0..rng.between(1, 2) {
        let term = |rng: &mut Rng, variables: &[&str], names: &[&str]| {
            if rng.chance(70) {
                (*rng.pick(variables)).to_owned()
            } else {
                format!(":{}", rng.pick(names))
            }
        };
        let subject = if blank_nodes && rng.chance(10) {
            "_:new".to_owned()
        } else {
            term(rng, &["?s", "?x", "?o"], RESOURCES)
        };
        let predicate = term(rng, &["?p"], PREDICATES);
        let object = if rng.chance(20) {
            vocabulary.literal(rng, Kind::Any)
        } else {
            term(rng, &["?o", "?x", "?s"], RESOURCES)
        };
        let triple = format!("{subject} {predicate} {object}");
        if rng.chance(20) {
            let _ = write!(result, "GRAPH ?g {{ {triple} }} ");
        } else {
            write_quad(rng, &mut result, &triple);
        }
    }
    result
}

fn modify(rng: &mut Rng, vocabulary: &Vocabulary, extensions: &Extensions) -> String {
    let mut result = String::new();
    if rng.chance(15) {
        let _ = write!(result, "WITH :{} ", rng.pick(GRAPHS));
    }
    let variant = rng.below(3);
    if variant != 0 {
        let _ = write!(result, "DELETE {{ {}}} ", template(rng, vocabulary, false));
    }
    if variant != 1 {
        let _ = write!(result, "INSERT {{ {}}} ", template(rng, vocabulary, true));
    }
    if rng.chance(15) {
        let named = if rng.chance(30) { "NAMED " } else { "" };
        let _ = write!(result, "USING {named}:{} ", rng.pick(GRAPHS));
    }
    let pattern = QueryGenerator::new(rng, vocabulary, extensions).group(1);
    let _ = write!(result, "WHERE {{ {}}}", pattern.text);
    result
}
