//! Fuzzes the SPARQL parser.

use crate::case::{Minimize, Part, write_section};
use crate::extension::Extensions;
use crate::failure::{Failure, FailureKind};
use crate::generate::data::PROLOGUE;
use crate::generate::smith;
use crate::generate::text::tokenize;
use crate::generate::update::update_operation;
use crate::rng::Rng;
use crate::targets::generate_query;
use rdf_fusion::store::Store;
use rdf_fusion_sparql_parser::ast::pretty_printable;
use rdf_fusion_sparql_parser::{ParserOptions, SparqlParser, parse_query, parse_update};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

/// Oxigraph's parser is recursive and overflows the stack for deeply nested inputs.
const MAX_REFERENCE_DEPTH: usize = 32;

/// Tokens for random token sequences and mutations.
const TOKENS: &[&str] = &[
    "SELECT",
    "CONSTRUCT",
    "ASK",
    "DESCRIBE",
    "WHERE",
    "FROM",
    "NAMED",
    "DISTINCT",
    "REDUCED",
    "AS",
    "GROUP",
    "BY",
    "HAVING",
    "ORDER",
    "ASC",
    "DESC",
    "LIMIT",
    "OFFSET",
    "VALUES",
    "UNDEF",
    "OPTIONAL",
    "MINUS",
    "UNION",
    "GRAPH",
    "SERVICE",
    "SILENT",
    "FILTER",
    "BIND",
    "EXISTS",
    "NOT",
    "IN",
    "PREFIX",
    "BASE",
    "INSERT",
    "DELETE",
    "DATA",
    "WITH",
    "USING",
    "CLEAR",
    "DROP",
    "ALL",
    "DEFAULT",
    "CREATE",
    "ADD",
    "COPY",
    "MOVE",
    "TO",
    "LOAD",
    "INTO",
    "COUNT",
    "SUM",
    "SAMPLE",
    "GROUP_CONCAT",
    "SEPARATOR",
    "STR",
    "CONCAT",
    "SUBSTR",
    "REGEX",
    "IF",
    "COALESCE",
    "BNODE",
    "a",
    "true",
    "false",
    "{",
    "}",
    "(",
    ")",
    "[",
    "]",
    ".",
    ",",
    ";",
    "=",
    "!=",
    "<",
    ">",
    "<=",
    ">=",
    "!",
    "&&",
    "||",
    "+",
    "-",
    "*",
    "/",
    "^",
    "^^",
    "|",
    "?",
    "?x",
    "$y",
    "_:b",
    ":",
    ":a",
    "a:b",
    "<http://example.org/a>",
    "<a>",
    "<>",
    "\"a\"",
    "'a'",
    "\"\"\"a\"\"\"",
    "\"a\"@en",
    "@en",
    "1",
    "-1",
    "1.5",
    ".5",
    "1.",
    "1e5",
    "1e",
    "\\u0041",
    "#",
    "\n",
    "\"",
    "'",
    "\\",
    "%",
    "é",
    "\u{1F600}",
    "\u{0}",
    "99999999999999999999",
];

/// A query or an update that may not be valid.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParserCase {
    pub text: String,
    pub update: bool,
}

impl ParserCase {
    /// Generates a case.
    pub fn generate(rng: &mut Rng, extensions: &Extensions) -> Self {
        let update = rng.chance(30);
        let text = match rng.below(20) {
            0 => arbitrary_text(rng),
            1..=3 => random_tokens(rng),
            4 => nested_text(rng, update),
            _ => {
                let mut text = valid_text(rng, extensions, update);
                if rng.chance(65) {
                    for _ in 0..rng.between(1, 3) {
                        text = mutate_text(rng, &text);
                    }
                }
                text
            }
        };
        Self { text, update }
    }

    /// Runs the case.
    #[allow(clippy::unused_async, reason = "All cases have the same interface")]
    pub async fn run(&self, _extensions: &Extensions) -> Result<(), Failure> {
        let text = self.text.as_str();
        let parsed = self.print_parsed(text);
        if let Ok(printed) = &parsed {
            // Rows with a wrong number of values are rejected after parsing.
            let is_printable = !matches!(
                self.plan(text),
                Err(error) if error.contains("row values defined here")
            );
            if is_printable {
                self.check_pretty_printing(printed)?;
            }
        }

        if nesting_depth(text) > MAX_REFERENCE_DEPTH {
            // Still converts the query to a plan.
            let _ = self.plan(text);
            return Ok(());
        }
        let is_supported =
            |error: &str| !error.contains("not implemented") && !exceeds_limits(error);
        match (self.reference(text), self.plan(text)) {
            (Ok(_), Err(error)) if is_supported(&error) => {
                return Err(Failure::new(
                    FailureKind::Acceptance,
                    "valid",
                    format!("rejected a valid input: {error}"),
                ));
            }
            (Err(error), Ok(())) => {
                return Err(Failure::new(
                    FailureKind::Acceptance,
                    "invalid",
                    format!("accepted an invalid input: {error}"),
                ));
            }
            _ => {}
        }
        Ok(())
    }

    /// Checks that the pretty-printed query is equivalent to the original one.
    fn check_pretty_printing(&self, printed: &str) -> Result<(), Failure> {
        let printed_again = self.print_parsed(printed);
        if matches!(&printed_again, Err(error) if exceeds_limits(error)) {
            // The printed text contains more parentheses than the original one.
            return Ok(());
        }
        let printed_again = printed_again.map_err(|error| {
            Failure::new(
                FailureKind::WrongResult,
                "pretty-print: syntax",
                format!("the pretty-printed text is not valid: {error}\n{printed}"),
            )
        })?;
        if printed_again != printed {
            return Err(Failure::new(
                FailureKind::WrongResult,
                "pretty-print: fixpoint",
                format!("printing again changes the text\n{printed}\n{printed_again}"),
            ));
        }
        if nesting_depth(printed).max(nesting_depth(&self.text)) > MAX_REFERENCE_DEPTH {
            return Ok(());
        }
        if let Ok(expected) = self.reference(&self.text) {
            let actual = self.reference(printed);
            if actual.as_ref() != Ok(&expected) {
                return Err(Failure::new(
                    FailureKind::WrongResult,
                    "pretty-print: semantics",
                    format!(
                        "the algebra changed\n{printed}\nexpected: {expected}\nactual: {}",
                        actual.unwrap_or_else(|e| e)
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Parses `text` and pretty-prints it.
    fn print_parsed(&self, text: &str) -> Result<String, String> {
        let registry = Arc::clone(STORE.context().create_view().functions());
        let mut parser = SparqlParser::new(text, registry);
        if self.update {
            parser
                .parse_update()
                .map(|ast| pretty_printable(&ast).to_string())
                .map_err(|e| e.to_string())
        } else {
            parser
                .parse_query()
                .map(|ast| pretty_printable(&ast).to_string())
                .map_err(|e| e.to_string())
        }
    }

    /// Parses `text` and converts it to a plan.
    fn plan(&self, text: &str) -> Result<(), String> {
        let context = STORE.context().create_view();
        let options = ParserOptions::builder().build();
        if self.update {
            parse_update(&context, text, &options)
                .map(drop)
                .map_err(|e| e.to_string())
        } else {
            parse_query(&context, text, &options)
                .map(drop)
                .map_err(|e| e.to_string())
        }
    }

    /// Returns the algebra of `text` according to Oxigraph.
    fn reference(&self, text: &str) -> Result<String, String> {
        let parser = spargebra::SparqlParser::new();
        let algebra = if self.update {
            format!(
                "{:?}",
                parser.parse_update(text).map_err(|e| e.to_string())?
            )
        } else {
            format!("{:?}", parser.parse_query(text).map_err(|e| e.to_string())?)
        };
        Ok(normalize_generated_names(&algebra))
    }
}

impl Minimize for ParserCase {
    fn parts(&self) -> Vec<Part> {
        vec![
            Part::Sparql(self.text.clone()),
            Part::Text(self.text.clone()),
        ]
    }

    fn with_part(&self, _index: usize, part: Part) -> Option<Self> {
        let (Part::Sparql(text) | Part::Text(text)) = part else {
            return None;
        };
        Some(Self {
            text,
            update: self.update,
        })
    }
}

impl Display for ParserCase {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let title = if self.update { "Update" } else { "Query" };
        write_section(f, title, self.text.lines())
    }
}

/// Returns whether the parser rejected an input because it is nested too deeply.
fn exceeds_limits(error: &str) -> bool {
    (error.contains("nested elements") || error.contains("consecutive operators"))
        && error.contains("are not supported")
}

/// Only used for its functions and for creating plans.
static STORE: LazyLock<Store> = LazyLock::new(Store::new_in_memory);

/// Replaces the random names of blank nodes and variables by numbers in the order of appearance.
fn normalize_generated_names(algebra: &str) -> String {
    static GENERATED: LazyLock<Regex> = LazyLock::new(|| {
        // The debug output of anonymous blank nodes contains the bytes of their random names.
        Regex::new(
            r"Anonymous \{ id: \[[^\]]*\], str: IdStr\(\[[^\]]*\]\) \}|[0-9a-f]{24,32}",
        )
        .expect("The regex is valid")
    });
    let mut names = Vec::new();
    GENERATED
        .replace_all(algebra, |captures: &regex::Captures<'_>| {
            let name = captures[0].to_owned();
            let position = names.iter().position(|n| *n == name);
            let position = position.unwrap_or_else(|| {
                names.push(name);
                names.len() - 1
            });
            format!("generated{position}")
        })
        .into_owned()
}

/// Returns the maximum number of open brackets and prefix operators.
fn nesting_depth(text: &str) -> usize {
    let mut depth = 0_usize;
    let mut operators = 0_usize;
    let mut max = 0;
    for token in tokenize(text) {
        match token.as_str() {
            "(" | "{" | "[" => depth += 1,
            ")" | "}" | "]" => depth = depth.saturating_sub(1),
            "!" | "-" | "+" | "^" | "/" | "|" | "||" | "&&" | "UNION" => operators += 1,
            _ => {}
        }
        max = max.max(depth);
    }
    max.max(operators / 4)
}

fn valid_text(rng: &mut Rng, extensions: &Extensions, update: bool) -> String {
    if !CORPUS.is_empty() && rng.chance(30) {
        let extension = if update { "ru" } else { "rq" };
        let files = CORPUS
            .iter()
            .filter(|path| path.extension().is_some_and(|e| e == extension))
            .collect::<Vec<_>>();
        #[allow(clippy::disallowed_methods, reason = "Small local files")]
        if !files.is_empty()
            && let Ok(text) = std::fs::read_to_string(rng.pick(&files))
        {
            return text;
        }
    }
    if update {
        if rng.chance(50)
            && let Some(update) = smith::update(rng)
        {
            return update;
        }
        let operations = (0..rng.between(1, 3))
            .map(|_| update_operation(rng, extensions))
            .collect::<Vec<_>>();
        return format!("{PROLOGUE}{}", operations.join(" ;\n"));
    }
    generate_query(rng, extensions)
}

/// The queries and updates of the W3C test suites, if the submodule is available.
static CORPUS: LazyLock<Vec<PathBuf>> = LazyLock::new(|| {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../testsuite/suites");
    let mut pending = vec![
        root.join("rdf-tests/sparql/sparql10"),
        root.join("rdf-tests/sparql/sparql11"),
    ];
    let mut files = Vec::new();
    while let Some(directory) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(directory) else {
            continue;
        };
        for path in entries.flatten().map(|entry| entry.path()) {
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|e| e == "rq" || e == "ru") {
                files.push(path);
            }
        }
    }
    files.sort();
    files
});

fn arbitrary_text(rng: &mut Rng) -> String {
    let len = rng.between(0, 200);
    if rng.chance(50) {
        return String::from_utf8_lossy(&rng.bytes(len)).into_owned();
    }
    // Printable ASCII is more likely to get past the lexer.
    (0..len)
        .map(|_| char::from(rng.between(32, 126) as u8))
        .collect()
}

fn random_tokens(rng: &mut Rng) -> String {
    let len = rng.between(1, 40);
    let mut text = (*rng.pick(&[
        "",
        "ASK {",
        "SELECT * WHERE {",
        "SELECT (",
        "INSERT DATA {",
        "PREFIX : <http://example.org/> ASK { FILTER(",
    ]))
    .to_owned();
    for _ in 0..len {
        let separator = if rng.chance(80) { " " } else { "" };
        let _ = write!(text, "{separator}{}", rng.pick(TOKENS));
    }
    text
}

/// Generates a deeply nested query or update.
fn nested_text(rng: &mut Rng, update: bool) -> String {
    let depth = *rng.pick(&[10, 100, 1_000, 10_000]);
    let (start, open, inner, close, end) = *rng.pick(&[
        ("FILTER(", "(", "1", ")", ")"),
        ("FILTER(", "!", "true", "", ")"),
        ("FILTER(", "- ", "1", "", ")"),
        ("FILTER(", "ABS(", "1", ")", ")"),
        ("FILTER(", "1 + ", "1", "", ")"),
        ("FILTER(", "true && ", "true", "", ")"),
        ("FILTER(", "(1 = ", "1", ")", ")"),
        ("FILTER(1 IN (", "1, ", "1", "", "))"),
        ("", "{ ", "?s ?p ?o", " }", ""),
        ("", "?s ?p ?o OPTIONAL { ", "?s ?p ?o", " }", ""),
        ("", "?s ?p ?o MINUS { ", "?s ?p ?o", " }", ""),
        ("", "FILTER NOT EXISTS { ", "?s ?p ?o", " }", ""),
        ("", "{ SELECT * { ", "?s ?p ?o", " } }", ""),
        ("", "{} UNION ", "{}", "", ""),
        ("", "?s ?p ?o . ", "", "", ""),
        ("", "BIND(1 AS ?x) {} ", "", "", ""),
        ("?s ?p ", "[ <p> ", "1", " ]", ""),
        ("?s ?p ", "( ", "1", " )", ""),
        ("?s ", "(", "<p>", ")", " ?o"),
        ("?s ", "(", "<p>", ")*", " ?o"),
        ("?s ", "<p>/", "<p>", "", " ?o"),
        ("?s ", "<p>|", "<p>", "", " ?o"),
        // Unbalanced inputs.
        ("FILTER(", "(", "", "", ""),
        ("", "{", "", "", ""),
        ("?s ?p ", "[ ?p ", "", "", ""),
    ]);
    let body = format!(
        "{start}{}{inner}{}{end}",
        open.repeat(depth),
        close.repeat(depth)
    );
    if update {
        format!("BASE <http://e/> INSERT {{ ?s ?p ?o }} WHERE {{ {body} }}")
    } else {
        format!("BASE <http://e/> SELECT * WHERE {{ {body} }}")
    }
}

/// Applies a random mutation.
pub fn mutate_text(rng: &mut Rng, text: &str) -> String {
    if rng.chance(35) {
        // Mutate characters.
        let mut characters = text.chars().collect::<Vec<_>>();
        if characters.is_empty() {
            return "x".to_owned();
        }
        let position = rng.below(characters.len());
        match rng.below(4) {
            0 => drop(characters.remove(position)),
            1 => characters.truncate(position),
            2 => {
                let inserted = rng.pick(TOKENS).chars().collect::<Vec<_>>();
                characters.splice(position..position, inserted);
            }
            _ => characters[position] = char::from(rng.between(32, 126) as u8),
        }
        return characters.into_iter().collect();
    }

    let mut tokens = tokenize(text);
    if tokens.is_empty() {
        return "x".to_owned();
    }
    let position = rng.below(tokens.len());
    let other = rng.below(tokens.len());
    match rng.below(5) {
        0 => drop(tokens.remove(position)),
        1 => tokens.insert(position, (*rng.pick(TOKENS)).to_owned()),
        2 => (*rng.pick(TOKENS)).clone_into(&mut tokens[position]),
        3 => tokens.swap(position, other),
        _ => tokens[position] = tokens[other].clone(),
    }
    tokens.join(" ")
}
