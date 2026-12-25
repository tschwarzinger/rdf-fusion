//! A lenient SPARQL tokenizer that is used for minimizing, mutating, and classifying queries.
//!
//! The fuzzer works on the text of queries (instead of an AST), such that the same code applies to
//! all generators, extensions, and to queries that are not valid.

use regex::Regex;
use std::sync::LazyLock;

static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r#"(?s)(?:"""(?:[^"\\]|\\.|"[^"]|""[^"])*"""|'''(?:[^'\\]|\\.|'[^']|''[^'])*'''"#,
        r#"|"(?:[^"\\\n\r]|\\.)*"|'(?:[^'\\\n\r]|\\.)*')"#,
        // The language or datatype belongs to the literal.
        r#"(?:@[a-zA-Z]+(?:-[a-zA-Z0-9]+)*|\^\^(?:<[^<>"{}|^`\\\s]*>|[\w-]*:[\w-]*))?"#,
        r#"|<[^<>"{}|^`\\\s]*>"#,
        r"|[?$]\w+",
        r"|_:\w+",
        r"|[A-Za-z][\w-]*:[\w-]*|:[\w-]*",
        r"|\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?",
        r"|\w+",
        r"|&&|\|\||!=|<=|>=|\^\^",
        r"|\S",
    ))
    .expect("The regex is valid")
});

/// Splits a query into tokens. Joining them with spaces results in an equivalent query.
pub fn tokenize(text: &str) -> Vec<String> {
    TOKEN
        .find_iter(text)
        .map(|token| token.as_str().to_owned())
        .collect()
}

/// Returns the index of the closing bracket for the opening bracket at `start`.
pub fn matching_bracket(tokens: &[String], start: usize) -> Option<usize> {
    if !matches!(tokens.get(start)?.as_str(), "(" | "{" | "[") {
        return None;
    }
    let mut depth = 0_usize;
    for (i, token) in tokens.iter().enumerate().skip(start) {
        match token.as_str() {
            "(" | "{" | "[" => depth += 1,
            ")" | "}" | "]" => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

/// The `LIMIT` and `OFFSET` of a query.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Slice {
    pub limit: Option<usize>,
    pub offset: usize,
}

/// The properties of a query that determine how its results can be compared.
#[derive(Debug, Clone, Default)]
pub struct QueryTraits {
    /// The results may legitimately differ between two evaluations of the query.
    pub nondeterministic: bool,
    /// `GROUP_CONCAT` does not define the order of the values.
    pub group_concat: bool,
    /// The `LIMIT` and `OFFSET` of the outermost query.
    pub slice: Option<Slice>,
    /// The query without the `LIMIT` and `OFFSET` of the outermost query.
    pub without_slice: String,
    /// The leading conditions of the outermost `ORDER BY` that are plain variables, and whether
    /// they are ascending.
    pub order_by: Vec<(String, bool)>,
    /// The query contains `SELECT *`, which does not define the order of the variables.
    pub has_order_by: bool,
}

impl QueryTraits {
    /// Analyzes `query`.
    pub fn new(query: &str) -> Self {
        let tokens = tokenize(query);
        let mut result = Self::default();
        let mut depth = 0_usize;
        let mut kept = Vec::new();
        let mut i = 0;
        while i < tokens.len() {
            let upper = tokens[i].to_ascii_uppercase();
            match upper.as_str() {
                "(" | "{" | "[" => depth += 1,
                ")" | "}" | "]" => depth = depth.saturating_sub(1),
                "RAND" | "UUID" | "STRUUID" | "BNODE" | "SAMPLE" | "NOW" | "DESCRIBE" => {
                    result.nondeterministic = true;
                }
                "GROUP_CONCAT" => result.group_concat = true,
                "LIMIT" | "OFFSET" => {
                    let value = tokens.get(i + 1).and_then(|v| v.parse().ok());
                    if let (0, Some(value)) = (depth, value) {
                        let slice = result.slice.get_or_insert_default();
                        if upper == "LIMIT" {
                            slice.limit = Some(value);
                        } else {
                            slice.offset = value;
                        }
                        i += 2;
                        continue;
                    }
                    result.nondeterministic = true;
                }
                "ORDER" if depth == 0 => {
                    result.has_order_by = true;
                    result.order_by = plain_order_conditions(&tokens[i + 2..]);
                }
                _ => {}
            }
            kept.push(tokens[i].as_str());
            i += 1;
        }
        result.without_slice = kept.join(" ");
        result
    }
}

fn plain_order_conditions(mut tokens: &[String]) -> Vec<(String, bool)> {
    let mut result = Vec::new();
    loop {
        match tokens {
            [variable, rest @ ..] if variable.starts_with('?') => {
                result.push((variable[1..].to_owned(), true));
                tokens = rest;
            }
            [direction, open, variable, close, rest @ ..]
                if ["ASC", "DESC"].contains(&direction.as_str())
                    && open == "("
                    && variable.starts_with('?')
                    && close == ")" =>
            {
                result.push((variable[1..].to_owned(), direction == "ASC"));
                tokens = rest;
            }
            _ => return result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokenize_keeps_literals_and_iris_together() {
        let query = r#"ASK { ?s <http://e/p> "a\"b"@en , '1'^^xsd:int . FILTER(?x<=1.5e0&&?s<3) }"#;
        assert_eq!(
            tokenize(query),
            [
                "ASK",
                "{",
                "?s",
                "<http://e/p>",
                r#""a\"b"@en"#,
                ",",
                "'1'^^xsd:int",
                ".",
                "FILTER",
                "(",
                "?x",
                "<=",
                "1.5e0",
                "&&",
                "?s",
                "<",
                "3",
                ")",
                "}"
            ]
        );
    }

    #[test]
    fn traits_of_sliced_query() {
        let traits = QueryTraits::new(
            "SELECT ?a { ?a ?b ?c } ORDER BY ?a DESC(?b) (?a + 1) LIMIT 3 OFFSET 1",
        );
        assert_eq!(
            traits.slice,
            Some(Slice {
                limit: Some(3),
                offset: 1
            })
        );
        assert_eq!(
            traits.order_by,
            [("a".to_owned(), true), ("b".to_owned(), false)]
        );
        assert!(!traits.nondeterministic);
        assert!(!traits.without_slice.contains("LIMIT"));
        assert!(
            QueryTraits::new("SELECT * { { SELECT * {} LIMIT 1 } }").nondeterministic
        );
    }
}
