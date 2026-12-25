mod encoding;
mod expr;
mod graph_patterns;
mod prologue;
mod property_paths;
mod query;
mod terms_and_var;
mod triples;
mod update;

#[cfg(test)]
pub(crate) mod test_helpers;

use crate::lexer::{Token, TokenCursor, lex_sparql};
use crate::span::{Span, Spanned};
use crate::{Diagnostic, SparqlSyntaxError};
use rdf_fusion_common::Iri;
use rdf_fusion_extensions::functions::RdfFusionFunctionRegistryRef;
use std::collections::HashMap;

/// The maximum nesting depth of groups, expressions, property lists, collections, and paths.
///
/// The parser, the planner, and the operators of a query are recursive. As a stack overflow aborts
/// the process, the parser must reject inputs that are nested too deeply. The parser and the
/// rewriter allocate additional stack space if necessary (see [`recursive`]). However, this is not
/// the case for all steps of the planning and the execution.
const MAX_NESTING_DEPTH: usize = 128;

/// The maximum number of binary operators in an expression. As binary operators are
/// left-associative, `1 + 1 + 1` is as deep as `((1 + 1) + 1)`. See [`MAX_NESTING_DEPTH`].
const MAX_EXPRESSION_OPERATORS: usize = 1024;

/// The maximum number of arithmetic operators in an expression.
///
/// The limit is lower than [`MAX_EXPRESSION_OPERATORS`], as evaluating nested functions requires
/// more stack space than evaluating nested filters (e.g., a long list of alternatives).
const MAX_ARITHMETIC_OPERATORS: usize = 512;

/// The maximum number of `/` and `|` in a property path. See [`MAX_NESTING_DEPTH`].
const MAX_PATH_OPERATORS: usize = 128;

/// A SPARQL parser for a single query.
pub struct SparqlParser<'a> {
    /// The raw source text. The tokens only point into this string, thus requiring the lifetime.
    text: &'a str,
    /// The token cursor.
    cursor: TokenCursor<'a>,
    /// Function registry used to recognize scalar and aggregate functions.
    registry: RdfFusionFunctionRegistryRef,
    /// Prefixes declared in the prologue.
    prefixes: HashMap<String, String>,
    /// Base IRI declared in the prologue.
    base_iri: Option<Iri<String>>,
    /// The current nesting depth. See [`MAX_NESTING_DEPTH`].
    depth: usize,
    /// The number of expressions that are currently parsed.
    open_expressions: usize,
    /// The number of binary operators in the current outermost expression.
    expression_operators: usize,
    /// The number of arithmetic operators in the current outermost expression.
    arithmetic_operators: usize,
    /// The number of binary operators in the current outermost path.
    path_operators: usize,
}

impl<'a> SparqlParser<'a> {
    /// Creates a new [`SparqlParser`] for `text`, lexing it up front. The
    /// `registry` is used to recognize scalar and aggregate function calls.
    pub fn new(text: &'a str, registry: RdfFusionFunctionRegistryRef) -> Self {
        let tokens = lex_sparql(text);
        Self {
            text,
            cursor: TokenCursor::new(tokens),
            registry,
            prefixes: HashMap::new(),
            base_iri: None,
            depth: 0,
            open_expressions: 0,
            expression_operators: 0,
            arithmetic_operators: 0,
            path_operators: 0,
        }
    }
}

impl<'a> SparqlParser<'a> {
    /// Runs `parse` one nesting level deeper. All recursive rules must use this method.
    ///
    /// Returns an error if the input is nested too deeply.
    #[recursive::recursive]
    pub(crate) fn parse_nested<T>(
        &mut self,
        parse: impl FnOnce(&mut Self) -> Result<T, SparqlSyntaxError>,
    ) -> Result<T, SparqlSyntaxError> {
        if self.depth >= MAX_NESTING_DEPTH {
            return Err(SparqlSyntaxError::single(Diagnostic::error(
                self.current_span(),
                format!(
                    "more than {MAX_NESTING_DEPTH} nested elements are not supported"
                ),
            )));
        }
        self.depth += 1;
        let result = parse(self);
        self.depth -= 1;
        result
    }

    /// Counts a binary operator of an expression and returns an error if there are too many.
    pub(crate) fn count_expression_operator(&mut self) -> Result<(), SparqlSyntaxError> {
        self.expression_operators += 1;
        self.check_operators(self.expression_operators, MAX_EXPRESSION_OPERATORS)
    }

    /// Counts an arithmetic operator and returns an error if there are too many.
    pub(crate) fn count_arithmetic_operator(&mut self) -> Result<(), SparqlSyntaxError> {
        self.arithmetic_operators += 1;
        self.check_operators(self.arithmetic_operators, MAX_ARITHMETIC_OPERATORS)
    }

    /// Counts a binary operator of a property path and returns an error if there are too many.
    pub(crate) fn count_path_operator(&mut self) -> Result<(), SparqlSyntaxError> {
        self.path_operators += 1;
        self.check_operators(self.path_operators, MAX_PATH_OPERATORS)
    }

    fn check_operators(
        &self,
        count: usize,
        limit: usize,
    ) -> Result<(), SparqlSyntaxError> {
        if count <= limit {
            return Ok(());
        }
        Err(SparqlSyntaxError::single(Diagnostic::error(
            self.current_span(),
            format!("more than {limit} consecutive operators are not supported"),
        )))
    }

    /// Returns a reference to the current (first unprocessed) token, if any.
    pub fn peek(&self) -> Option<&Spanned<Token<'a>>> {
        self.cursor.peek()
    }

    /// Returns the `n`th unprocessed token (0 = current), if any.
    pub fn peek_nth(&self, n: usize) -> Option<&Spanned<Token<'a>>> {
        self.cursor.peek_nth(n)
    }

    /// Returns `true` if all tokens have been consumed.
    pub fn at_end(&self) -> bool {
        self.cursor.at_end()
    }

    /// Returns the index of the first unprocessed token.
    pub fn position(&self) -> usize {
        self.cursor.position()
    }

    /// Consumes and returns the current token.
    pub fn bump(&mut self) -> Option<Spanned<Token<'a>>> {
        self.cursor.bump()
    }

    /// Returns a reference to the previously consumed token, if any.
    pub fn previous(&self) -> Option<&Spanned<Token<'a>>> {
        self.cursor.previous()
    }

    /// The length of the source text.
    pub fn source_len(&self) -> usize {
        self.text.len()
    }

    /// The span of the current token, or an empty span at end of input.
    pub fn current_span(&self) -> Span {
        self.peek()
            .map(|token| token.span)
            .unwrap_or_else(|| Span::at(self.text.len()))
    }

    /// A human-readable description of the current token.
    fn found(&self) -> String {
        self.peek()
            .map(|token| token.value.to_string())
            .unwrap_or_else(|| "end of input".to_string())
    }

    /// Returns `true` if the current token is the keyword `kw`.
    pub fn peek_keyword(&self, kw: &str) -> bool {
        matches!(
            self.peek(),
            Some(Spanned {
                value: Token::Keyword(found),
                ..
            }) if found.eq_ignore_ascii_case(kw)
        )
    }

    /// Returns `true` if the keyword `kw` appears at `offset` (0 = current).
    pub fn peek_keyword_at(&self, offset: usize, kw: &str) -> bool {
        matches!(
            self.peek_nth(offset),
            Some(Spanned {
                value: Token::Keyword(found),
                ..
            }) if found.eq_ignore_ascii_case(kw)
        )
    }

    /// Consumes the keyword `kw` if it is the current token.
    pub fn parse_keyword(&mut self, kw: &str) -> bool {
        if self.peek_keyword(kw) {
            self.bump();
            true
        } else {
            false
        }
    }

    /// Consumes the keyword `kw`, erroring if it is not the current token.
    pub fn expect_keyword(&mut self, kw: &str) -> Result<(), SparqlSyntaxError> {
        if self.parse_keyword(kw) {
            Ok(())
        } else {
            self.expected(kw)
        }
    }

    /// Returns `true` if the current token is the operator `op`.
    pub fn peek_operator(&self, op: &str) -> bool {
        matches!(
            self.peek(),
            Some(Spanned {
                value: Token::Operator(found),
                ..
            }) if *found == op
        )
    }

    /// Consumes the operator `op` if it is the current token.
    pub fn consume_operator(&mut self, op: &str) -> bool {
        if self.peek_operator(op) {
            self.bump();
            true
        } else {
            false
        }
    }

    /// Consumes one or more `;` in a property list. The grammar allows a `;` without a following
    /// verb. Returns whether at least one `;` was consumed.
    pub(crate) fn consume_semicolons(&mut self) -> bool {
        let mut consumed = false;
        while self.consume_operator(";") {
            consumed = true;
        }
        consumed
    }

    /// Consumes the operator `op`, erroring if it is not the current token.
    pub fn expect_operator(&mut self, op: &str) -> Result<(), SparqlSyntaxError> {
        if self.consume_operator(op) {
            Ok(())
        } else {
            self.expected(op)
        }
    }

    /// Returns `true` if the current token terminates a property list.
    pub(crate) fn is_group_end(&self) -> bool {
        self.at_end()
            || self.peek_operator(".")
            || self.peek_operator("}")
            || self.peek_operator("]")
            || self.peek_operator(")")
    }

    /// Returns `true` if the current token terminates an object list.
    pub(crate) fn is_object_list_end(&self) -> bool {
        self.at_end()
            || self.peek_operator(".")
            || self.peek_operator(";")
            || self.peek_operator("}")
            || self.peek_operator("]")
            || self.peek_operator(")")
    }

    /// Builds a `Result::Err` reporting that `what` was expected but something
    /// else was found at the current token.
    pub fn expected<T>(&self, what: &str) -> Result<T, SparqlSyntaxError> {
        Err(SparqlSyntaxError::single(Diagnostic::error(
            self.current_span(),
            format!("expected {what}, found `{}`", self.found()),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::test_helpers::{default_registry, render};

    fn repeat(
        prefix: &str,
        open: &str,
        inner: &str,
        close: &str,
        count: usize,
    ) -> String {
        let (open, close) = (open.repeat(count), close.repeat(count));
        format!("ASK WHERE {{ {prefix}{open}{inner}{close} }}")
    }

    fn check(query: &str) -> Result<String, SparqlSyntaxError> {
        SparqlParser::new(query, default_registry())
            .parse_query()
            .map(|query| render(&query))
    }

    #[test]
    fn nesting_is_limited() {
        for (prefix, open, inner, close) in [
            ("", "{ ", "?s ?p ?o", " }"),
            ("", "OPTIONAL { ", "?s ?p ?o", " }"),
            ("", "FILTER EXISTS { ", "?s ?p ?o", " }"),
            ("", "{ SELECT * WHERE { ", "?s ?p ?o", " } }"),
            ("BIND", "(", "1", " AS ?x)"),
            ("FILTER ", "(", "1", ")"),
            ("FILTER (1 = ", "!", "1", ""),
            ("FILTER (1 = ", "- ", "1", ""),
            ("FILTER ", "ABS(", "1", ")"),
            ("FILTER (1 = ", "1 IN (", "1", ")"),
            ("?s ?p ", "[ ?p ", "1", " ]"),
            ("?s ?p ", "( ", "1", " )"),
            ("?s ", "(", "<p>", ")"),
        ] {
            let query = repeat(prefix, open, inner, close, 100_000);
            assert!(check(&query).is_err(), "{prefix}{open}");
        }
    }

    #[test]
    fn number_of_operators_is_limited() {
        for (prefix, operand, end, limit) in [
            ("FILTER (", "1 + ", "1)", MAX_ARITHMETIC_OPERATORS),
            ("FILTER (", "1 +", "1)", MAX_ARITHMETIC_OPERATORS),
            ("FILTER (", "?x || ", "1)", MAX_EXPRESSION_OPERATORS),
            ("FILTER (", "?x && 1 = ", "1)", MAX_EXPRESSION_OPERATORS / 2),
            ("?s ", "<p>/", "<p> ?o", MAX_PATH_OPERATORS),
            ("?s ", "<p>|", "<p> ?o", MAX_PATH_OPERATORS),
        ] {
            let printed = check(&repeat(prefix, operand, end, "", limit)).unwrap();
            assert!(printed.starts_with("ASK"));
            let error = check(&repeat(prefix, operand, end, "", limit + 1)).unwrap_err();
            let message = error.to_string();
            assert!(message.contains("consecutive operators"), "{message}");
        }
    }

    #[test]
    fn limits_do_not_apply_to_siblings() {
        let mut query = "ASK WHERE { ".to_owned();
        for _ in 0..2 * MAX_EXPRESSION_OPERATORS {
            query.push_str("{ ?s <p>/<q> [ ?p ( 1 ) ] FILTER(ABS(1) = 1 + 1) } ");
        }
        query.push('}');
        assert!(check(&query).is_ok());
    }

    #[test]
    fn deepest_supported_input_is_parsed() {
        for (prefix, open, inner, close) in [
            ("", "{ ", "?s ?p ?o", " }"),
            ("", "FILTER EXISTS { ", "?s ?p ?o", " }"),
            ("", "{ SELECT * WHERE { ", "?s ?p ?o", " } }"),
            ("FILTER ", "(", "1", ")"),
            ("FILTER ", "ABS(", "1", ")"),
            ("?s ?p ", "[ ?p ", "1", " ]"),
        ] {
            let is_accepted =
                |count| check(&repeat(prefix, open, inner, close, count)).is_ok();
            assert!(is_accepted(MAX_NESTING_DEPTH / 2 - 1), "{prefix}{open}");
            assert!(!is_accepted(MAX_NESTING_DEPTH + 1), "{prefix}{open}");
        }
    }
}
