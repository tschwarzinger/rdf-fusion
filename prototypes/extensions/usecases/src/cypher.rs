//! Use case 6: a tiny subset of Cypher that is translated to SPARQL.
//!
//! ```text
//! MATCH (a:Person)-[:knows]->(b) WHERE b.age > 30 RETURN a, b.name LIMIT 5
//! ```
//!
//! Labels, relationships, and properties are IRIs in the namespace `http://example.org/`.

use datafusion::common::{plan_datafusion_err, plan_err};
use rdf_fusion_common::DFResult;
use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::rules::QueryLanguage;
use std::fmt::Write;
use std::sync::Arc;

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    registrar
        .query_languages
        .push(("cypher".to_owned(), Arc::new(Cypher)));
    Ok(())
}

#[derive(Debug)]
struct Cypher;

impl QueryLanguage for Cypher {
    fn translate(&self, query: &str) -> DFResult<String> {
        Parser::new(query)?.query()
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Word(String),
    Number(String),
    String(String),
    Symbol(char),
}

struct Parser {
    tokens: std::iter::Peekable<std::vec::IntoIter<Token>>,
    patterns: String,
    anonymous: usize,
}

impl Parser {
    fn new(query: &str) -> DFResult<Self> {
        let mut tokens = Vec::new();
        let mut chars = query.chars().peekable();
        while let Some(char) = chars.next() {
            let mut take_while = |first: String, f: fn(char) -> bool| {
                let mut result = first;
                while let Some(char) = chars.next_if(|char| f(*char)) {
                    result.push(char);
                }
                result
            };
            match char {
                c if c.is_whitespace() => {}
                c if c.is_ascii_alphabetic() || c == '_' => {
                    let is_word = |c: char| c.is_ascii_alphanumeric() || c == '_';
                    tokens.push(Token::Word(take_while(c.to_string(), is_word)));
                }
                c if c.is_ascii_digit() => {
                    let is_number = |c: char| c.is_ascii_digit() || c == '.';
                    tokens.push(Token::Number(take_while(c.to_string(), is_number)));
                }
                '\'' => {
                    let value = take_while(String::new(), |c| c != '\'' && c != '\\');
                    if chars.next() != Some('\'') {
                        return plan_err!("Unsupported or unterminated string");
                    }
                    tokens.push(Token::String(value));
                }
                c => tokens.push(Token::Symbol(c)),
            }
        }
        Ok(Self {
            tokens: tokens.into_iter().peekable(),
            patterns: String::new(),
            anonymous: 0,
        })
    }

    fn symbol(&mut self, symbol: char) -> DFResult<()> {
        match self.tokens.next() {
            Some(Token::Symbol(other)) if other == symbol => Ok(()),
            other => plan_err!("Expected '{symbol}', found {other:?}"),
        }
    }

    fn has_symbol(&mut self, symbol: char) -> bool {
        self.tokens
            .next_if(|token| *token == Token::Symbol(symbol))
            .is_some()
    }

    fn has_keyword(&mut self, keyword: &str) -> bool {
        self.tokens
            .next_if(|token| {
                matches!(token, Token::Word(word) if word.eq_ignore_ascii_case(keyword))
            })
            .is_some()
    }

    fn word(&mut self) -> DFResult<String> {
        match self.tokens.next() {
            Some(Token::Word(word)) => Ok(word),
            other => plan_err!("Expected a name, found {other:?}"),
        }
    }

    fn pattern(&mut self, subject: &str, predicate: &str, object: &str) {
        let _ = write!(self.patterns, " ?{subject} {predicate} {object} .");
    }

    /// `(name:Label)`
    fn node(&mut self) -> DFResult<String> {
        self.symbol('(')?;
        let name = match self.tokens.next_if(|token| matches!(token, Token::Word(_))) {
            Some(Token::Word(name)) => name,
            _ => {
                self.anonymous += 1;
                format!("_anonymous{}", self.anonymous)
            }
        };
        if self.has_symbol(':') {
            let label = self.word()?;
            self.pattern(&name, "a", &iri(&label));
        }
        self.symbol(')')?;
        Ok(name)
    }

    /// `name` or `name.property`, which is bound to a new variable.
    fn expression(&mut self) -> DFResult<String> {
        let name = self.word()?;
        if !self.has_symbol('.') {
            return Ok(format!("?{name}"));
        }
        let property = self.word()?;
        let variable = format!("?{name}_{property}");
        let pattern = format!(" ?{name} {} {variable} .", iri(&property));
        if !self.patterns.contains(&pattern) {
            self.patterns.push_str(&pattern);
        }
        Ok(variable)
    }

    fn query(mut self) -> DFResult<String> {
        if !self.has_keyword("match") {
            return plan_err!("Only MATCH is supported");
        }
        loop {
            let mut left = self.node()?;
            while self.has_symbol('-') {
                self.symbol('[')?;
                self.symbol(':')?;
                let relationship = self.word()?;
                self.symbol(']')?;
                self.symbol('-')?;
                self.symbol('>')?;
                let right = self.node()?;
                self.pattern(&left, &iri(&relationship), &format!("?{right}"));
                left = right;
            }
            if !self.has_symbol(',') {
                break;
            }
        }
        let mut filters = String::new();
        if self.has_keyword("where") {
            loop {
                let variable = self.expression()?;
                let operator = match self.tokens.next() {
                    Some(Token::Symbol(symbol @ ('<' | '>' | '='))) => symbol,
                    other => return plan_err!("Unsupported operator: {other:?}"),
                };
                let value = match self.tokens.next() {
                    Some(Token::Number(number)) => number,
                    Some(Token::String(value)) => format!("\"{value}\""),
                    other => return plan_err!("Unsupported value: {other:?}"),
                };
                let _ = write!(filters, " FILTER({variable} {operator} {value})");
                if !self.has_keyword("and") {
                    break;
                }
            }
        }
        if !self.has_keyword("return") {
            return plan_err!("RETURN is missing");
        }
        let mut variables = vec![self.expression()?];
        while self.has_symbol(',') {
            variables.push(self.expression()?);
        }
        let mut limit = String::new();
        if self.has_keyword("limit") {
            match self.tokens.next() {
                Some(Token::Number(number)) => limit = format!(" LIMIT {number}"),
                other => return plan_err!("Expected a number, found {other:?}"),
            }
        }
        match self.tokens.next() {
            None => {}
            Some(token) => {
                return Err(plan_datafusion_err!("Unexpected token: {token:?}"));
            }
        }
        let variables = variables.join(" ");
        Ok(format!(
            "SELECT {variables} WHERE {{{}{filters} }}{limit}",
            self.patterns
        ))
    }
}

fn iri(name: &str) -> String {
    format!("<http://example.org/{name}>")
}
