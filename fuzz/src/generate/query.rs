//! Generates valid SPARQL 1.1 queries.

use crate::extension::{Extensions, FunctionSpec, Kind};
use crate::generate::data::{GRAPHS, PREDICATES, PROLOGUE, RESOURCES, Vocabulary};
use crate::rng::Rng;
use std::collections::BTreeSet;
use std::fmt::Write;

/// The variables that are used in the graph patterns.
const VARIABLES: &[&str] = &["?s", "?o", "?p", "?x", "?y", "?z"];

/// A group graph pattern without the surrounding braces.
#[derive(Debug, Clone, Default)]
pub struct Group {
    pub text: String,
    /// The [in-scope variables](https://www.w3.org/TR/sparql11-query/#variableScope).
    pub variables: BTreeSet<String>,
}

/// Generates random queries and their parts.
pub struct QueryGenerator<'a> {
    pub rng: &'a mut Rng,
    pub vocabulary: &'a Vocabulary,
    functions: Vec<FunctionSpec>,
    fresh_variables: usize,
}

impl<'a> QueryGenerator<'a> {
    /// Creates a new generator.
    pub fn new(
        rng: &'a mut Rng,
        vocabulary: &'a Vocabulary,
        extensions: &Extensions,
    ) -> Self {
        Self {
            rng,
            vocabulary,
            functions: extensions.functions(),
            fresh_variables: 0,
        }
    }

    /// Generates a query including the prologue.
    pub fn query(&mut self) -> String {
        let query = match self.rng.below(20) {
            0 => format!("ASK {}", self.where_clause()),
            1 | 2 => self.construct(),
            3 if self.rng.chance(20) => {
                let target = self.iri();
                format!("DESCRIBE {target}")
            }
            _ => self.select(2, true).0,
        };
        format!("{PROLOGUE}{query}")
    }

    fn where_clause(&mut self) -> String {
        let depth = self.rng.between(1, 3);
        format!("WHERE {{ {} }}", self.group(depth).text)
    }

    fn construct(&mut self) -> String {
        let depth = self.rng.between(1, 2);
        let group = self.group(depth);
        let mut template = String::new();
        for _ in 0..self.rng.between(1, 3) {
            let subject = self.variable(&group.variables);
            let predicate = if self.rng.chance(30) {
                self.variable(&group.variables)
            } else {
                self.predicate()
            };
            let object = if self.rng.chance(80) {
                self.variable(&group.variables)
            } else {
                self.vocabulary.literal(self.rng, Kind::Any)
            };
            let _ = write!(template, "{subject} {predicate} {object} . ");
        }
        format!("CONSTRUCT {{ {template}}} WHERE {{ {} }}", group.text)
    }

    /// Generates a `SELECT` query and returns it with the projected variables.
    fn select(&mut self, depth: usize, outermost: bool) -> (String, BTreeSet<String>) {
        let depth = if outermost {
            self.rng.between(1, depth + 1)
        } else {
            depth
        };
        let group = self.group(depth);
        let modifier = self
            .rng
            .weighted(&[(6, ""), (3, "DISTINCT "), (1, "REDUCED ")]);

        let mut projected = BTreeSet::new();
        let mut projection = String::new();
        let mut modifiers = String::new();
        let is_aggregation = self.rng.chance(25);
        if is_aggregation {
            self.aggregation(&group, &mut projection, &mut projected, &mut modifiers);
        } else if !group.variables.is_empty() && self.rng.chance(40) {
            projection.push('*');
            projected.clone_from(&group.variables);
        } else {
            for variable in &group.variables {
                if self.rng.chance(60) {
                    let _ = write!(projection, "{variable} ");
                    projected.insert(variable.clone());
                }
            }
            if projected.is_empty() || self.rng.chance(30) {
                let expression = self.expression(Kind::Any, 3, &group.variables);
                let alias = self.fresh_variable();
                let _ = write!(projection, "({expression} AS {alias}) ");
                projected.insert(alias);
            }
        }

        if self.rng.chance(if outermost { 35 } else { 10 }) {
            modifiers.push_str(" ORDER BY");
            for _ in 0..self.rng.between(1, 2) {
                let condition = if is_aggregation && self.rng.chance(20) {
                    self.aggregate(&group.variables)
                } else if self.rng.chance(75) || projection.contains('(') {
                    self.variable(&projected)
                } else {
                    format!("({})", self.expression(Kind::Any, 2, &group.variables))
                };
                let _ = match self.rng.below(3) {
                    0 if condition.starts_with('?') => write!(modifiers, " {condition}"),
                    1 => write!(modifiers, " ASC({condition})"),
                    _ => write!(modifiers, " DESC({condition})"),
                };
            }
        }
        if self.rng.chance(if outermost { 25 } else { 4 }) {
            if self.rng.chance(80) {
                let _ = write!(modifiers, " LIMIT {}", self.rng.below(6));
            }
            if self.rng.chance(40) {
                let _ = write!(modifiers, " OFFSET {}", self.rng.below(5));
            }
        }
        let values = if self.rng.chance(4) {
            let (values, _) = self.values(&projected);
            format!(" {values}")
        } else {
            String::new()
        };

        let text = format!(
            "SELECT {modifier}{projection} WHERE {{ {} }}{modifiers}{values}",
            group.text
        );
        (text, projected)
    }

    fn aggregation(
        &mut self,
        group: &Group,
        projection: &mut String,
        projected: &mut BTreeSet<String>,
        modifiers: &mut String,
    ) {
        let mut keys = Vec::new();
        for _ in 0..self.rng.below(3) {
            if self.rng.chance(80) {
                let key = self.variable(&group.variables);
                if !keys.contains(&key) {
                    keys.push(key.clone());
                    let _ = write!(modifiers, " {key}");
                }
            } else {
                let expression = self.expression(Kind::Any, 1, &group.variables);
                let alias = self.fresh_variable();
                let _ = write!(modifiers, " ({expression} AS {alias})");
                keys.push(alias);
            }
        }
        if !keys.is_empty() {
            modifiers.insert_str(0, " GROUP BY");
        }
        for key in &keys {
            if self.rng.chance(80) {
                let _ = write!(projection, "{key} ");
                projected.insert(key.clone());
            }
        }
        let keys = keys.into_iter().collect::<BTreeSet<_>>();
        for _ in 0..self.rng.between(1, 2) {
            let aggregate = self.aggregate(&group.variables);
            let aggregate = match self.rng.below(12) {
                0 => format!("({aggregate} + 1)"),
                1 => format!("STR({aggregate})"),
                2 => format!("COALESCE({aggregate}, \"error\")"),
                _ => aggregate,
            };
            let alias = self.fresh_variable();
            let _ = write!(projection, "({aggregate} AS {alias}) ");
            projected.insert(alias);
        }
        if self.rng.chance(20) {
            let aggregate = self.aggregate(&group.variables);
            let literal = self.vocabulary.literal(self.rng, Kind::Number);
            let operator = self.rng.pick(&["=", ">", "<=", "!="]);
            let mut condition = format!("{aggregate} {operator} {literal}");
            if !keys.is_empty() && self.rng.chance(40) {
                let operator = self.rng.pick(&["&&", "||"]);
                let other = self.expression(Kind::Boolean, 2, &keys);
                condition = format!("{condition} {operator} {other}");
            }
            let _ = write!(modifiers, " HAVING ({condition})");
        }
    }

    fn aggregate(&mut self, scope: &BTreeSet<String>) -> String {
        let distinct = if self.rng.chance(30) { "DISTINCT " } else { "" };
        if self.rng.chance(20) {
            return format!("COUNT({distinct}*)");
        }
        let expression = if self.rng.chance(75) {
            self.variable(scope)
        } else {
            self.expression(Kind::Any, 1, scope)
        };
        match self.rng.below(16) {
            0..=2 => format!("COUNT({distinct}{expression})"),
            3..=5 => format!("SUM({distinct}{expression})"),
            6..=8 => format!("AVG({distinct}{expression})"),
            9..=11 => format!("MIN({distinct}{expression})"),
            12 | 13 => format!("MAX({distinct}{expression})"),
            14 if self.rng.chance(20) => format!("SAMPLE({distinct}{expression})"),
            _ => match self.rng.below(3) {
                0 => format!("GROUP_CONCAT({distinct}{expression})"),
                1 => format!("GROUP_CONCAT({distinct}{expression}; SEPARATOR=\"\")"),
                _ => format!("GROUP_CONCAT({distinct}{expression}; SEPARATOR=\"|\")"),
            },
        }
    }

    /// Generates a group graph pattern without the surrounding braces.
    pub fn group(&mut self, depth: usize) -> Group {
        if depth > 0 && self.rng.chance(6) {
            let (text, variables) = self.select(depth - 1, false);
            return Group { text, variables };
        }

        let mut group = Group::default();
        if self.rng.chance(85) {
            self.triples(&mut group);
        }
        for _ in 0..self.rng.weighted(&[(3, 0), (5, 1), (3, 2), (1, 3)]) {
            self.element(&mut group, depth);
        }
        group
    }

    /// Generates a basic graph pattern as a list of triple patterns.
    pub fn triple_patterns(&mut self, len: usize) -> (Vec<String>, BTreeSet<String>) {
        let mut variables = BTreeSet::new();
        let mut triples = Vec::new();
        for _ in 0..len {
            let subject = match self.rng.below(10) {
                0..=7 => self.pattern_variable(&mut variables),
                8 => self.iri(),
                _ => (*self.rng.pick(&["_:b0", "[]"])).to_owned(),
            };
            let predicate = match self.rng.below(10) {
                0..=2 => self.pattern_variable(&mut variables),
                3 | 4 => self.path(2),
                _ => self.predicate(),
            };
            let object = match self.rng.below(10) {
                0..=6 => self.pattern_variable(&mut variables),
                7 | 8 => self.vocabulary.literal(self.rng, Kind::Any),
                _ => self.iri(),
            };
            triples.push(format!("{subject} {predicate} {object}"));
        }
        (triples, variables)
    }

    fn triples(&mut self, group: &mut Group) {
        let len = self.rng.weighted(&[(5, 1), (4, 2), (2, 3)]);
        let (triples, variables) = self.triple_patterns(len);
        for triple in triples {
            let _ = write!(group.text, "{triple} . ");
        }
        group.variables.extend(variables);
    }

    fn element(&mut self, group: &mut Group, depth: usize) {
        if depth == 0 {
            match self.rng.below(4) {
                0 => self.triples(group),
                1 => self.bind(group),
                2 => self.filter(group),
                _ => self.values_element(group),
            }
            return;
        }
        let depth = depth - 1;
        match self.rng.below(20) {
            0..=2 => {
                let inner = self.group(depth);
                let _ = write!(group.text, "OPTIONAL {{ {} }} ", inner.text);
                group.variables.extend(inner.variables);
            }
            3 | 4 => {
                let inner = self.group(depth);
                let _ = write!(group.text, "MINUS {{ {} }} ", inner.text);
            }
            5 | 6 => {
                let (left, right) = (self.group(depth), self.group(depth));
                let _ = write!(
                    group.text,
                    "{{ {} }} UNION {{ {} }} ",
                    left.text, right.text
                );
                group.variables.extend(left.variables);
                group.variables.extend(right.variables);
            }
            7 | 8 => {
                let inner = self.group(depth);
                let name = if self.rng.chance(50) {
                    self.pattern_variable(&mut group.variables)
                } else {
                    format!(":{}", self.rng.pick(GRAPHS))
                };
                let _ = write!(group.text, "GRAPH {name} {{ {} }} ", inner.text);
                group.variables.extend(inner.variables);
            }
            9 => {
                let inner = self.group(depth);
                let _ = write!(group.text, "{{ {} }} ", inner.text);
                group.variables.extend(inner.variables);
            }
            10 | 11 => self.bind(group),
            12 | 13 => self.values_element(group),
            14 => self.triples(group),
            15 => {
                let (query, variables) = self.select(depth, false);
                let _ = write!(group.text, "{{ {query} }} ");
                group.variables.extend(variables);
            }
            16 => {
                let inner = self.group(depth);
                let not = if self.rng.chance(50) { "NOT " } else { "" };
                let _ = write!(group.text, "FILTER {not}EXISTS {{ {} }} ", inner.text);
            }
            _ => self.filter(group),
        }
    }

    fn bind(&mut self, group: &mut Group) {
        let expression = self.expression(Kind::Any, 3, &group.variables);
        let unused = VARIABLES
            .iter()
            .filter(|v| !group.variables.contains(**v))
            .collect::<Vec<_>>();
        let variable = if unused.is_empty() || self.rng.chance(60) {
            self.fresh_variable()
        } else {
            (**self.rng.pick(&unused)).to_owned()
        };
        let _ = write!(group.text, "BIND({expression} AS {variable}) ");
        group.variables.insert(variable);
    }

    fn filter(&mut self, group: &mut Group) {
        let expression = self.expression(Kind::Boolean, 3, &group.variables);
        let _ = write!(group.text, "FILTER({expression}) ");
    }

    fn values_element(&mut self, group: &mut Group) {
        let (text, variables) = self.values(&group.variables);
        let _ = write!(group.text, "{text} ");
        group.variables.extend(variables);
    }

    fn values(&mut self, scope: &BTreeSet<String>) -> (String, BTreeSet<String>) {
        let mut variables = BTreeSet::new();
        for _ in 0..self.rng.between(1, 2) {
            let variable = if self.rng.chance(70) {
                self.variable(scope)
            } else {
                (*self.rng.pick(VARIABLES)).to_owned()
            };
            variables.insert(variable);
        }
        let mut text = "VALUES (".to_owned();
        for variable in &variables {
            let _ = write!(text, "{variable} ");
        }
        text.push_str(") { ");
        for _ in 0..self.rng.below(4) {
            text.push('(');
            for _ in 0..variables.len() {
                let value = match self.rng.below(10) {
                    0 | 1 => "UNDEF".to_owned(),
                    2..=5 => self.iri(),
                    _ => self.vocabulary.literal(self.rng, Kind::Any),
                };
                let _ = write!(text, "{value} ");
            }
            text.push_str(") ");
        }
        text.push('}');
        (text, variables)
    }

    /// Generates a property path.
    pub fn path(&mut self, depth: usize) -> String {
        if depth == 0 {
            return self.predicate();
        }
        let depth = depth - 1;
        match self.rng.below(9) {
            0 | 1 => format!("({}/{})", self.path(depth), self.path(depth)),
            2 => format!("({}|{})", self.path(depth), self.path(depth)),
            3 => format!("^({})", self.path(depth)),
            4 => format!("({})*", self.path(depth)),
            5 => format!("({})+", self.path(depth)),
            6 => format!("({})?", self.path(depth)),
            7 => {
                let mut set = Vec::new();
                for _ in 0..self.rng.between(1, 3) {
                    let inverse = if self.rng.chance(40) { "^" } else { "" };
                    set.push(format!("{inverse}{}", self.predicate()));
                }
                format!("!({})", set.join("|"))
            }
            _ => self.predicate(),
        }
    }

    /// Generates an expression that most likely evaluates to the given kind.
    pub fn expression(
        &mut self,
        kind: Kind,
        depth: usize,
        scope: &BTreeSet<String>,
    ) -> String {
        let kind = if self.rng.chance(5) { Kind::Any } else { kind };
        if depth == 0 || self.rng.chance(20) {
            return match self.rng.below(10) {
                0..=5 => self.variable(scope),
                6 if matches!(kind, Kind::Any | Kind::Iri) => self.iri(),
                _ => self.vocabulary.literal(self.rng, kind),
            };
        }

        let functions = self
            .functions
            .iter()
            .filter(|f| f.result == kind || kind == Kind::Any)
            .cloned()
            .collect::<Vec<_>>();
        if !functions.is_empty() && self.rng.chance(30) {
            let function = self.rng.pick(&functions).clone();
            let arguments = function
                .arguments
                .iter()
                .map(|kind| self.expression(*kind, depth - 1, scope))
                .collect::<Vec<_>>();
            return format!("<{}>({})", function.iri, arguments.join(", "));
        }

        let depth = depth - 1;
        match kind {
            Kind::Boolean => self.boolean_expression(depth, scope),
            Kind::Number => self.numeric_expression(depth, scope),
            Kind::String => self.string_expression(depth, scope),
            Kind::DateTime => {
                let inner = self.expression(Kind::Any, depth, scope);
                format!("xsd:dateTime({inner})")
            }
            Kind::Iri => {
                let inner = self.expression(Kind::String, depth, scope);
                format!("IRI({inner})")
            }
            Kind::Any | Kind::Custom(_) => match self.rng.below(12) {
                0..=2 => self.boolean_expression(depth, scope),
                3..=5 => self.numeric_expression(depth, scope),
                6..=8 => self.string_expression(depth, scope),
                9 => format!(
                    "IF({}, {}, {})",
                    self.expression(Kind::Boolean, depth, scope),
                    self.expression(Kind::Any, depth, scope),
                    self.expression(Kind::Any, depth, scope)
                ),
                10 => format!(
                    "COALESCE({}, {})",
                    self.expression(Kind::Any, depth, scope),
                    self.expression(Kind::Any, depth, scope)
                ),
                _ => {
                    let function =
                        *self
                            .rng
                            .pick(&["DATATYPE", "IRI", "TIMEZONE", "xsd:dateTime"]);
                    let inner = self.expression(Kind::Any, depth, scope);
                    format!("{function}({inner})")
                }
            },
        }
    }

    fn boolean_expression(&mut self, depth: usize, scope: &BTreeSet<String>) -> String {
        match self.rng.below(20) {
            0..=6 => {
                let operator = *self.rng.pick(&["=", "!=", "<", ">", "<=", ">="]);
                let kind = *self.rng.pick(&[
                    Kind::Number,
                    Kind::Number,
                    Kind::String,
                    Kind::DateTime,
                    Kind::Boolean,
                    Kind::Any,
                ]);
                let left = self.expression(kind, depth, scope);
                let right = self.expression(kind, depth, scope);
                format!("({left} {operator} {right})")
            }
            7..=9 => {
                let operator = *self.rng.pick(&["&&", "||"]);
                let left = self.expression(Kind::Boolean, depth, scope);
                let right = self.expression(Kind::Boolean, depth, scope);
                format!("({left} {operator} {right})")
            }
            10 | 11 => format!("!({})", self.expression(Kind::Boolean, depth, scope)),
            12 => format!("BOUND({})", self.variable(scope)),
            13 | 14 => {
                let function = *self.rng.pick(&[
                    "isIRI",
                    "isBLANK",
                    "isLITERAL",
                    "isNUMERIC",
                    "xsd:boolean",
                ]);
                let inner = self.expression(Kind::Any, depth, scope);
                format!("{function}({inner})")
            }
            15 => {
                let value = self.expression(Kind::Any, depth, scope);
                let mut items = Vec::new();
                for _ in 0..self.rng.below(4) {
                    items.push(self.expression(Kind::Any, 0, scope));
                }
                let not = if self.rng.chance(50) { "NOT " } else { "" };
                format!("({value} {not}IN ({}))", items.join(", "))
            }
            16 => format!(
                "sameTerm({}, {})",
                self.expression(Kind::Any, depth, scope),
                self.expression(Kind::Any, depth, scope)
            ),
            17 => {
                let text = self.expression(Kind::String, depth, scope);
                let pattern = *self.rng.pick(&["a", "^a.*c$", "B|1", "", "(", "."]);
                let flags = *self.rng.pick(&["", ", \"i\"", ", \"sx\"", ", \"q\""]);
                format!("REGEX({text}, \"{pattern}\"{flags})")
            }
            18 => {
                let argument = self.expression(Kind::Any, depth, scope);
                let range = *self.rng.pick(&["en", "*", "EN-us", ""]);
                format!("LANGMATCHES(LANG({argument}), \"{range}\")")
            }
            _ => {
                let function = *self.rng.pick(&["CONTAINS", "STRSTARTS", "STRENDS"]);
                let left = self.expression(Kind::String, depth, scope);
                let right = self.expression(Kind::String, depth, scope);
                format!("{function}({left}, {right})")
            }
        }
    }

    fn numeric_expression(&mut self, depth: usize, scope: &BTreeSet<String>) -> String {
        match self.rng.below(12) {
            0..=4 => {
                let operator = *self.rng.pick(&["+", "-", "*", "/"]);
                let left = self.expression(Kind::Number, depth, scope);
                let right = self.expression(Kind::Number, depth, scope);
                if self.rng.chance(25) {
                    // Without parentheses, the precedence of the operators matters.
                    let other = self.vocabulary.literal(self.rng, Kind::Number);
                    let second = *self.rng.pick(&["+", "-", "*", "/"]);
                    return format!("({left} {operator} {right} {second} {other})");
                }
                format!("({left} {operator} {right})")
            }
            5 => format!("-({})", self.expression(Kind::Number, depth, scope)),
            6 | 7 => {
                let function = *self.rng.pick(&["ABS", "CEIL", "FLOOR", "ROUND"]);
                format!(
                    "{function}({})",
                    self.expression(Kind::Number, depth, scope)
                )
            }
            8 => format!("STRLEN({})", self.expression(Kind::String, depth, scope)),
            9 => {
                let function = *self
                    .rng
                    .pick(&["YEAR", "MONTH", "DAY", "HOURS", "MINUTES", "SECONDS"]);
                let inner = self.expression(Kind::DateTime, depth, scope);
                format!("{function}({inner})")
            }
            _ => {
                let function = *self.rng.pick(&[
                    "xsd:integer",
                    "xsd:decimal",
                    "xsd:double",
                    "xsd:float",
                ]);
                format!("{function}({})", self.expression(Kind::Any, depth, scope))
            }
        }
    }

    fn string_expression(&mut self, depth: usize, scope: &BTreeSet<String>) -> String {
        match self.rng.below(12) {
            0..=2 => {
                let function = *self.rng.pick(&["STR", "LANG", "xsd:string"]);
                format!("{function}({})", self.expression(Kind::Any, depth, scope))
            }
            3 | 4 => {
                let function = *self.rng.pick(&[
                    "UCASE",
                    "LCASE",
                    "ENCODE_FOR_URI",
                    "MD5",
                    "SHA1",
                    "SHA256",
                ]);
                format!(
                    "{function}({})",
                    self.expression(Kind::String, depth, scope)
                )
            }
            5 => {
                let len = self.rng.between(0, 3);
                let arguments = (0..len)
                    .map(|_| self.expression(Kind::String, depth, scope))
                    .collect::<Vec<_>>();
                format!("CONCAT({})", arguments.join(", "))
            }
            6 => {
                let text = self.expression(Kind::String, depth, scope);
                let start = self.expression(Kind::Number, 0, scope);
                if self.rng.chance(50) {
                    format!("SUBSTR({text}, {start})")
                } else {
                    let len = self.expression(Kind::Number, 0, scope);
                    format!("SUBSTR({text}, {start}, {len})")
                }
            }
            7 | 8 => {
                let function = *self.rng.pick(&["STRBEFORE", "STRAFTER"]);
                let left = self.expression(Kind::String, depth, scope);
                let right = self.expression(Kind::String, depth, scope);
                format!("{function}({left}, {right})")
            }
            9 => {
                let text = self.expression(Kind::String, depth, scope);
                let pattern = *self.rng.pick(&["a", "(b)(c)?", "[A-Z]", "^", "."]);
                let replacement = *self.rng.pick(&["", "X", "$1", "[$0]", "$$"]);
                format!("REPLACE({text}, \"{pattern}\", \"{replacement}\")")
            }
            10 => {
                let text = self.expression(Kind::String, depth, scope);
                if self.rng.chance(50) {
                    let language = *self.rng.pick(&["en", "de-AT", "", "a b"]);
                    format!("STRLANG({text}, \"{language}\")")
                } else {
                    let datatype = *self.rng.pick(&[
                        "xsd:integer",
                        "xsd:string",
                        ":dt",
                        "xsd:dateTime",
                    ]);
                    format!("STRDT({text}, {datatype})")
                }
            }
            _ => format!("TZ({})", self.expression(Kind::DateTime, depth, scope)),
        }
    }

    fn iri(&mut self) -> String {
        format!(":{}", self.rng.pick(RESOURCES))
    }

    fn predicate(&mut self) -> String {
        format!(":{}", self.rng.pick(PREDICATES))
    }

    fn fresh_variable(&mut self) -> String {
        self.fresh_variables += 1;
        format!("?v{}", self.fresh_variables)
    }

    /// Returns a variable for a triple pattern. Reused variables join the patterns.
    fn pattern_variable(&mut self, variables: &mut BTreeSet<String>) -> String {
        let variable = (*self.rng.pick(VARIABLES)).to_owned();
        variables.insert(variable.clone());
        variable
    }

    /// Returns a variable that is most likely in scope.
    fn variable(&mut self, scope: &BTreeSet<String>) -> String {
        if scope.is_empty() || self.rng.chance(3) {
            return (*self.rng.pick(VARIABLES)).to_owned();
        }
        let scope = scope.iter().collect::<Vec<_>>();
        (*self.rng.pick(&scope)).clone()
    }
}
