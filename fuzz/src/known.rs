//! Known issues that are not reported again.
//!
//! An issue must match as few cases as possible. Otherwise, it hides new bugs.

use crate::case::Case;
use crate::failure::{Failure, FailureKind};
use regex::Regex;
use std::sync::LazyLock;

/// Who has to act on an issue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owner {
    /// A bug in RDF Fusion that is not fixed yet.
    RdfFusion,
    /// A bug in Oxigraph. RDF Fusion follows the specification.
    Oxigraph,
    /// A bug in a different dependency.
    Dependency,
    /// The specification allows both results, or it is not clear.
    Disputed,
}

/// An issue that is not reported again.
#[derive(Debug, Clone, Copy)]
pub struct KnownIssue {
    pub id: &'static str,
    pub owner: Owner,
    pub description: &'static str,
    /// The kinds of the failures.
    pub kinds: &'static [FailureKind],
    /// A regular expression for the check and the message (separated by a line break).
    pub message: &'static str,
    /// Regular expressions that must all match the text of the minimized case.
    pub case: &'static [&'static str],
    /// Regular expressions that must not match the text of the minimized case.
    pub not_in_case: &'static [&'static str],
}

/// The known issues.
pub const KNOWN_ISSUES: &[KnownIssue] = &[
    KnownIssue {
        id: "graph-empty-group",
        owner: Owner::RdfFusion,
        description: "GRAPH with a group that starts with the empty group (e.g., BIND or OPTIONAL) \
                      returns a solution if no graph matches, and does not bind the graph",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[
            r"(?i)\bGRAPH\s+\S+\s*\{[\s{]*(\}|FILTER\b|BIND\b|OPTIONAL\b|MINUS\b)|\bGRAPH\s.*\bUNION\s*\{[\s{]*(\}|FILTER\b|BIND\b|OPTIONAL\b|MINUS\b)",
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-path-alternative-duplicates",
        owner: Owner::Oxigraph,
        description: "Oxigraph removes duplicates of alternatives in property paths. According to \
                      the specification, an alternative is a UNION (e.g., :p|:p returns two solutions \
                      per triple)",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n(unexpected [^\n]*(\n|$))+([^mu]|$)",
        case: &[r"[^|]\|[^|]"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-path-alternative-duplicates-in-aggregate",
        owner: Owner::Oxigraph,
        description: "See oxigraph-path-alternative-duplicates and negated-property-set-duplicates. The \
                      solutions are aggregated",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[
            r"[^|]\|[^|]|!\s*(\^|:|<|a\b|\()",
            r"(?i)\b(COUNT|SUM|AVG|GROUP_CONCAT)\s*\(",
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "negated-property-set-duplicates",
        owner: Owner::Disputed,
        description: "The specification defines the solutions of a negated property set (e.g., !:p) as \
                      a set. Oxigraph returns a solution per triple",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n(missing [^\n]*(\n|$))+([^mu]|$)",
        case: &[r"!\s*(\^|:|<|a\b|\(\s*(\^|:|<|a\b|\)))"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-zero-length-path-constant",
        owner: Owner::Oxigraph,
        description: "Oxigraph does not return the zero-length path of a constant that is not part \
                      of the graph. According to the specification, constants always have a \
                      zero-length path",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[
            // The operators must follow a path to not confuse them with multiplications.
            concat!(
                r#"(:\w*|>|\ba|\(\s*[(^!:<a]([^?$"{}]|\?[\s)/|])*\))\s*[?*][\s)]*[|/][^{}.;]*\s(:|<|"|\d)"#,
                r#"|(:\w*|>|\ba|\(\s*[(^!:<a]([^?$"{}]|\?[\s)/|])*\))\s*[?*]\s*\)*\s+(:|<|"|'|[-+.]?\d|true|false)"#,
                r#"|(:\w+|>|"\S*|\d|true|false)\s+[(^]*\s*([:<a][^{}]*)?(:\w*|>|\ba|\(\s*[(^!:<a]([^?$"{}]|\?[\s)/|])*\))\s*[?*]\s*\)*\s"#,
            ),
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-construct-group-by",
        owner: Owner::Oxigraph,
        description: "Oxigraph rejects ASK, CONSTRUCT, and DESCRIBE with GROUP BY",
        kinds: &[FailureKind::Acceptance],
        message: r"SELECT \* is not authorized with GROUP BY|^invalid\n.*expected \[_\]",
        case: &[r"(?i)CONSTRUCT|DESCRIBE|ASK", r"(?i)GROUP\s*BY"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "describe-ungrouped-variable",
        owner: Owner::Disputed,
        description: "DESCRIBE with a variable that is not grouped. The specification only restricts \
                      the projection of SELECT",
        kinds: &[FailureKind::Acceptance],
        message: r"The SELECT contains a variable that is unbound",
        case: &[r"(?i)DESCRIBE", r"(?i)GROUP\s+BY"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-arguments-with-space",
        owner: Owner::Oxigraph,
        description: "Oxigraph rejects white space before the argument list of BNODE, COALESCE, and CONCAT",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n",
        case: &[r"(?i)\b(BNODE|COALESCE|CONCAT)\s+\("],
        not_in_case: &[],
    },
    KnownIssue {
        id: "graph-subquery-without-graph-variable",
        owner: Owner::RdfFusion,
        description: "The triple patterns of a subquery in GRAPH ?g { SELECT ... } are matched against \
                      different graphs if the subquery does not project ?g",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?is)\bGRAPH\s*[?$]\w+\s*\{.*\bSELECT\b"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "graph-aggregate-without-graph",
        owner: Owner::RdfFusion,
        description: "GRAPH with an aggregate without GROUP BY returns a solution if no graph \
                      matches",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[
            r"(?is)\bGRAPH\b.*\bSELECT\b.*\b(COUNT|SUM|AVG|MIN|MAX|SAMPLE|GROUP_CONCAT)\b",
        ],
        not_in_case: &[r"(?i)GROUP\s+BY"],
    },
    KnownIssue {
        id: "in-empty-list-with-error",
        owner: Owner::Disputed,
        description: "?unbound IN () is false, as IN is a disjunction of comparisons without operands. \
                      Oxigraph raises an error",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?i)\bIN\s*\(\s*\)"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-decimal-precision",
        owner: Owner::Oxigraph,
        description: "Oxigraph raises an error if the result of a multiplication or division has too \
                      many decimal places. According to XPath, such results are rounded or truncated",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n(?s).*unexpected",
        case: &[
            r"(?i)\s[*/]\s|\bAVG\b",
            r"\d\.\d|\s/\s|(?i)xsd:decimal|\bAVG\b",
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-substr-out-of-range",
        owner: Owner::Oxigraph,
        description: "Oxigraph raises an error for SUBSTR with the smallest or largest integer",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?i)\bSUBSTR\b", r"922337203685477580[78]"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "cast-of-date-to-date-time",
        owner: Owner::Disputed,
        description: "Oxigraph supports xsd:dateTime(?date). According to SPARQL 1.1, only xsd:dateTime \
                      and strings can be cast",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?i)xsd:dateTime\s*\(", r"\^\^\S*date\b"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "exists-assigns-outer-variable",
        owner: Owner::RdfFusion,
        description: "A BIND in EXISTS that assigns a variable of the outer group is not supported if a \
                      nested group uses the outer variable. The specification does not define the \
                      substitution of assigned variables",
        kinds: &[FailureKind::Acceptance, FailureKind::InternalError],
        message: r"already exists in schema",
        case: &[r"(?i)\bEXISTS\b", r"(?i)\bBIND\b"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "exists-assigns-variable-of-solution",
        owner: Owner::Disputed,
        description: "See exists-assigns-outer-variable. RDF Fusion requires that the assigned value is \
                      compatible with the solution. Oxigraph ignores the value of the solution",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?i)\bEXISTS\s*\{.*\b(BIND|SELECT)\s*\(.*\bAS\s"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-order-of-nan",
        owner: Owner::Oxigraph,
        description: "Oxigraph returns true for NaN <= NaN and NaN >= NaN. All comparisons with NaN \
                      are false",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &["NaN", r"[<>]=\s"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-order-by-panic",
        owner: Owner::Oxigraph,
        description: "Oxigraph panics for ORDER BY if the terms are not totally ordered (e.g., for a \
                      mix of numbers, durations, and ill-typed literals)",
        kinds: &[FailureKind::Panic],
        message: r"does not correctly implement a total order.*in Oxigraph\)",
        case: &[r"(?i)ORDER\s*BY"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "accessors-of-gregorian-types",
        owner: Owner::Disputed,
        description: "Oxigraph supports functions such as YEAR and TZ for xsd:gYear, etc. The \
                      specification only defines them for xsd:dateTime",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[
            r"(?i)\b(YEAR|MONTH|DAY|HOURS|MINUTES|SECONDS|TIMEZONE|TZ)\s*\(",
            r"gYear|gMonth|gDay",
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-distinct-group-by-expression-values",
        owner: Owner::Oxigraph,
        description: "Oxigraph returns no solutions for SELECT DISTINCT with GROUP BY (expression AS \
                      ?variable) and a trailing VALUES clause",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[
            r"(?i)\b(DISTINCT|REDUCED)\b",
            r"(?i)GROUP\s+BY[^{}]*\bAS\b[^{}]*\}?\s*VALUES",
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-group-concat-language",
        owner: Owner::Oxigraph,
        description: "Oxigraph returns a language-tagged string for GROUP_CONCAT if all strings have the \
                      same language. According to the specification, the result is a simple literal",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?i)\bGROUP_CONCAT\b", r#""@[a-z]"#],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-count-error",
        owner: Owner::Oxigraph,
        description: "Oxigraph does not bind the result of a COUNT if the expression raises an \
                      error. According to the specification, COUNT ignores errors",
        kinds: &[FailureKind::WrongResult],
        message: r#"^(oxigraph|query|server|quads|update)\n(?s).*unexpected [^\n]*"\d+"\^\^<[^>]*integer>"#,
        case: &[r"(?i)\bCOUNT\s*\(\s*(DISTINCT\s*)?([^?*\s]|\?\w+\s*[^\s)\w])"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-count-error-in-expression",
        owner: Owner::Oxigraph,
        description: "See oxigraph-count-error. The COUNT is part of another expression",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[
            r"(?i)\bCOUNT\s*\(\s*(DISTINCT\s*)?([^?*\s]|\?\w+\s*[^\s)\w])[^{}]*\)\s*([-+*/=<>!]|&&|\|\|)|([-+*/=<>!,]|&&|\|\|)\s*COUNT\s*\(\s*(DISTINCT\s*)?[^?*\s]",
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-boolean-value-of-ill-typed-literals",
        owner: Owner::Oxigraph,
        description: "Oxigraph raises an error for the effective boolean value of ill-typed boolean \
                      and numeric literals. According to the specification, it is false",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[
            r#""(abc|1\.5|9{20}|300|1e0|x|maybe|TRUE)?"\^\^\S*(integer|byte|decimal|double|boolean)|"-1"\^\^\S*nonNeg"#,
            r"(?i)\bIF\b|!|&&|\|\||FILTER|HAVING",
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-boolean-order",
        owner: Owner::Oxigraph,
        description: "Oxigraph does not support <, >, <=, and >= for xsd:boolean",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n(?s).*unexpected",
        case: &[
            r"[^<\s]\s+[<>]=?\s",
            r"(?i)true|false|sameTerm|BOUND|\bIS|CONTAINS|STRSTARTS|STRENDS|REGEX|LANGMATCHES|EXISTS|!",
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-blank-node-scope",
        owner: Owner::Oxigraph,
        description: "Oxigraph accepts blank node labels that are used in several basic graph \
                      patterns if the patterns are separated by VALUES",
        kinds: &[FailureKind::Acceptance],
        message: r"Blank node label",
        case: &[r"(?i)VALUES"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-blank-node-around-exists",
        owner: Owner::Oxigraph,
        description: "Oxigraph rejects blank node labels that are used before and after a FILTER with \
                      EXISTS. A filter does not end a basic graph pattern",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n.*<unreported>",
        case: &[r"(?i)\bEXISTS\b", r"_:"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-graph-variable-in-group",
        owner: Owner::Oxigraph,
        description: "Oxigraph binds the variable of GRAPH while evaluating nested groups. It is a \
                      shared variable of MINUS and visible for BIND. According to the \
                      specification, it is bound after evaluating the group",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?i)\bGRAPH\s*[?$]\w+\s*\{.*\b(MINUS\b|BIND\s*\()"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-minus-in-exists",
        owner: Owner::Oxigraph,
        description: "Oxigraph evaluates MINUS in EXISTS with the outer variables. According to the \
                      specification, these variables are substituted. Hence, they are not shared \
                      variables of the operands",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?i)\bEXISTS\s*\{.*\bMINUS\b"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "comparison-of-iris",
        owner: Owner::Disputed,
        description: "RDF Fusion supports <, >, <=, and >= for IRIs. The specification does not \
                      define these operators but allows additional ones",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"[^<\s]\s+[<>]=?\s"],
        // The data can contain literals if they are not compared.
        not_in_case: &[r#"\s[<>]=?\s+"|"(\^\^\S+)?\s+[<>]=?\s"#],
    },
    KnownIssue {
        id: "equality-of-incompatible-literals",
        owner: Owner::Disputed,
        description: "Comparing two literals with incompatible data types (e.g., \"a\" = 1) is an \
                      error in SPARQL 1.1. Oxigraph returns false",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?i)\s!?=\s|\bIN\b"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "arithmetic-with-durations",
        owner: Owner::Disputed,
        description: "Oxigraph supports arithmetic operators for durations and dates. The \
                      specification only defines them for numbers but allows additional ones",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?i)duration|\^\^\S*(date|time)", r#"\s[-+]\s|-["?$(]"#],
        not_in_case: &[],
    },
    KnownIssue {
        id: "min-max-of-equal-values",
        owner: Owner::Disputed,
        description: "MIN and MAX can return any of several terms with equal values, e.g., \
                      \"P1D\"^^xsd:duration and \"P1D\"^^xsd:dayTimeDuration",
        kinds: &[FailureKind::WrongResult],
        message: r"\n\(the rows only differ in data types\)$",
        case: &[r"(?i)\b(MIN|MAX)\b"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "min-max-of-incomparable-terms",
        owner: Owner::Disputed,
        description: "The specification does not define the MIN and MAX of terms that are \
                      incomparable (e.g., a string and a date)",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server|quads|update)\n",
        case: &[r"(?i)\b(MIN|MAX)\b"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "order-by-variable-that-is-not-grouped",
        owner: Owner::Disputed,
        description: "RDF Fusion rejects an ORDER BY or HAVING with a variable that is neither \
                      grouped nor aggregated. The specification can be read as using a sample of the values",
        kinds: &[FailureKind::Acceptance],
        message: r"in (ORDER BY|HAVING) is not grouped or aggregated",
        case: &[],
        not_in_case: &[],
    },
    KnownIssue {
        id: "graph-variable-assigned-in-pattern",
        owner: Owner::RdfFusion,
        description: "A BIND to the variable of the enclosing GRAPH is rejected",
        kinds: &[FailureKind::Acceptance],
        message: r"already exists in schema",
        case: &[r"(?i)GRAPH\s*[?$]"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-group-by-alias",
        owner: Owner::Oxigraph,
        description: "Oxigraph rejects the projection of a variable that is introduced by GROUP BY \
                      (expression AS ?variable)",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n",
        case: &[r"(?i)GROUP\s+BY[^{}]*\bAS\b"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-variable-of-previous-aggregate",
        owner: Owner::Oxigraph,
        description: "Oxigraph rejects expressions in SELECT that use the variable of a previous \
                      aggregate (e.g., (MAX(?o) AS ?max) (?max + 1 AS ?next))",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n.*(contains an expression with a variable that is unbound|<unreported>)",
        case: &[
            r"(?i)\b(COUNT|SUM|AVG|MIN|MAX|SAMPLE|GROUP_CONCAT)\s*\([^{}]*\bAS\s*[?$]\w+[^{}]*\bAS\b",
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-projection-of-renamed-group",
        owner: Owner::Oxigraph,
        description: "Oxigraph accepts the projection of ?x with GROUP BY (?x AS ?y). Only ?y is grouped",
        kinds: &[FailureKind::Acceptance],
        message: r"^(valid|memory)\n.*is projected but not grouped or aggregated",
        case: &[r"(?i)GROUP\s*BY[^{}]*\(\s*[?$]\w+\s*AS\b"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "sparql-12-repeated-unary-operators",
        owner: Owner::Disputed,
        description: "RDF Fusion accepts repeated unary operators such as !!?x. The grammar of SPARQL \
                      1.1 does not allow them, but the one of SPARQL 1.2 does",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n",
        case: &[r"[-+!]\s*[-+!]"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "unknown-function",
        owner: Owner::Disputed,
        description: "RDF Fusion rejects calls of unknown functions and casts with a wrong number of \
                      arguments. According to the specification, only the evaluation of the \
                      expression is an error",
        kinds: &[FailureKind::Acceptance],
        message: r"^valid\n.*(Unknown function or aggregate|does not support zero arguments)",
        case: &[],
        not_in_case: &[],
    },
    KnownIssue {
        id: "service-is-not-supported",
        owner: Owner::RdfFusion,
        description: "SERVICE is not supported yet",
        kinds: &[FailureKind::Acceptance],
        message: r"^valid\n.*federated queries are not yet supported",
        case: &[r"(?i)SERVICE"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "number-out-of-range",
        owner: Owner::RdfFusion,
        description: "RDF Fusion rejects numbers that are out of range (e.g., 9999999999999999999)",
        kinds: &[FailureKind::Acceptance],
        message: r"^valid\n.*Invalid (integer|decimal|numeric) literal",
        case: &[r"\d{16,}"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-longest-match",
        owner: Owner::Oxigraph,
        description: "Oxigraph does not use the longest match for tokens (e.g., it accepts GROUPBY, \
                      PREFIX:<p:>, GRAPH:{}, ?x<?a&&?b>?y, and - 1 as a literal)",
        kinds: &[FailureKind::Acceptance],
        message: r"^(valid|memory)\n.*(row values defined here|found `(<[^>]*>|[A-Za-z0-9]{6,}|NOTIN|[A-Za-z]+:|[-+]|\.\d+|\{|end of input)`|found `(true|false)[A-Za-z]+`|Prefix '(NAMED|SILENT|GRAPH|DEFAULT|ALL)' not found|function or aggregate: (LIMIT|OFFSET)\d+|expected BY, found `BY[A-Za-z]+`)",
        case: &[],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-longest-match-of-keywords",
        owner: Owner::Oxigraph,
        description: "See oxigraph-longest-match. Oxigraph parses FILTERxsd: and GRAPH: as a keyword \
                      and a prefixed name",
        kinds: &[FailureKind::Acceptance],
        message: r"^valid\n.*expected a predicate",
        case: &[r"(FILTER|BIND|GRAPH|SERVICE|MINUS|VALUES|OPTIONAL)[A-Za-z]*:"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-longest-match-of-a",
        owner: Owner::Oxigraph,
        description: "See oxigraph-longest-match. Oxigraph parses ?s aex: as the predicate a and the \
                      object ex:",
        kinds: &[FailureKind::Acceptance],
        message: r"^valid\n.*expected a term or variable",
        case: &[r"[\s\[;]a[A-Za-z]*:"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-sign-with-space",
        owner: Owner::Oxigraph,
        description: "See oxigraph-longest-match. Oxigraph parses + 1 as a literal with a space",
        kinds: &[FailureKind::WrongResult],
        message: r#"^pretty-print.*\n(?s).*value: "[-+]\s+[\d.]"#,
        case: &[],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-dot-after-escape",
        owner: Owner::Oxigraph,
        description: "Oxigraph rejects a dot after a name that ends with an escaped character",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n",
        case: &[r"\\[-_~.!$&'()*+,;=/?#@%]\."],
        not_in_case: &[],
    },
    KnownIssue {
        id: "unknown-function-in-cli",
        owner: Owner::Disputed,
        description: "See unknown-function",
        kinds: &[FailureKind::InternalError],
        message: r"does not support zero arguments|Unknown function or aggregate",
        case: &[],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-quads-without-dot",
        owner: Owner::Oxigraph,
        description: "Oxigraph accepts quads that are not separated by a dot",
        kinds: &[FailureKind::Acceptance],
        message: r"^valid\n.*expected `\.` between triples",
        case: &[r"(?i)INSERT|DELETE"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-aggregate-in-expression",
        owner: Owner::Oxigraph,
        description: "Oxigraph accepts aggregates in FILTER, BIND, and GROUP BY",
        kinds: &[FailureKind::Acceptance],
        message: r"^valid\n.*Aggregates are not allowed in scalar expressions",
        case: &[r"(?i)(COUNT|SUM|AVG|MIN|MAX|SAMPLE|GROUP_CONCAT)\s*\("],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-empty-negated-property-set",
        owner: Owner::Oxigraph,
        description: "Oxigraph rejects the empty negated property set !()",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n",
        case: &[r"!\s*\(\s*\)"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-update-separators",
        owner: Owner::Oxigraph,
        description: "Oxigraph accepts updates that start with a semicolon",
        kinds: &[FailureKind::Acceptance],
        message: r"^valid\n.*expected an update operation .*found `;`",
        case: &[],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-boolean-keywords",
        owner: Owner::Oxigraph,
        description: "Oxigraph matches true and false case-sensitively. All keywords except for `a` are \
                      case-insensitive",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n",
        case: &[
            r"(?i)\b(true|false)\b",
            r"T(?i:rue)|F(?i:alse)|tR|trU|truE|fA|faL|falS|falsE",
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "alias-in-scope-with-group-by",
        owner: Owner::Disputed,
        description: "RDF Fusion rejects SELECT (1 AS ?x) if the pattern contains ?x, even if ?x is not \
                      visible because of a GROUP BY",
        kinds: &[FailureKind::Acceptance],
        message: r"^(valid|memory)\n.*already (in-scope and cannot be reassigned|exists in schema)",
        case: &[r"(?i)GROUP\s*BY|COUNT|SUM|AVG|MIN|MAX|SAMPLE|GROUP_CONCAT"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "invalid-language-tag",
        owner: Owner::Disputed,
        description: "RDF Fusion accepts language tags that match the grammar of SPARQL but are not \
                      valid according to BCP 47 (e.g., @n)",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n",
        case: &[
            r#"["']@([A-Za-z]\b|[A-Za-z0-9-]*([A-Za-z0-9]{9,}|-[A-Za-z0-9]([^A-Za-z0-9-]|$)))"#,
        ],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-path-alternative-duplicates-in-update",
        owner: Owner::Oxigraph,
        description: "See oxigraph-path-alternative-duplicates. The template has a blank node, so every \
                      solution creates a quad",
        kinds: &[FailureKind::WrongResult],
        message: r"^update\nexpected \d+ quads, but got \d+",
        case: &[r"[^|]\|[^|]", r"_:|\["],
        not_in_case: &[],
    },
    KnownIssue {
        id: "oxigraph-supplementary-characters",
        owner: Owner::Oxigraph,
        description: "Oxigraph rejects names with characters above U+FFFF. PN_CHARS_BASE includes \
                      them",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n",
        case: &[r"[\x{10000}-\x{EFFFF}]"],
        not_in_case: &[],
    },
    KnownIssue {
        id: "relative-prefix-without-base",
        owner: Owner::Disputed,
        description: "RDF Fusion accepts unused relative IRIs in PREFIX and BASE without a base IRI",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n",
        case: &[r"(?i)(PREFIX|BASE)[^<]*<[^:>]*>"],
        not_in_case: &[],
    },
];

/// Returns whether the missing and unexpected rows are equal except for the data types of literals.
fn rows_only_differ_in_data_types(message: &str) -> bool {
    static DATA_TYPE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\^\^<[^>]*>").expect("Valid regex"));
    let rows = |prefix: &str| {
        let mut rows = message
            .lines()
            .filter_map(|line| line.strip_prefix(prefix))
            .map(|row| DATA_TYPE.replace_all(row, "").into_owned())
            .collect::<Vec<_>>();
        rows.sort_unstable();
        rows
    };
    let missing = rows("missing ");
    !missing.is_empty() && missing == rows("unexpected ")
}

/// Returns the known issue that is the reason for a failure of a (minimized) case.
pub fn find_known_issue(case: &Case, failure: &Failure) -> Option<&'static KnownIssue> {
    let mut message = format!("{}\n{}", failure.check, failure.message);
    if rows_only_differ_in_data_types(&failure.message) {
        message.push_str("\n(the rows only differ in data types)");
    }
    // Only the last step of a sequence of updates is relevant.
    let text = match failure.message.split_once("\nafter Update(") {
        Some((_, step)) => step.replace("\\\"", "\""),
        None => case.to_string(),
    };
    KNOWN_ISSUES.iter().find(|issue| {
        issue.kinds.contains(&failure.kind)
            && matches(issue.message, &message)
            && issue.case.iter().all(|pattern| matches(pattern, &text))
            && !issue
                .not_in_case
                .iter()
                .any(|pattern| matches(pattern, &text))
    })
}

fn matches(pattern: &str, text: &str) -> bool {
    Regex::new(pattern)
        .expect("The patterns are valid")
        .is_match(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patterns_are_valid_and_ids_are_unique() {
        for (i, issue) in KNOWN_ISSUES.iter().enumerate() {
            assert!(KNOWN_ISSUES[..i].iter().all(|other| other.id != issue.id));
            for pattern in issue
                .case
                .iter()
                .chain(issue.not_in_case)
                .chain([&issue.message])
            {
                Regex::new(pattern).expect(issue.id);
            }
        }
    }
}
