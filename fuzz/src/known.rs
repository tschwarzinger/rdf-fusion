//! Known issues that are not reported again.
//!
//! An issue must match as few cases as possible. Otherwise, it hides new bugs.

use crate::case::Case;
use crate::failure::{Failure, FailureKind};
use regex::Regex;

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
}

/// The known issues.
pub const KNOWN_ISSUES: &[KnownIssue] = &[
    KnownIssue {
        id: "graph-empty-group",
        owner: Owner::RdfFusion,
        description: "GRAPH with an empty group returns a solution if no graph matches",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server)\n",
        case: &[r"(?i)\bGRAPH\s+\S+\s*\{\s*\}"],
    },
    KnownIssue {
        id: "oxigraph-path-alternative-duplicates",
        owner: Owner::Oxigraph,
        description: "Oxigraph removes duplicates of alternatives in property paths. According to \
                      the specification, an alternative is a UNION (e.g., :p|:p returns two solutions \
                      per triple)",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server)\n(unexpected [^\n]*(\n|$))+",
        case: &[r"[^|]\|[^|]"],
    },
    KnownIssue {
        id: "oxigraph-zero-length-path-literal",
        owner: Owner::Oxigraph,
        description: "Oxigraph does not return the zero-length path of a constant literal. According \
                      to the specification, constants always have a zero-length path",
        kinds: &[FailureKind::WrongResult],
        message: r"^(oxigraph|query|server)\n",
        case: &[r#"[?*]\s*\)*\s+("|'|[-+.]?\d|true|false)"#],
    },
    KnownIssue {
        id: "oxigraph-group-by-alias",
        owner: Owner::Oxigraph,
        description: "Oxigraph rejects the projection of a variable that is introduced by GROUP BY \
                      (expression AS ?variable)",
        kinds: &[FailureKind::Acceptance],
        message: r"The SELECT contains a variable that is unbound",
        case: &[r"(?i)GROUP\s+BY[^{}]*\bAS\b"],
    },
    KnownIssue {
        id: "sparql-12-repeated-unary-operators",
        owner: Owner::Disputed,
        description: "RDF Fusion accepts repeated unary operators such as !!?x. The grammar of SPARQL \
                      1.1 does not allow them, but the one of SPARQL 1.2 does",
        kinds: &[FailureKind::Acceptance],
        message: r"^invalid\n",
        case: &[r"[-+!]\s*[-+!]"],
    },
];

/// Returns the known issue that is the reason for a failure of a (minimized) case.
pub fn find_known_issue(case: &Case, failure: &Failure) -> Option<&'static KnownIssue> {
    let message = format!("{}\n{}", failure.check, failure.message);
    let text = case.to_string();
    KNOWN_ISSUES.iter().find(|issue| {
        issue.kinds.contains(&failure.kind)
            && matches(issue.message, &message)
            && issue.case.iter().all(|pattern| matches(pattern, &text))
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
            for pattern in issue.case.iter().chain([&issue.message]) {
                Regex::new(pattern).expect(issue.id);
            }
        }
    }
}
