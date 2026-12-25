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
pub const KNOWN_ISSUES: &[KnownIssue] = &[];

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
