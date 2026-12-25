//! Failures that are found by the fuzzer.

use regex::Regex;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use std::sync::LazyLock;

/// The kind of a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FailureKind {
    /// A panic, even if it was caught.
    Panic,
    /// The process crashed (e.g., due to a stack overflow).
    Crash,
    /// The case did not finish in time.
    Hang,
    /// An error that must not occur for a valid input.
    InternalError,
    /// The result differs from the result of an oracle.
    WrongResult,
    /// An input was accepted although it is invalid or vice versa.
    Acceptance,
}

/// A failure of a single case.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub kind: FailureKind,
    /// The check that failed (e.g., `oxigraph` or `memory vs. delta`).
    pub check: String,
    pub message: String,
}

impl Failure {
    /// Creates a new failure.
    pub fn new(
        kind: FailureKind,
        check: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            check: check.into(),
            message: message.into(),
        }
    }

    /// Returns a string that is equal for failures that most likely have the same cause.
    ///
    /// The minimizer only keeps candidates with the signature of the original failure. Wrong
    /// results have no message that hints at their cause, so they all share a signature.
    pub fn signature(&self) -> String {
        static VARIABLE_PARTS: LazyLock<Regex> = LazyLock::new(|| {
            // Quoted names, IRIs, column ids, numbers, and generated variables.
            Regex::new(r#"(?s)"[^"]*"|'[^']*'|`[^`]*`|<[^>]*>|\?\w+|#\w+|\d+"#)
                .expect("The regex is valid")
        });
        let check = self.check.split(':').next().unwrap_or_default();
        match self.kind {
            FailureKind::Panic | FailureKind::InternalError | FailureKind::Acceptance => {
                let line = self.message.lines().next().unwrap_or_default();
                let line = VARIABLE_PARTS.replace_all(line, "_");
                let line = line.chars().take(160).collect::<String>();
                format!("{:?} [{check}] {line}", self.kind)
            }
            FailureKind::Crash | FailureKind::Hang | FailureKind::WrongResult => {
                format!("{:?} [{check}]", self.kind)
            }
        }
    }
}

impl Display for Failure {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?} [{}]\n{}", self.kind, self.check, self.message)
    }
}
