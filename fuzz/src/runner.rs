//! Runs cases in the current process.

use crate::case::{Case, Target};
use crate::extension::Extensions;
use crate::failure::Failure;
use crate::generate::text::tokenize;
use crate::known::{KnownIssue, find_known_issue};
use crate::minimize::{MinimizeOptions, minimize};
use crate::panics::PanicRecorder;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use tokio::runtime::Runtime;

/// A failure with everything that is necessary to reproduce it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Finding {
    pub target: Target,
    pub seed: u64,
    pub failure: Failure,
    pub case: Case,
    /// The identifier of the known issue that causes the failure.
    pub known_issue: Option<String>,
}

impl Finding {
    /// Returns a string that is equal for findings that most likely have the same cause.
    pub fn fingerprint(&self) -> String {
        let signature = self.failure.signature();
        if !signature.starts_with("WrongResult") {
            return signature;
        }
        // Use the structure of the minimized case.
        let mut result = signature;
        for token in tokenize(&self.case.to_string()) {
            let is_structural = token.chars().all(|c| c.is_ascii_alphabetic())
                || token.chars().all(|c| "{}/*+|^!=<>&-".contains(c));
            if is_structural && !["Data", "Query", "Engines", "Parts"].contains(&&*token)
            {
                result.push(' ');
                result.push_str(&token);
            }
        }
        result
    }
}

impl Display for Finding {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "Target: {:?}, seed: {}", self.target, self.seed)?;
        if let Some(issue) = &self.known_issue {
            writeln!(f, "Known issue: {issue}")?;
        }
        writeln!(f, "{}\n", self.failure)?;
        write!(f, "{}", self.case)
    }
}

/// Runs cases one after the other.
pub struct Runner {
    runtime: Runtime,
    panics: PanicRecorder,
    extensions: Extensions,
}

impl Runner {
    /// Creates a new runner, which replaces the panic hook of the process.
    pub fn new(extensions: Extensions) -> anyhow::Result<Self> {
        Ok(Self {
            runtime: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?,
            panics: PanicRecorder::install(),
            extensions,
        })
    }

    /// Generates the case for a seed.
    pub fn generate(&self, target: Target, seed: u64) -> Case {
        Case::generate(target, seed, &self.extensions)
    }

    /// Runs a case and returns its first failure.
    pub fn run(&self, case: &Case) -> Option<Failure> {
        self.runtime
            .block_on(Box::pin(case.run(&self.extensions, &self.panics)))
    }

    /// Generates and runs the case for a seed. A failing case is minimized.
    ///
    /// `on_progress` is called with an unminimized finding before the minimization and before
    /// every attempt.
    pub fn fuzz(
        &self,
        target: Target,
        seed: u64,
        options: MinimizeOptions,
        mut on_progress: impl FnMut(Option<&Finding>),
    ) -> Option<Finding> {
        let case = self.generate(target, seed);
        let failure = self.run(&case)?;
        let mut finding = Finding {
            target,
            seed,
            failure,
            case,
            known_issue: None,
        };
        on_progress(Some(&finding));

        let signature = finding.failure.signature();
        let mut last_failure = None;
        finding.case = minimize(&finding.case, options, |case| {
            on_progress(None);
            match self.run(case) {
                Some(failure) if failure.signature() == signature => {
                    last_failure = Some(failure);
                    true
                }
                _ => false,
            }
        });
        if let Some(failure) = last_failure {
            finding.failure = failure;
        }
        finding.known_issue = find_known_issue(&finding.case, &finding.failure)
            .map(|issue: &KnownIssue| issue.id.to_owned());
        Some(finding)
    }
}

impl Drop for Runner {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // The hook cannot be replaced. It did not print the message.
            eprintln!(
                "The fuzzer panicked: {}",
                self.panics.take().unwrap_or_default()
            );
        } else {
            // Restores the default hook, such that failing assertions of tests are printed.
            drop(std::panic::take_hook());
        }
    }
}
