//! The targets of the fuzzer.

pub mod cli;
pub mod corruption;
pub mod http;
pub mod metamorphic;
pub mod parser;
pub mod query;
pub mod rdf;
pub mod update;

use crate::extension::Extensions;
use crate::failure::{Failure, FailureKind};
use crate::generate::data::Vocabulary;
use crate::generate::query::QueryGenerator;
use crate::generate::smith;
use crate::oracle::EvaluationError;
use crate::rng::Rng;
use std::fmt::Display;

/// Generates a valid query.
fn generate_query(rng: &mut Rng, extensions: &Extensions) -> String {
    if rng.chance(20)
        && let Some(query) = smith::query(rng)
    {
        return query;
    }
    let vocabulary = Vocabulary::new(extensions);
    QueryGenerator::new(rng, &vocabulary, extensions).query()
}

/// Creates a failure for an error that must not occur.
fn internal_error(check: &str, error: impl Display) -> Failure {
    Failure::new(FailureKind::InternalError, check, format!("{error:#}"))
}

/// Creates a failure for an error of an evaluation. Returns [`None`] for unsupported features.
fn evaluation_failure(check: &str, error: &EvaluationError) -> Option<Failure> {
    match error {
        EvaluationError::Unsupported(_) => None,
        EvaluationError::Syntax(message) => {
            Some(Failure::new(FailureKind::Acceptance, check, message))
        }
        EvaluationError::Internal(message) => {
            Some(Failure::new(FailureKind::InternalError, check, message))
        }
    }
}
