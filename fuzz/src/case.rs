//! The cases of all targets.

use crate::extension::Extensions;
use crate::failure::{Failure, FailureKind};
use crate::generate::data::parse_quad;
use crate::panics::PanicRecorder;
use crate::rng::Rng;
use crate::targets::cli::CliCase;
use crate::targets::corruption::CorruptionCase;
use crate::targets::http::HttpCase;
use crate::targets::metamorphic::MetamorphicCase;
use crate::targets::parser::ParserCase;
use crate::targets::query::QueryCase;
use crate::targets::rdf::RdfCase;
use crate::targets::update::UpdateCase;
use clap::ValueEnum;
use futures::FutureExt;
use oxigraph::model::Quad;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use std::panic::AssertUnwindSafe;

/// What is fuzzed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, ValueEnum, Serialize, Deserialize)]
pub enum Target {
    /// Arbitrary, mutated, and deeply nested queries and updates.
    Parser,
    /// Queries that are compared with Oxigraph and between the configurations of RDF Fusion.
    Query,
    /// Queries that must return the same results after a rewriting.
    Metamorphic,
    /// Sequences of updates that are compared with a set of quads.
    Update,
    /// Malformed RDF documents.
    Rdf,
    /// Malformed HTTP requests.
    Http,
    /// Truncated and corrupt storage files.
    Corruption,
    /// The `rdf-fusion` binary, including its HTTP server.
    Cli,
}

impl Target {
    /// The targets that only need this library (i.e., all except for [`Target::Cli`]).
    pub const IN_PROCESS: &[Target] = &[
        Target::Parser,
        Target::Query,
        Target::Metamorphic,
        Target::Update,
        Target::Rdf,
        Target::Http,
        Target::Corruption,
    ];
}

/// A generated input with everything that is necessary to reproduce a failure.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Case {
    Parser(ParserCase),
    Query(QueryCase),
    Metamorphic(MetamorphicCase),
    Update(UpdateCase),
    Rdf(RdfCase),
    Http(HttpCase),
    Corruption(CorruptionCase),
    Cli(CliCase),
}

/// A part of a case that can be minimized independently.
#[derive(Debug, Clone, PartialEq)]
pub enum Part {
    /// Items that can be removed.
    Items(Vec<String>),
    /// SPARQL text.
    Sparql(String),
    /// Text in any language.
    Text(String),
}

/// Implements minimization for a case.
pub trait Minimize: Sized {
    /// Returns the parts of the case.
    fn parts(&self) -> Vec<Part>;

    /// Returns the case with the part at `index` replaced. Returns [`None`] if the part is not
    /// valid.
    fn with_part(&self, index: usize, part: Part) -> Option<Self>;
}

macro_rules! for_each_case {
    ($self:expr, $case:ident => $body:expr) => {
        match $self {
            Case::Parser($case) => $body,
            Case::Query($case) => $body,
            Case::Metamorphic($case) => $body,
            Case::Update($case) => $body,
            Case::Rdf($case) => $body,
            Case::Http($case) => $body,
            Case::Corruption($case) => $body,
            Case::Cli($case) => $body,
        }
    };
}

impl Case {
    /// Generates the case for a seed.
    pub fn generate(target: Target, seed: u64, extensions: &Extensions) -> Self {
        let rng = &mut Rng::new(seed);
        match target {
            Target::Parser => Self::Parser(ParserCase::generate(rng, extensions)),
            Target::Query => Self::Query(QueryCase::generate(rng, extensions)),
            Target::Metamorphic => {
                Self::Metamorphic(MetamorphicCase::generate(rng, extensions))
            }
            Target::Update => Self::Update(UpdateCase::generate(rng, extensions)),
            Target::Rdf => Self::Rdf(RdfCase::generate(rng, extensions)),
            Target::Http => Self::Http(HttpCase::generate(rng, extensions)),
            Target::Corruption => {
                Self::Corruption(CorruptionCase::generate(rng, extensions))
            }
            Target::Cli => Self::Cli(CliCase::generate(rng, extensions)),
        }
    }

    /// Returns the target of the case.
    pub fn target(&self) -> Target {
        match self {
            Case::Parser(_) => Target::Parser,
            Case::Query(_) => Target::Query,
            Case::Metamorphic(_) => Target::Metamorphic,
            Case::Update(_) => Target::Update,
            Case::Rdf(_) => Target::Rdf,
            Case::Http(_) => Target::Http,
            Case::Corruption(_) => Target::Corruption,
            Case::Cli(_) => Target::Cli,
        }
    }

    /// Runs the case and returns the first failure.
    ///
    /// Panics are attributed to the case that is running, so only a single case can run at a time.
    pub async fn run(
        &self,
        extensions: &Extensions,
        panics: &PanicRecorder,
    ) -> Option<Failure> {
        panics.take();
        panics.take_caught();
        let future =
            for_each_case!(self, case => Box::pin(case.run(extensions)).boxed_local());
        let result = AssertUnwindSafe(future).catch_unwind().await;
        // Prefer panics, as they are often the reason for other failures.
        let panic = panics
            .take()
            .map(|message| Failure::new(FailureKind::Panic, "panic", message));
        panic.or_else(|| match result {
            Ok(Ok(())) => None,
            Ok(Err(failure)) => Some(failure),
            Err(_) => {
                let message = panics.take_caught();
                let message = message.unwrap_or_else(|| "unknown panic".to_owned());
                Some(Failure::new(FailureKind::Panic, "panic", message))
            }
        })
    }

    /// Returns the parts of the case that can be minimized.
    pub fn parts(&self) -> Vec<Part> {
        for_each_case!(self, case => case.parts())
    }

    /// Returns the case with a part replaced.
    pub fn with_part(&self, index: usize, part: Part) -> Option<Self> {
        Some(match self {
            Case::Parser(case) => Case::Parser(case.with_part(index, part)?),
            Case::Query(case) => Case::Query(case.with_part(index, part)?),
            Case::Metamorphic(case) => Case::Metamorphic(case.with_part(index, part)?),
            Case::Update(case) => Case::Update(case.with_part(index, part)?),
            Case::Rdf(case) => Case::Rdf(case.with_part(index, part)?),
            Case::Http(case) => Case::Http(case.with_part(index, part)?),
            Case::Corruption(case) => Case::Corruption(case.with_part(index, part)?),
            Case::Cli(case) => Case::Cli(case.with_part(index, part)?),
        })
    }
}

impl Display for Case {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        for_each_case!(self, case => case.fmt(f))
    }
}

/// Parses quads that are stored as N-Quads lines.
pub fn parse_quads(lines: &[String]) -> Vec<Quad> {
    lines.iter().map(|line| parse_quad(line)).collect()
}

/// Converts quads to N-Quads lines.
pub fn quad_lines(quads: &[Quad]) -> Vec<String> {
    quads.iter().map(|quad| format!("{quad} .")).collect()
}

/// Writes a section with multiple lines.
pub fn write_section(
    f: &mut Formatter<'_>,
    title: &str,
    lines: impl IntoIterator<Item = impl Display>,
) -> std::fmt::Result {
    writeln!(f, "{title}:")?;
    for line in lines {
        writeln!(f, "  {line}")?;
    }
    Ok(())
}
