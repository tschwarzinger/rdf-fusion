//! Compares sequences of updates with an in-memory set of quads.

use crate::case::{Minimize, Part, write_section};
use crate::engine::{EngineSpec, OpenedStore, Storage};
use crate::extension::Extensions;
use crate::failure::{Failure, FailureKind};
use crate::generate::data::{PROLOGUE, Vocabulary, parse_quad};
use crate::generate::smith;
use crate::generate::text::QueryTraits;
use crate::generate::update::update_operation;
use crate::oracle::{EvaluationError, Oxigraph, convert_error, use_canonical_literals};
use crate::rng::Rng;
use crate::targets::internal_error;
use crate::targets::query::{engines_from_items, engines_to_items};
use object_store::memory::InMemory;
use oxigraph::model::{GraphName, NamedOrBlankNode, Quad};
use rdf_fusion::store::Store;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};
use std::sync::Arc;

/// A step of a sequence of updates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Step {
    /// Executes a SPARQL update.
    Update(String),
    /// Inserts quads in N-Quads syntax with a single transaction.
    Extend(Vec<String>),
    /// Inserts a quad in N-Quads syntax.
    Insert(String),
    /// Removes a quad in N-Quads syntax.
    Remove(String),
    /// Applies the log to the quad tables and compacts them.
    Optimize,
    /// Closes the store and opens it again.
    Reopen,
}

/// A sequence of updates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UpdateCase {
    pub steps: Vec<Step>,
    pub engines: Vec<EngineSpec>,
}

impl UpdateCase {
    /// Generates a case.
    pub fn generate(rng: &mut Rng, extensions: &Extensions) -> Self {
        let vocabulary = Vocabulary::new(extensions);
        let mut steps = Vec::new();
        for _ in 0..rng.between(1, 12) {
            steps.push(match rng.below(20) {
                0..=8 => Step::Update(update_operation(rng, extensions)),
                9 => match smith::update(rng) {
                    Some(update) => Step::Update(update),
                    None => continue,
                },
                10..=12 => {
                    let quads = vocabulary.dataset(rng);
                    Step::Extend(quads.iter().map(ToString::to_string).collect())
                }
                13 => Step::Insert(vocabulary.quad(rng).to_string()),
                14 => Step::Remove(vocabulary.quad(rng).to_string()),
                15..=17 => Step::Optimize,
                _ => Step::Reopen,
            });
        }
        // Oxigraph does not store lexical forms. Hence, both sides use the same ones.
        for step in &mut steps {
            match step {
                Step::Update(text) | Step::Insert(text) | Step::Remove(text) => {
                    *text = use_canonical_literals(text);
                }
                Step::Extend(quads) => {
                    for quad in quads {
                        *quad = use_canonical_literals(quad);
                    }
                }
                Step::Optimize | Step::Reopen => {}
            }
        }
        let engine = EngineSpec::random(rng, Storage::UPDATABLE);
        Self {
            steps,
            engines: vec![engine],
        }
    }

    /// Runs the case.
    pub async fn run(&self, extensions: &Extensions) -> Result<(), Failure> {
        let engine = self
            .engines
            .first()
            .cloned()
            .unwrap_or_else(EngineSpec::memory);
        let mut opened =
            OpenedStore::create(&engine, extensions, Arc::new(InMemory::new()))
                .await
                .map_err(|e| internal_error("create store", format!("{e:#}")))?;
        let mut expected = BTreeSet::new();

        for step in &self.steps {
            let store = &opened.store;
            match step {
                Step::Update(update) => {
                    let traits = QueryTraits::new(update);
                    let update = format!("{PROLOGUE}{update}");
                    if traits.nondeterministic
                        || extensions.lacks_reference(&update)
                        || traits.group_concat
                    {
                        continue;
                    }
                    if !run_update(store, &mut expected, &update, extensions).await? {
                        return Ok(());
                    }
                }
                Step::Extend(quads) => {
                    let quads = quads.iter().map(|q| parse_line(q)).collect::<Vec<_>>();
                    store
                        .extend(quads.iter().cloned())
                        .await
                        .map_err(|e| internal_error("extend", e))?;
                    expected.extend(quads.iter().map(ToString::to_string));
                }
                Step::Insert(quad) => {
                    let quad = parse_line(quad);
                    let inserted = store
                        .insert(&quad)
                        .await
                        .map_err(|e| internal_error("insert", e))?;
                    let expected = expected.insert(quad.to_string());
                    check_flag("insert", expected, inserted)?;
                }
                Step::Remove(quad) => {
                    let quad = parse_line(quad);
                    let removed = store
                        .remove(&quad)
                        .await
                        .map_err(|e| internal_error("remove", e))?;
                    let expected = expected.remove(&quad.to_string());
                    check_flag("remove", expected, removed)?;
                }
                Step::Optimize => store
                    .optimize()
                    .await
                    .map_err(|e| internal_error("optimize", e))?,
                Step::Reopen => {
                    opened = opened
                        .reopen()
                        .await
                        .map_err(|e| internal_error("reopen", format!("{e:#}")))?;
                }
            }
            check_store(&opened.store, &expected, step).await?;
        }
        Ok(())
    }
}

/// Executes an update on both sides. Returns `false` if the remaining steps must be skipped.
async fn run_update(
    store: &Store,
    expected: &mut BTreeSet<String>,
    update: &str,
    extensions: &Extensions,
) -> Result<bool, Failure> {
    let quads = expected.iter().map(|q| parse_line(q)).collect::<Vec<_>>();
    let oxigraph =
        Oxigraph::new(&quads, extensions).map_err(|e| internal_error("oxigraph", e))?;
    let reference = oxigraph.update(update);
    let actual = store.update(update).await.map_err(|e| convert_error(&e));
    match (&reference, actual) {
        (_, Err(EvaluationError::Unsupported(_))) => return Ok(false),
        (Err(EvaluationError::Syntax(error)), Ok(())) => {
            return Err(Failure::new(
                FailureKind::Acceptance,
                "invalid",
                format!("accepted an invalid update: {error}"),
            ));
        }
        (Ok(()), Err(EvaluationError::Syntax(error))) => {
            return Err(Failure::new(
                FailureKind::Acceptance,
                "valid",
                format!("rejected a valid update: {error}"),
            ));
        }
        // Operations on graphs that do not exist may fail. The state after an error in the middle
        // of a request is not defined. Oxigraph also stores empty graphs, so it can succeed.
        (_, Err(EvaluationError::Internal(message)))
            if message.contains("does not exist")
                || message.contains("already exists") =>
        {
            return Ok(false);
        }
        (_, Err(EvaluationError::Internal(message))) => {
            return Err(internal_error("update", message));
        }
        (Err(_), _) => return Ok(false),
        (Ok(()), Ok(())) => {}
    }

    let quads = oxigraph
        .quads()
        .map_err(|e| internal_error("oxigraph", e))?;
    let is_new = |quad: &Quad| matches!(&quad.subject, NamedOrBlankNode::BlankNode(node) if !["x", "y", "z"].contains(&node.as_str()));
    if quads.iter().any(is_new) {
        // The new blank nodes have different labels, so the sets cannot be compared anymore.
        let len = store.len().await.map_err(|e| internal_error("len", e))?;
        if len != quads.len() {
            return Err(Failure::new(
                FailureKind::WrongResult,
                "update",
                format!("expected {} quads, but got {len}\n{update}", quads.len()),
            ));
        }
        return Ok(false);
    }
    *expected = quads.iter().map(ToString::to_string).collect();
    Ok(true)
}

/// Compares the content of the store with the expected quads.
async fn check_store(
    store: &Store,
    expected: &BTreeSet<String>,
    step: &Step,
) -> Result<(), Failure> {
    let stream = store
        .stream()
        .await
        .map_err(|e| internal_error("stream", e))?;
    let quads = stream
        .try_collect_to_vec()
        .await
        .map_err(|e| internal_error("stream", e))?;
    let actual = quads
        .iter()
        .map(ToString::to_string)
        .collect::<BTreeSet<_>>();

    let wrong_result = |message: String| {
        Err(Failure::new(
            FailureKind::WrongResult,
            "quads",
            format!("{message}\nafter {step:?}"),
        ))
    };
    if actual != *expected {
        let missing = expected.difference(&actual).cloned().collect::<Vec<_>>();
        let unexpected = actual.difference(expected).cloned().collect::<Vec<_>>();
        return wrong_result(format!("missing: {missing:?}\nunexpected: {unexpected:?}"));
    }
    if actual.len() != quads.len() {
        return wrong_result("the store returned duplicate quads".to_owned());
    }
    let len = store.len().await.map_err(|e| internal_error("len", e))?;
    if len != expected.len() {
        return wrong_result(format!("len() is {len} instead of {}", expected.len()));
    }

    let graphs = store
        .named_graphs()
        .await
        .map_err(|e| internal_error("named graphs", e))?
        .iter()
        .map(ToString::to_string)
        .collect::<BTreeSet<_>>();
    for quad in &quads {
        if quad.graph_name != GraphName::DefaultGraph
            && !graphs.contains(&quad.graph_name.to_string())
        {
            return wrong_result(format!("{} is not a named graph", quad.graph_name));
        }
    }
    store
        .validate()
        .await
        .map_err(|e| internal_error("validate", e))
}

fn check_flag(check: &str, expected: bool, actual: Option<bool>) -> Result<(), Failure> {
    match actual {
        Some(actual) if actual != expected => Err(Failure::new(
            FailureKind::WrongResult,
            check,
            format!("{check} returned {actual} instead of {expected}"),
        )),
        _ => Ok(()),
    }
}

fn parse_line(quad: &str) -> Quad {
    parse_quad(&format!("{quad} ."))
}

impl Minimize for UpdateCase {
    fn parts(&self) -> Vec<Part> {
        let mut result = vec![
            Part::Items(engines_to_items(&self.engines)),
            Part::Items(
                self.steps
                    .iter()
                    .map(|step| serde_json::to_string(step).expect("Can be serialized"))
                    .collect(),
            ),
        ];
        for step in &self.steps {
            result.push(match step {
                Step::Update(update) => Part::Sparql(update.clone()),
                Step::Extend(quads) => Part::Items(quads.clone()),
                _ => Part::Items(Vec::new()),
            });
        }
        result
    }

    fn with_part(&self, index: usize, part: Part) -> Option<Self> {
        let mut result = self.clone();
        match (index, part) {
            (0, Part::Items(engines)) => result.engines = engines_from_items(&engines)?,
            (1, Part::Items(steps)) => {
                result.steps = steps
                    .iter()
                    .map(|step| serde_json::from_str(step).ok())
                    .collect::<Option<_>>()?;
            }
            (_, part) => match (result.steps.get_mut(index - 2)?, part) {
                (Step::Update(update), Part::Sparql(text)) => *update = text,
                (Step::Extend(quads), Part::Items(items)) => *quads = items,
                _ => return None,
            },
        }
        Some(result)
    }
}

impl Display for UpdateCase {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_section(
            f,
            "Steps",
            self.steps.iter().map(|step| format!("{step:?}")),
        )?;
        write_section(f, "Engines", &self.engines)
    }
}
