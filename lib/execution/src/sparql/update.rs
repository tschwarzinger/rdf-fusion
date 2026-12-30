use crate::RdfFusionContext;
use crate::results::QueryResults;
use crate::sparql::QueryEvaluationError;
use crate::sparql::{
    QueryOptions, UpdateExplanation, UpdateOperationExplanation, UpdateOptions,
    evaluate_query_with_snapshot, plan_query_with_snapshot,
};
use datafusion::arrow::array::{
    Array, ArrayRef, RecordBatch, StringBuilder, StructArray,
};
use datafusion::common::instant::Instant;
use datafusion::dataframe::DataFrame;
use futures::{StreamExt, TryStreamExt};
use oxrdfio::RdfParser;
use sparesults::QuerySolution as OxQuerySolution;

use rdf_fusion_common::DFResult;
use rdf_fusion_common::sparql::{GraphNamePattern, GroundQuadPattern, QuadPattern};
use rdf_fusion_common::sparql::{
    GraphTarget, QueryOutputType, RdfFusionQuery, RdfFusionUpdate, UpdateOperation,
};
use rdf_fusion_common::{
    BlankNode, GraphName, NamedNodePattern, Quad, Term, TermPattern,
};

use rdf_fusion_encoding::plain_term::{
    PlainTermArray, PlainTermEncodingField, PlainTermType,
};
use rdf_fusion_encoding::quads_to_plain_term_dataframe;
use rdf_fusion_extensions::storage::graph_target_to_plain_term_dataframe;
use rdf_fusion_storage::rdf_files::BlankNodeRenamer;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use tokio_util::io::StreamReader;

/// Plans a SPARQL `UPDATE` without executing or committing any changes.
pub async fn explain_update(
    ctx: &RdfFusionContext,
    update: &RdfFusionUpdate,
    _options: UpdateOptions,
) -> Result<UpdateExplanation, QueryEvaluationError> {
    let state = ctx.session_context().state();
    // Begin a transaction without committing it so read-only storages fail consistently.
    let transaction = ctx.storage().begin_transaction(&state).await?;

    let mut operations = Vec::with_capacity(update.operations().len());
    for operation in update.operations() {
        let query_explanation = match operation {
            UpdateOperation::DeleteInsert { pattern, .. } => {
                let query =
                    RdfFusionQuery::new(pattern.clone(), QueryOutputType::Solutions);
                let snapshot = transaction.snapshot().await?;
                let explanation = plan_query_with_snapshot(
                    ctx,
                    &query,
                    QueryOptions::default(),
                    snapshot,
                )
                .await?;
                Some(explanation)
            }
            UpdateOperation::InsertData { .. }
            | UpdateOperation::DeleteData { .. }
            | UpdateOperation::Load { .. }
            | UpdateOperation::Clear { .. }
            | UpdateOperation::Drop { .. }
            | UpdateOperation::Create { .. } => None,
        };

        operations.push(UpdateOperationExplanation {
            operation: operation.clone(),
            query_explanation,
            execution_latency: None,
        });
    }

    Ok(UpdateExplanation {
        operations,
        commit_latency: None,
        execution_latency: None,
    })
}

/// Implements the SPARQL `UPDATE` query and returns its [`UpdateExplanation`].
pub async fn evaluate_update(
    ctx: &RdfFusionContext,
    update: &RdfFusionUpdate,
    _options: UpdateOptions,
) -> Result<UpdateExplanation, QueryEvaluationError> {
    let update_start = Instant::now();
    let state = ctx.session_context().state();
    let transaction = ctx.storage().begin_transaction(&state).await?;
    let mut operations = Vec::with_capacity(update.operations().len());

    for operation in update.operations() {
        let op_start = Instant::now();
        let mut query_explanation = None;

        match operation {
            UpdateOperation::InsertData { quads } => {
                // Each execution of `INSERT DATA` must produce fresh blank nodes so that repeated
                // executions (or labels matching existing store blank nodes) do not collide.
                let quads =
                    rename_blank_nodes_in_batch(quads, &BlankNodeRenamer::new_random())?;
                let df = ctx.session_context().read_batch(quads)?;
                transaction.insert(df).await?;
            }
            UpdateOperation::DeleteData { quads } => {
                let df = ctx.session_context().read_batch(quads.clone())?;
                transaction.remove(df).await?;
            }
            UpdateOperation::DeleteInsert {
                delete,
                insert,
                pattern,
            } => {
                let query =
                    RdfFusionQuery::new(pattern.clone(), QueryOutputType::Solutions);
                let snapshot = transaction.snapshot().await?;
                let (results, explanation) = evaluate_query_with_snapshot(
                    ctx,
                    &query,
                    QueryOptions::default(),
                    snapshot,
                )
                .await?;
                query_explanation = Some(explanation);

                if let QueryResults::Solutions(mut solutions) = results {
                    let mut delete_substituter = QuadPatternSubstituter::new(
                        delete
                            .iter()
                            .map(ground_quad_pattern_to_quad_pattern)
                            .collect(),
                    );
                    let mut insert_substituter =
                        QuadPatternSubstituter::new(insert.clone());

                    let mut deleted_quads = Vec::new();
                    let mut inserted_quads = Vec::new();
                    while let Some(solution) = solutions.next().await {
                        let solution = solution?;

                        deleted_quads.extend(delete_substituter.substitute(&solution));
                        inserted_quads.extend(insert_substituter.substitute(&solution));
                    }

                    if !deleted_quads.is_empty() {
                        let df = quads_to_plain_term_dataframe(
                            ctx.session_context(),
                            &deleted_quads,
                        );
                        transaction.remove(df).await?;
                    }

                    if !inserted_quads.is_empty() {
                        let df = quads_to_plain_term_dataframe(
                            ctx.session_context(),
                            &inserted_quads,
                        );
                        transaction.insert(df).await?;
                    }
                }
            }
            UpdateOperation::Load {
                source,
                destination,
                silent,
            } => {
                let res = async {
                    let response = reqwest::get(source.as_str()).await.map_err(|e| {
                        QueryEvaluationError::InternalError(e.to_string())
                    })?;
                    let format = response
                        .headers()
                        .get(reqwest::header::CONTENT_TYPE)
                        .and_then(|ct| ct.to_str().ok())
                        .and_then(|ct: &str| {
                            rdf_fusion_common::RdfFormat::from_media_type(ct)
                        })
                        .or_else(|| {
                            rdf_fusion_common::RdfFormat::from_extension(
                                source.as_str().rsplit_once('.')?.1,
                            )
                        })
                        .unwrap_or(rdf_fusion_common::RdfFormat::Turtle);

                    let stream = response.bytes_stream().map_err(io::Error::other);
                    let reader = StreamReader::new(stream);
                    let mut parser = RdfParser::from_format(format)
                        .with_base_iri(source.as_str())
                        .map_err(|err| {
                            QueryEvaluationError::InternalError(format!(
                                "Invalid source IRI: {err} {source}"
                            ))
                        })?
                        .for_tokio_async_reader(reader);

                    let mut quads = Vec::new();
                    let destination = destination.clone();

                    while let Some(quad) = parser.next().await {
                        let mut quad =
                            quad.map_err(QueryEvaluationError::GraphParsing)?;
                        if !format.supports_datasets()
                            || matches!(quad.graph_name, GraphName::DefaultGraph)
                        {
                            quad.graph_name = destination.clone();
                        }
                        quads.push(quad);

                        if quads.len() >= 1000 {
                            let df = quads_to_plain_term_dataframe(
                                ctx.session_context(),
                                &quads,
                            );
                            transaction.insert(df).await?;
                            quads.clear();
                        }
                    }

                    if !quads.is_empty() {
                        let df =
                            quads_to_plain_term_dataframe(ctx.session_context(), &quads);
                        transaction.insert(df).await?;
                    }
                    Ok::<(), QueryEvaluationError>(())
                }
                .await;

                if let Err(e) = res
                    && !silent
                {
                    return Err(e);
                }
            }
            UpdateOperation::Clear { silent, graph } => {
                let df = create_graph_target_dataframe(ctx, transaction.as_ref(), graph)
                    .await?;
                let res = transaction.clear_graph(df).await;
                if let Err(e) = res
                    && !silent
                {
                    return Err(QueryEvaluationError::Storage(e));
                }
            }
            UpdateOperation::Drop { silent, graph } => {
                let df = create_graph_target_dataframe(ctx, transaction.as_ref(), graph)
                    .await?;
                let res = transaction.drop_graph(df).await;
                if let Err(e) = res
                    && !silent
                {
                    return Err(QueryEvaluationError::Storage(e));
                }
            }
            UpdateOperation::Create { silent, graph } => {
                let df = create_graph_target_dataframe(
                    ctx,
                    transaction.as_ref(),
                    &GraphTarget::NamedNode(graph.clone()),
                )
                .await?;
                let res = transaction
                    .create_named_graph(df)
                    .await
                    .map_err(QueryEvaluationError::Storage)?;
                if let Some(false) = res
                    && !silent
                {
                    return Err(QueryEvaluationError::GraphAlreadyExists(graph.clone()));
                }
            }
        }

        operations.push(UpdateOperationExplanation {
            operation: operation.clone(),
            query_explanation,
            execution_latency: Some(op_start.elapsed()),
        });
    }

    let commit_start = Instant::now();
    transaction.commit().await?;
    let commit_latency = commit_start.elapsed();

    Ok(UpdateExplanation {
        operations,
        commit_latency: Some(commit_latency),
        execution_latency: Some(update_start.elapsed()),
    })
}

/// Renames all blank nodes in a plain-term encoded quads [`RecordBatch`].
///
/// Columns that do not contain any blank nodes are reused without copying.
fn rename_blank_nodes_in_batch(
    batch: &RecordBatch,
    renamer: &BlankNodeRenamer,
) -> DFResult<RecordBatch> {
    let mut columns = Vec::with_capacity(batch.num_columns());
    let mut any_changed = false;
    for col in batch.columns() {
        let renamed = rename_blank_nodes_in_column(col, renamer)?;
        any_changed |= !Arc::ptr_eq(col, &renamed);
        columns.push(renamed);
    }
    if !any_changed {
        return Ok(batch.clone());
    }
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

fn rename_blank_nodes_in_column(
    column: &ArrayRef,
    renamer: &BlankNodeRenamer,
) -> DFResult<ArrayRef> {
    let plain_terms = PlainTermArray::try_from(Arc::clone(column))?;
    let parts = plain_terms.as_parts();
    let blank_node_type = i8::from(PlainTermType::BlankNode);

    let has_blank_nodes = (0..parts.term_type.len()).any(|i| {
        parts.struct_array.is_valid(i)
            && parts.term_type.is_valid(i)
            && parts.term_type.value(i) == blank_node_type
    });
    if !has_blank_nodes {
        return Ok(Arc::clone(column));
    }

    let mut builder =
        StringBuilder::with_capacity(parts.value.len(), parts.value.values().len());
    for i in 0..parts.value.len() {
        if !parts.value.is_valid(i) {
            builder.append_null();
        } else if parts.struct_array.is_valid(i)
            && parts.term_type.is_valid(i)
            && parts.term_type.value(i) == blank_node_type
        {
            let renamed = renamer.rename_label(parts.value.value(i));
            builder.append_value(renamed.as_str());
        } else {
            builder.append_value(parts.value.value(i));
        }
    }

    let mut child_columns = parts.struct_array.columns().to_vec();
    child_columns[PlainTermEncodingField::Value.index()] = Arc::new(builder.finish());
    let renamed = StructArray::try_new(
        parts.struct_array.fields().clone(),
        child_columns,
        parts.struct_array.nulls().cloned(),
    )?;
    Ok(Arc::new(renamed))
}

async fn create_graph_target_dataframe(
    ctx: &RdfFusionContext,
    transaction: &dyn rdf_fusion_extensions::storage::QuadStorageTransaction,
    graph: &GraphTarget,
) -> Result<DataFrame, QueryEvaluationError> {
    let snapshot = transaction
        .snapshot()
        .await
        .map_err(QueryEvaluationError::Storage)?;

    graph_target_to_plain_term_dataframe(
        ctx.session_context(),
        ctx.storage().properties().encoding(),
        snapshot.as_ref(),
        &graph.clone().into(),
    )
    .await
    .map_err(QueryEvaluationError::Storage)
}

struct QuadPatternSubstituter {
    templates: Vec<QuadPattern>,
    bnodes: HashMap<BlankNode, BlankNode>,
}

impl QuadPatternSubstituter {
    fn new(templates: Vec<QuadPattern>) -> Self {
        Self {
            templates,
            bnodes: HashMap::new(),
        }
    }

    fn substitute(&mut self, solution: &OxQuerySolution) -> Vec<Quad> {
        let mut result = Vec::with_capacity(self.templates.len());
        for template in &self.templates {
            if let Some(quad) =
                instantiate_quad_pattern(template, solution, &mut self.bnodes)
            {
                result.push(quad);
            }
        }
        self.bnodes.clear();
        result
    }
}

fn ground_quad_pattern_to_quad_pattern(pattern: &GroundQuadPattern) -> QuadPattern {
    QuadPattern {
        subject: ground_term_pattern_to_term_pattern(&pattern.subject),
        predicate: pattern.predicate.clone(),
        object: ground_term_pattern_to_term_pattern(&pattern.object),
        graph_name: pattern.graph_name.clone(),
    }
}

fn ground_term_pattern_to_term_pattern(
    pattern: &rdf_fusion_common::sparql::GroundTermPattern,
) -> TermPattern {
    match pattern {
        rdf_fusion_common::sparql::GroundTermPattern::NamedNode(n) => {
            TermPattern::NamedNode(n.clone())
        }
        rdf_fusion_common::sparql::GroundTermPattern::Literal(l) => {
            TermPattern::Literal(l.clone())
        }
        rdf_fusion_common::sparql::GroundTermPattern::Variable(v) => {
            TermPattern::Variable(v.clone())
        }
    }
}

fn instantiate_quad_pattern(
    pattern: &QuadPattern,
    solution: &OxQuerySolution,
    bnodes: &mut HashMap<BlankNode, BlankNode>,
) -> Option<Quad> {
    let subject = match &pattern.subject {
        TermPattern::NamedNode(n) => {
            rdf_fusion_common::NamedOrBlankNode::NamedNode(n.clone())
        }
        TermPattern::BlankNode(b) => {
            let bnode = bnodes.entry(b.clone()).or_default();
            rdf_fusion_common::NamedOrBlankNode::BlankNode(bnode.clone())
        }
        TermPattern::Variable(v) => match solution.get(v)? {
            Term::NamedNode(n) => {
                rdf_fusion_common::NamedOrBlankNode::NamedNode(n.clone())
            }
            Term::BlankNode(b) => {
                rdf_fusion_common::NamedOrBlankNode::BlankNode(b.clone())
            }
            Term::Literal(_) => return None,
        },
        TermPattern::Literal(_) => return None,
    };
    let predicate = match &pattern.predicate {
        NamedNodePattern::NamedNode(n) => n.clone(),
        NamedNodePattern::Variable(v) => match solution.get(v)? {
            Term::NamedNode(n) => n.clone(),
            _ => return None,
        },
    };
    let object = match &pattern.object {
        TermPattern::NamedNode(n) => Term::NamedNode(n.clone()),
        TermPattern::BlankNode(b) => {
            let bnode = bnodes.entry(b.clone()).or_default();
            Term::BlankNode(bnode.clone())
        }
        TermPattern::Literal(l) => Term::Literal(l.clone()),
        TermPattern::Variable(v) => solution.get(v)?.clone(),
    };
    let graph_name = match &pattern.graph_name {
        GraphNamePattern::NamedNode(n) => GraphName::NamedNode(n.clone()),
        GraphNamePattern::DefaultGraph => GraphName::DefaultGraph,
        GraphNamePattern::Variable(v) => match solution.get(v)? {
            Term::NamedNode(n) => GraphName::NamedNode(n.clone()),
            Term::BlankNode(b) => GraphName::BlankNode(b.clone()),
            Term::Literal(_) => return None,
        },
    };
    Some(Quad {
        subject,
        predicate,
        object,
        graph_name,
    })
}
