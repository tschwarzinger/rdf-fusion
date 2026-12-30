use crate::RdfFusionContext;
use crate::planner::RdfFusionPlanner;
use crate::results::{QueryResults, QuerySolutionStream, QueryTripleStream};
use crate::sparql::QueryEvaluationError;
use crate::sparql::{QueryExplanation, QueryOptions, QueryOutputType, RdfFusionQuery};
use datafusion::arrow::datatypes::Schema;
use datafusion::common::instant::Instant;
use datafusion::common::internal_err;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::SessionState;
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_expr_common::metrics::Time;
use datafusion::physical_plan::execute_stream;
use futures::StreamExt;
use rdf_fusion_common::{DFResult, MeasurePoll, Variable, is_blank_node_column_name};
use rdf_fusion_encoding::object_id::ObjectIdEncodingRef;
use rdf_fusion_extensions::storage::QuadStorageSnapshot;
use rdf_fusion_logical::encoding::object_id::resolve_object_id_constants;
use std::sync::Arc;
use std::time::Duration;

/// Evaluates a SPARQL query and returns the results along with execution information.
///
/// Most users should refrain from directly using this function, as there are higher-level
/// abstractions that provide APIs for querying.
pub async fn evaluate_query(
    ctx: &RdfFusionContext,
    query: &RdfFusionQuery,
    options: QueryOptions,
) -> Result<(QueryResults, QueryExplanation), QueryEvaluationError> {
    evaluate_query_with_snapshot(ctx, query, options, ctx.storage().snapshot().await?)
        .await
}

/// Evaluates a SPARQL query over a specific snapshot and returns the results along with execution
/// information.
pub async fn evaluate_query_with_snapshot(
    ctx: &RdfFusionContext,
    query: &RdfFusionQuery,
    _options: QueryOptions,
    snapshot: Arc<dyn QuadStorageSnapshot>,
) -> Result<(QueryResults, QueryExplanation), QueryEvaluationError> {
    let session_state = QueryPlanningState {
        state: ctx.session_context().state(),
        planner: RdfFusionPlanner::new_with_snapshot(ctx.create_view(), snapshot),
        object_id_encoding: ctx.encodings().object_id().cloned(),
    };

    match query.output_type() {
        QueryOutputType::Solutions => {
            let (stream, explanation) = Box::pin(logical_plan_to_stream(
                session_state,
                query.logical_plan().clone(),
            ))
            .await?;
            Ok((QueryResults::Solutions(stream), explanation))
        }
        QueryOutputType::Graph => {
            let (stream, explanation) = Box::pin(logical_plan_to_record_batch_stream(
                session_state,
                query.logical_plan().clone(),
            ))
            .await?;
            Ok((
                QueryResults::Graph(QueryTripleStream::try_new(stream)?),
                explanation,
            ))
        }
        QueryOutputType::Boolean => {
            let (mut stream, explanation) =
                Box::pin(logical_plan_to_record_batch_stream(
                    session_state,
                    query.logical_plan().clone(),
                ))
                .await?;
            let mut has_solution = false;
            while let Some(batch) = stream.next().await {
                if batch?.num_rows() > 0 {
                    has_solution = true;
                    break;
                }
            }
            Ok((QueryResults::Boolean(has_solution), explanation))
        }
    }
}

/// Plans a SPARQL query over a specific snapshot without executing it and returns its
/// [`QueryExplanation`].
pub async fn plan_query_with_snapshot(
    ctx: &RdfFusionContext,
    query: &RdfFusionQuery,
    _options: QueryOptions,
    snapshot: Arc<dyn QuadStorageSnapshot>,
) -> Result<QueryExplanation, QueryEvaluationError> {
    let session_state = QueryPlanningState {
        state: ctx.session_context().state(),
        planner: RdfFusionPlanner::new_with_snapshot(ctx.create_view(), snapshot),
        object_id_encoding: ctx.encodings().object_id().cloned(),
    };

    Box::pin(plan_logical_plan(
        session_state,
        query.logical_plan().clone(),
    ))
    .await
}

/// The state that is required for planning and executing a single query.
struct QueryPlanningState {
    /// The session state of the query. Like DataFusion's [`SessionContext`], each query uses a
    /// clone of the session state, which carries per-query state (e.g., the alias generator).
    ///
    /// [`SessionContext`]: datafusion::prelude::SessionContext
    state: SessionState,
    /// The planner that uses the snapshot of the query.
    planner: RdfFusionPlanner,
    /// Optional object ID encoding for resolving constant term comparisons.
    object_id_encoding: Option<ObjectIdEncodingRef>,
}

/// Plans a [`LogicalPlan`] into an [`ExecutionPlan`](datafusion::physical_plan::ExecutionPlan)
/// and returns its [`QueryExplanation`].
async fn plan_logical_plan(
    planning_state: QueryPlanningState,
    logical_plan: LogicalPlan,
) -> Result<QueryExplanation, QueryEvaluationError> {
    let QueryPlanningState {
        state,
        planner,
        object_id_encoding,
    } = planning_state;

    let planning_compute = Time::new();
    let handle = planning_compute.timer();

    let planning_time_start = Instant::now();
    let analyzed_plan = analyze(&state, logical_plan.clone())?;
    drop(handle); // Add synchronous computation to the planning time

    let resolved_plan = if let Some(encoding) = object_id_encoding.as_deref() {
        let resolve_future = resolve_object_id_constants(analyzed_plan, encoding);
        MeasurePoll {
            inner: Box::pin(resolve_future),
            time_metric: planning_compute.clone(),
        }
        .await?
    } else {
        analyzed_plan
    };

    let handle = planning_compute.timer();
    let optimized_plan = state
        .optimizer()
        .optimize(resolved_plan, &state, |_, _| {})?;
    drop(handle); // Add synchronous computation to the planning time

    let physical_plan_future = planner.create_physical_plan(&optimized_plan, &state);
    let physical_plan = MeasurePoll {
        inner: Box::pin(physical_plan_future),
        time_metric: planning_compute.clone(),
    }
    .await?;

    let planning_compute_nanos =
        u64::try_from(planning_compute.value()).unwrap_or(u64::MAX);
    Ok(QueryExplanation {
        planning_latency: planning_time_start.elapsed(),
        planning_compute: Duration::from_nanos(planning_compute_nanos),
        initial_logical_plan: logical_plan,
        optimized_logical_plan: optimized_plan,
        execution_plan: physical_plan,
    })
}

/// Plans and executes a LogicalPlan into a raw DataFusion [`SendableRecordBatchStream`].
async fn logical_plan_to_record_batch_stream(
    planning_state: QueryPlanningState,
    logical_plan: LogicalPlan,
) -> Result<(SendableRecordBatchStream, QueryExplanation), QueryEvaluationError> {
    let task = planning_state.state.task_ctx();
    let explanation = plan_logical_plan(planning_state, logical_plan).await?;
    let batch_record_stream =
        execute_stream(Arc::clone(&explanation.execution_plan), task)?;
    Ok((batch_record_stream, explanation))
}

/// Converts a LogicalPlan to a stream of query solutions.
async fn logical_plan_to_stream(
    planning_state: QueryPlanningState,
    logical_plan: LogicalPlan,
) -> Result<(QuerySolutionStream, QueryExplanation), QueryEvaluationError> {
    let (batch_record_stream, explanation) =
        logical_plan_to_record_batch_stream(planning_state, logical_plan).await?;
    let variables = create_variables(&batch_record_stream.schema());
    let stream = QuerySolutionStream::try_new(variables, batch_record_stream)?;
    Ok((stream, explanation))
}

#[allow(clippy::expect_used)]
fn create_variables(schema: &Schema) -> Arc<[Variable]> {
    schema
        .fields()
        .iter()
        .filter(|f| !is_blank_node_column_name(f.name()))
        .map(|f| Variable::new(f.name()).expect("Variables already checked."))
        .collect::<Vec<_>>()
        .into()
}

/// The rules of DataFusion's default analyzer, which RDF Fusion's sessions use.
const DEFAULT_ANALYZER_RULES: [&str; 2] = ["resolve_grouping_function", "type_coercion"];

/// Runs DataFusion's analyzer on `plan`, unless it can be skipped.
///
/// The plans created for SPARQL queries are already analyzed: the logical plan builder creates
/// expressions whose types match the signatures of the functions (such that type coercion has
/// nothing to do) and SPARQL has no `GROUPING` function. Hence, if the session uses DataFusion's
/// default analyzer, release builds skip the analyzer. Debug builds (including all tests) run the
/// analyzer and fail if it changes the plan.
fn analyze(state: &SessionState, plan: LogicalPlan) -> DFResult<LogicalPlan> {
    let analyzer = state.analyzer();
    let is_default_analyzer = analyzer.function_rewrites.is_empty()
        && analyzer
            .rules
            .iter()
            .map(|rule| rule.name())
            .eq(DEFAULT_ANALYZER_RULES);
    if !is_default_analyzer {
        return analyzer.execute_and_check(plan, state.config_options(), |_, _| {});
    }
    if !cfg!(debug_assertions) {
        return Ok(plan);
    }

    let analyzed =
        analyzer.execute_and_check(plan.clone(), state.config_options(), |_, _| {})?;
    if analyzed != plan {
        return internal_err!(
            "The analyzer changes the plan of a SPARQL query, which is skipped in release builds.\n\nBefore:\n{}\n\nAfter:\n{}",
            plan.display_indent(),
            analyzed.display_indent()
        );
    }
    Ok(plan)
}
