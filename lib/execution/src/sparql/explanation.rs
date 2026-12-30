use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use rdf_fusion_common::sparql::UpdateOperation;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug)]
#[allow(clippy::struct_field_names)]
pub struct QueryExplanation {
    /// The latency of the query planning. This can differ from the planning time which is th.
    pub planning_latency: Duration,
    /// The compute time it took to compute the query plan.
    pub planning_compute: Duration,
    /// The initial logical plan created from the SPARQL query.
    pub initial_logical_plan: LogicalPlan,
    /// The optimized logical plan.
    pub optimized_logical_plan: LogicalPlan,
    /// A reference to the root node of the plan that was actually executed.
    pub execution_plan: Arc<dyn ExecutionPlan>,
}

/// Explains the planning (and optionally execution) of a SPARQL update.
#[derive(Debug)]
pub struct UpdateExplanation {
    /// Explanations for each operation in the update, in execution order.
    pub operations: Vec<UpdateOperationExplanation>,
    /// The time spent committing the transaction, if the update was executed.
    pub commit_latency: Option<Duration>,
    /// The total execution latency of the update (including commit), if the update was executed.
    pub execution_latency: Option<Duration>,
}

/// Explains a single operation within a SPARQL update.
#[derive(Debug)]
pub struct UpdateOperationExplanation {
    /// The update operation.
    pub operation: UpdateOperation,
    /// The query explanation for the `WHERE` pattern of a `DELETE`/`INSERT` operation, if any.
    pub query_explanation: Option<QueryExplanation>,
    /// The latency of executing this operation, if the update was executed.
    pub execution_latency: Option<Duration>,
}
