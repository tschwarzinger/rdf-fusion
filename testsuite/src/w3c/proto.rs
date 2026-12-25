use anyhow::{Context, Result, ensure};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::parquet::ParquetAccessPlan;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use rdf_fusion::execution::sparql::QueryExplanation;
use rdf_fusion::execution::{RdfFusionContext, RdfFusionPlanner};
use rdf_fusion::proto::{
    RdfFusionLogicalCodec, RdfFusionPhysicalCodec, logical_plan_from_bytes,
    logical_plan_to_bytes, physical_plan_from_bytes, physical_plan_to_bytes,
};
use rdf_fusion::storage::parquet::{ParquetQuadScanExec, RowGroupRows};
use rdf_fusion::store::Store;
use std::sync::Arc;

/// Checks that all plans of a query can be serialized to protobuf and that the deserialized plans
/// are equivalent.
pub(crate) async fn check_proto_round_trip(
    store: &Store,
    explanation: &QueryExplanation,
) -> Result<()> {
    check_logical_plan(store.context(), &explanation.initial_logical_plan)
        .context("Initial logical plan")?;
    check_logical_plan(store.context(), &explanation.optimized_logical_plan)
        .context("Optimized logical plan")?;
    check_physical_plan(store.context(), &explanation.optimized_logical_plan)
        .await
        .context("Physical plan")
}

fn check_logical_plan(context: &RdfFusionContext, plan: &LogicalPlan) -> Result<()> {
    let codec = RdfFusionLogicalCodec::new(context.create_view());
    let task_ctx = context.session_context().task_ctx();

    let bytes = logical_plan_to_bytes(plan, &codec).context("Serialization failed")?;
    let decoded = logical_plan_from_bytes(&bytes, &task_ctx, &codec)
        .context("Deserialization failed")?;
    ensure!(
        &decoded == plan && decoded.schema() == plan.schema(),
        "The deserialized plan differs.\n\nExpected:\n{}\n\nActual:\n{}",
        plan.display_indent_schema(),
        decoded.display_indent_schema(),
    );
    Ok(())
}

/// Physical plans cannot be compared directly. Hence, this compares their textual representation and
/// their results.
async fn check_physical_plan(
    context: &RdfFusionContext,
    logical_plan: &LogicalPlan,
) -> Result<()> {
    let state = context.session_context().state();
    let snapshot = context.storage().snapshot().await?;

    // The plan in the explanation has already been executed.
    let planner =
        RdfFusionPlanner::new_with_snapshot(context.create_view(), Arc::clone(&snapshot));
    let plan = planner.create_physical_plan(logical_plan, &state).await?;

    let codec =
        RdfFusionPhysicalCodec::new(context.create_view()).with_snapshot(snapshot);
    let bytes = physical_plan_to_bytes(Arc::clone(&plan), &codec)
        .context("Serialization failed")?;
    let decoded = physical_plan_from_bytes(&bytes, &state.task_ctx(), &codec)
        .context("Deserialization failed")?;

    ensure!(
        decoded.schema() == plan.schema(),
        "The schema of the deserialized plan differs.\n\nExpected:\n{:#?}\n\nActual:\n{:#?}",
        plan.schema(),
        decoded.schema()
    );
    let expected = display_plan(&plan);
    let actual = display_plan(&decoded);
    ensure!(
        expected == actual,
        "The deserialized plan differs.\n\nExpected:\n{expected}\n\nActual:\n{actual}"
    );

    // The text does not contain the results of the eager pruning. The predicates of the scans can
    // omit what has been proven by the pruning. Hence, losing them can lead to wrong results.
    ensure!(
        pruning_results(&plan)? == pruning_results(&decoded)?,
        "The pruning results of the deserialized plan differ.\n\nPlan:\n{expected}"
    );

    let expected_rows = sorted_rows(context, Arc::clone(&plan)).await?;
    let actual_rows = sorted_rows(context, Arc::clone(&decoded)).await?;
    let is_same = if is_volatile(logical_plan)? {
        expected_rows.len() == actual_rows.len()
    } else {
        expected_rows == actual_rows
    };
    ensure!(
        is_same,
        "The results of the deserialized plan differ.\n\nExpected:\n{}\n\nActual:\n{}\n\nPlan:\n{expected}",
        expected_rows.join("\n"),
        actual_rows.join("\n"),
    );

    // The filters of the deserialized plan are only updated if they are still shared between the
    // operators. The filters themselves cannot be compared, as the order of the values can differ.
    let expected = display_plan(&plan);
    let actual = display_plan(&decoded);
    ensure!(
        count_empty_dynamic_filters(&expected) == count_empty_dynamic_filters(&actual),
        "The dynamic filters of the deserialized plan differ.\n\nExpected:\n{expected}\n\nActual:\n{actual}"
    );
    Ok(())
}

fn count_empty_dynamic_filters(plan: &str) -> usize {
    plan.matches("DynamicFilter [ empty ]").count()
}

/// Returns the results of the eager pruning for all scanned files.
fn pruning_results(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<Vec<(Option<ParquetAccessPlan>, Option<RowGroupRows>)>> {
    let mut results = Vec::new();
    plan.apply(|node| {
        // Materialized scans are not children of the plan and are not executed again.
        if let Some(scan) = node.downcast_ref::<ParquetQuadScanExec>()
            && let Some(config) = scan
                .inner_scan()
                .data_source()
                .downcast_ref::<FileScanConfig>()
        {
            let files = config.file_groups.iter().flat_map(FileGroup::iter);
            results.extend(files.map(|file| {
                (
                    file.extension::<ParquetAccessPlan>().cloned(),
                    file.extension::<RowGroupRows>().cloned(),
                )
            }));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(results)
}

fn display_plan(plan: &Arc<dyn ExecutionPlan>) -> String {
    displayable(plan.as_ref())
        .set_show_schema(true)
        .indent(true)
        .to_string()
}

async fn sorted_rows(
    context: &RdfFusionContext,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Vec<String>> {
    let batches = collect(plan, context.session_context().task_ctx()).await?;
    let mut rows = Vec::new();
    for batch in batches {
        // Formatting row by row makes the result independent of the widths of the other rows.
        for idx in 0..batch.num_rows() {
            rows.push(pretty_format_batches(&[batch.slice(idx, 1)])?.to_string());
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

/// Returns whether executing the plan twice can lead to different results.
fn is_volatile(plan: &LogicalPlan) -> Result<bool> {
    let mut is_volatile = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            is_volatile |= expr.exists(|expr| Ok(expr.is_volatile_node()))?;
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    Ok(is_volatile)
}
