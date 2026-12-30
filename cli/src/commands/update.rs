use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::displayable;
use rdf_fusion::common::StorageError;
use rdf_fusion::execution::sparql::{
    QueryEvaluationError, UpdateOperation, UpdateOptions,
};
use rdf_fusion::store::Store;
use std::fmt::Write;

/// Executes (or explains) a SPARQL update against the given store.
pub async fn update(
    store: Store,
    update_str: String,
    explain: bool,
    analyze: bool,
) -> anyhow::Result<()> {
    if explain {
        // Set from `DATAFUSION_EXPLAIN_SHOW_STATISTICS`, as the session config is read from the
        // environment.
        let show_statistics = store
            .context()
            .session_context()
            .copied_config()
            .options()
            .explain
            .show_statistics;

        let explanation = store
            .explain_update_opt(&update_str, UpdateOptions::default(), analyze)
            .await
            .map_err(map_update_error)?;

        for (index, op_explanation) in explanation.operations.iter().enumerate() {
            if index > 0 {
                println!();
            }
            println!(
                "Operation {}: {}",
                index + 1,
                format_operation(&op_explanation.operation)
            );

            if let Some(query_explanation) = &op_explanation.query_explanation {
                println!(
                    "\nPlanning Compute: {}ms",
                    query_explanation.planning_compute.as_millis()
                );
                println!(
                    "\nPlanning Latency: {}ms",
                    query_explanation.planning_latency.as_millis()
                );

                if analyze {
                    println!("\nExecution Plan:");
                    println!(
                        "{}",
                        DisplayableExecutionPlan::with_metrics(
                            query_explanation.execution_plan.as_ref()
                        )
                        .set_show_statistics(show_statistics)
                        .indent(true)
                    );
                } else {
                    println!("\nLogical Plan:");
                    println!("{}", query_explanation.optimized_logical_plan);

                    println!("\n\nExecution Plan:");
                    println!(
                        "{}",
                        displayable(query_explanation.execution_plan.as_ref())
                            .set_show_statistics(show_statistics)
                            .indent(false)
                    );
                }
            }

            if let Some(op_latency) = op_explanation.execution_latency {
                println!("\nOperation Latency: {}ms", op_latency.as_millis());
            }
        }

        if let Some(commit_latency) = explanation.commit_latency {
            println!("\nCommit Latency: {}ms", commit_latency.as_millis());
        }
        if let Some(execution_latency) = explanation.execution_latency {
            println!("\nExecution Latency: {}ms", execution_latency.as_millis());
        }
    } else {
        store.update(&update_str).await.map_err(map_update_error)?;
    }

    Ok(())
}

fn map_update_error(err: QueryEvaluationError) -> anyhow::Error {
    match err {
        QueryEvaluationError::Storage(StorageError::UnsupportedOperation(msg)) => {
            anyhow::anyhow!("Updating this storage is not supported: {msg}")
        }
        err => err.into(),
    }
}

fn format_operation(operation: &UpdateOperation) -> String {
    match operation {
        UpdateOperation::InsertData { quads } => {
            let count = quads.num_rows();
            let noun = if count == 1 { "quad" } else { "quads" };
            format!("INSERT DATA ({count} {noun})")
        }
        UpdateOperation::DeleteData { quads } => {
            let count = quads.num_rows();
            let noun = if count == 1 { "quad" } else { "quads" };
            format!("DELETE DATA ({count} {noun})")
        }
        UpdateOperation::Load {
            source,
            destination,
            silent,
        } => {
            format!("LOAD(source={source}, destination={destination}, silent={silent})")
        }
        UpdateOperation::Clear { graph, silent } => {
            format!("CLEAR(graph={graph}, silent={silent})")
        }
        UpdateOperation::Drop { graph, silent } => {
            format!("DROP(graph={graph}, silent={silent})")
        }
        UpdateOperation::Create { graph, silent } => {
            format!("CREATE(graph={graph}, silent={silent})")
        }
        UpdateOperation::DeleteInsert { delete, insert, .. } => {
            let mut out = String::from("DELETE INSERT");
            if !delete.is_empty() {
                out.push_str("\n    DELETE:");
                for pattern in delete {
                    let _ = write!(out, "\n        {pattern}");
                }
            }
            if !insert.is_empty() {
                out.push_str("\n    INSERT:");
                for pattern in insert {
                    let _ = write!(out, "\n        {pattern}");
                }
            }
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::SessionStateBuilder;
    use rdf_fusion::execution::RdfFusionContextBuilder;
    use rdf_fusion::storage::parquet::ParquetQuadStorage;
    use std::path::PathBuf;
    use std::sync::Arc;
    use url::Url;

    #[tokio::test]
    async fn update_on_read_only_parquet_store_returns_clear_error() {
        let parquet_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../examples/data/spiderman.parquet")
            .canonicalize()
            .unwrap();
        let url = Url::from_file_path(parquet_path).unwrap();

        let state = SessionStateBuilder::new().build();
        let storage = ParquetQuadStorage::builder(url)
            .build(&state)
            .await
            .unwrap();
        let context = RdfFusionContextBuilder::new()
            .with_storage(Arc::new(storage))
            .build()
            .unwrap();
        let store = Store::new(context);

        let err = update(
            store,
            "INSERT DATA { <http://example.org/s> <http://example.org/p> <http://example.org/o> }"
                .to_owned(),
            false,
            false,
        )
        .await
        .unwrap_err();

        assert_eq!(
            err.to_string(),
            "Updating this storage is not supported: Parquet storage is read-only and does not support updates"
        );
    }
}
