use crate::common::StoreTestContext;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use futures::TryStreamExt;
use rdf_fusion::common::Term;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryOptions;
use std::collections::BTreeSet;
use std::sync::Arc;

#[tokio::test]
async fn sum_and_avg_ignore_unbound_values_if_partial_aggregation_is_skipped() {
    let ctx = store_with_subjects_of_value("1").await;
    assert_eq!(aggregate_per_subject(&ctx, "SUM").await, ["1"]);
    assert_eq!(aggregate_per_subject(&ctx, "AVG").await, ["1"]);
}

#[tokio::test]
async fn sum_and_avg_of_strings_are_errors_if_partial_aggregation_is_skipped() {
    let ctx = store_with_subjects_of_value("'a string'").await;
    assert_eq!(aggregate_per_subject(&ctx, "SUM").await, ["unbound"]);
    assert_eq!(aggregate_per_subject(&ctx, "AVG").await, ["unbound"]);
}

/// Creates a store with many subjects that all have the given `value`.
async fn store_with_subjects_of_value(value: &str) -> StoreTestContext {
    let quads = (0..400)
        .map(|i| format!("ex:s{i} a ex:Subject ; ex:value {value} .\n"))
        .collect::<String>();

    let ctx =
        StoreTestContext::new_in_memory_with_config(skip_partial_aggregation_early());
    ctx.load_ttl_str(&format!("@prefix ex: <http://example.org/> .\n{quads}"))
        .await;
    ctx
}

/// DataFusion skips the partial aggregation if it hardly reduces the number of rows. By default, it
/// decides this after 100k rows. This config decides it after the first batch.
fn skip_partial_aggregation_early() -> SessionConfig {
    let mut config = SessionConfig::new()
        .with_target_partitions(4)
        .with_batch_size(8);
    let options = &mut config.options_mut().execution;
    options.skip_partial_aggregation_probe_rows_threshold = 1;
    options.skip_partial_aggregation_probe_ratio_threshold = 0.1;
    config
}

/// Aggregates the values of each subject and returns the distinct results.
async fn aggregate_per_subject(ctx: &StoreTestContext, aggregate: &str) -> Vec<String> {
    let query = format!(
        "PREFIX ex: <http://example.org/>
        SELECT ({aggregate}(?value) AS ?result) WHERE {{
            # The first branch does not bind ?value. Hence, the group of each subject consists of a
            # row with an unbound value and a row with the actual value.
            {{ ?s a ex:Subject }} UNION {{ ?s ex:value ?value }}
        }} GROUP BY ?s"
    );
    let (results, explanation) = ctx
        .store
        .explain_query_opt(&query, QueryOptions::default())
        .await
        .unwrap();
    let QueryResults::Solutions(solutions) = results else {
        panic!("Expected solutions for {query}");
    };
    let solutions: Vec<_> = solutions.try_collect().await.unwrap();
    assert_partial_aggregation_was_skipped(&explanation.execution_plan);

    let results: BTreeSet<_> = solutions
        .iter()
        .map(|solution| match solution.get("result") {
            Some(Term::Literal(literal)) => literal.value().to_owned(),
            Some(term) => term.to_string(),
            None => "unbound".to_owned(),
        })
        .collect();
    results.into_iter().collect()
}

/// Asserts that rows skipped the partial aggregation while executing `plan`.
fn assert_partial_aggregation_was_skipped(plan: &Arc<dyn ExecutionPlan>) {
    let mut skipped_rows = 0;
    plan.apply(|node| {
        skipped_rows += node
            .metrics()
            .and_then(|metrics| metrics.sum_by_name("skipped_aggregation_rows"))
            .map_or(0, |value| value.as_usize());
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    assert!(skipped_rows > 0, "The partial aggregation was not skipped");
}
