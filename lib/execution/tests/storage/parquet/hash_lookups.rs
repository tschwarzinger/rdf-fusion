//! Tests that the dynamic filters of large build sides are only used for pruning.

use super::switch::create_switch_test_with;
use crate::storage::switch::{ScenarioRun, SwitchTest, test_ntriples};
use datafusion::physical_plan::displayable;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::{ExecutionPlan, collect};
use std::sync::Arc;

const DISABLE_DYNAMIC_FILTERS: (&str, &str) = (
    "datafusion.optimizer.enable_join_dynamic_filter_pushdown",
    "false",
);
const HASH_LOOKUP_IS_PRUNE_ONLY: &str = "hash_lookup=[only used for pruning]";

/// Adds the groups `group<n>` with the names and members `0..n`, for few and many distinct keys.
fn ntriples_with_groups() -> String {
    let mut ntriples = test_ntriples();
    for size in [30, 300] {
        for i in 0..size {
            ntriples.push_str(&format!(
                "<http://example.org/group{size}> <http://example.org/hasName> \"Name {i:04}\" .\n\
                 <http://example.org/group{size}> <http://example.org/hasMember> <http://example.org/author{i:05}> .\n\
                 <http://example.org/author{i:05}> <http://example.org/nickname> \"Nick {i}\" .\n"
            ));
        }
    }
    ntriples
}

/// Runs the query with and without the dynamic filters of joins and compares the solutions.
async fn run(
    test: &SwitchTest,
    sparql: &str,
    target_partitions: &'static str,
) -> (ScenarioRun, ScenarioRun) {
    let partitions = ("datafusion.execution.target_partitions", target_partitions);
    let query = || {
        test.query(sparql)
            .option(partitions.0, partitions.1)
            // Also split the small files of the test.
            .option("datafusion.optimizer.repartition_file_min_size", "1")
            // The limit applies to every partition of the build side.
            .option(
                "datafusion.optimizer.hash_join_inlist_pushdown_max_distinct_values",
                "40",
            )
    };
    let with_filters = query().run().await;
    let without_filters = query()
        .option(DISABLE_DYNAMIC_FILTERS.0, DISABLE_DYNAMIC_FILTERS.1)
        .run()
        .await;
    assert_eq!(
        with_filters.result.solutions, without_filters.result.solutions,
        "{}",
        with_filters.result.plan
    );
    (with_filters, without_filters)
}

#[tokio::test]
async fn test_hash_lookup_is_only_used_for_pruning() {
    let test = create_switch_test_with(ntriples_with_groups(), &["NATIVE(GPOS)"]).await;
    let sparql = "SELECT ?author ?name WHERE { ex:group300 ex:hasName ?name . ?author ex:name ?name }";

    let (run, without_filters) = run(&test, sparql, "1").await;
    let plan = &run.result.plan;
    assert_eq!(run.result.solutions.len(), 300 * 20);
    assert!(plan.contains("hash_lookup"), "{plan}");
    assert!(plan.contains(HASH_LOOKUP_IS_PRUNE_ONLY), "{plan}");
    // Only the scan of the build side filters rows while decoding.
    assert_eq!(
        run.result.rows_decoded, without_filters.result.rows_decoded,
        "{plan}"
    );
    // The quad table is sorted by the name. Hence, the bounds of the names prune 70% of the pages.
    assert!(
        run.result.bytes_scanned * 2 < without_filters.result.bytes_scanned,
        "{} vs. {} bytes",
        run.result.bytes_scanned,
        without_filters.result.bytes_scanned
    );
}

#[tokio::test]
async fn test_in_list_is_evaluated_for_rows() {
    let test = create_switch_test_with(ntriples_with_groups(), &["NATIVE(GPOS)"]).await;
    let sparql = "SELECT ?author ?name WHERE { ex:group30 ex:hasName ?name . ?author ex:name ?name }";

    let (run, _) = run(&test, sparql, "1").await;
    let plan = &run.result.plan;
    assert_eq!(run.result.solutions.len(), 30 * 20);
    assert!(run.result.rows_decoded >= 600, "{plan}");
    assert!(!plan.contains(HASH_LOOKUP_IS_PRUNE_ONLY), "{plan}");
}

#[tokio::test]
async fn test_static_filter_is_applied_with_hash_lookup() {
    // Without a quad table that is sorted by the predicate, it must be checked for every row.
    let test = create_switch_test_with(ntriples_with_groups(), &["NATIVE(GSPO)"]).await;
    let sparql = "SELECT ?author ?name WHERE { ex:group300 ex:hasMember ?author . ?author ex:name ?name }";

    let (run, without_filters) = run(&test, sparql, "1").await;
    let plan = &run.result.plan;
    // The nicknames of the authors are not returned.
    assert_eq!(run.result.solutions.len(), 300);
    assert!(plan.contains("hash_lookup"), "{plan}");
    // The scan is unchanged, i.e., it evaluates both filters.
    assert!(!plan.contains(HASH_LOOKUP_IS_PRUNE_ONLY), "{plan}");
    // The quad table is sorted by the author. Hence, the bounds prune almost all pages.
    assert!(run.result.rows_decoded > 0, "{plan}");
    assert!(
        run.result.rows_decoded * 10 < without_filters.result.rows_decoded,
        "{} vs. {} rows",
        run.result.rows_decoded,
        without_filters.result.rows_decoded
    );
}

#[tokio::test]
async fn test_hash_lookup_with_multiple_partitions() {
    // The partitions of a scan share its files. Every row must be scanned exactly once.
    for (orders, prune_only) in [
        (&["NATIVE(GPOS)"][..], true),
        // The predicate is a static filter.
        (&["NATIVE(GSPO)"], false),
        (&["NATIVE(GPOS)", "NATIVE(GSPO)", "NATIVE(GOSP)"], true),
    ] {
        let test = create_switch_test_with(ntriples_with_groups(), orders).await;
        for (sparql, num_solutions) in [
            (
                "SELECT ?author ?name WHERE { ex:group300 ex:hasName ?name . ?author ex:name ?name }",
                300 * 20,
            ),
            (
                "SELECT ?author ?name WHERE { ex:group300 ex:hasMember ?author . ?author ex:name ?name }",
                300,
            ),
        ] {
            let (run, _) = run(&test, sparql, "4").await;
            let plan = &run.result.plan;
            assert_eq!(run.result.solutions.len(), num_solutions, "{plan}");
            assert_eq!(
                plan.contains(HASH_LOOKUP_IS_PRUNE_ONLY),
                prune_only,
                "{plan}"
            );
            assert!(run.result.bytes_scanned > 0, "{plan}");
        }
    }
}

#[tokio::test]
async fn test_reset_state_with_hash_lookup() {
    let test = create_switch_test_with(ntriples_with_groups(), &["NATIVE(GPOS)"]).await;
    let sparql = "SELECT ?author ?name WHERE { ex:group300 ex:hasName ?name . ?author ex:name ?name }";
    let (run, _) = run(&test, sparql, "1").await;

    let verbose = |plan: &Arc<dyn ExecutionPlan>| {
        displayable(plan.as_ref()).indent(true).to_string()
    };
    let plan = reset_plan_states(Arc::clone(&run.result.execution_plan)).unwrap();
    assert!(!verbose(&plan).contains(HASH_LOOKUP_IS_PRUNE_ONLY));

    let context = test.writing_session();
    let batches = collect(Arc::clone(&plan), context.task_ctx())
        .await
        .unwrap();
    let num_rows = batches.iter().map(|batch| batch.num_rows()).sum::<usize>();
    assert_eq!(num_rows, 300 * 20);
}
