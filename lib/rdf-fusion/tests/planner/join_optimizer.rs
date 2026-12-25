use super::StoreTestContext;
use datafusion::common::JoinType;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::{StatisticsArgs, StatisticsContext, displayable};
use futures::StreamExt;
use rdf_fusion::common::{GraphName, NamedNode, Quad};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion::store::Store;
use rdf_fusion_common::config::{RdfFusionOptions, RdfFusionSessionConfigExt};
use std::sync::Arc;

const PERSONS: usize = 6_000;

/// Creates a store with [`PERSONS`] persons that follow one of 10 hubs. 20 of the persons have a
/// badge, and 20 other persons are moderators.
///
/// The persons are inserted in multiple `steps`. The storage is optimized after each step. Hence, the
/// quad tables may consist of multiple files.
async fn setup(steps: usize) -> StoreTestContext {
    let node = |name: String| NamedNode::new_unchecked(format!("http://ex.org/{name}"));
    let mut quads = Vec::new();
    for i in 0..PERSONS {
        let mut add = |p: &str, o: String| {
            let person = node(format!("person{i}"));
            let quad =
                Quad::new(person, node(p.to_owned()), node(o), GraphName::DefaultGraph);
            quads.push(quad);
        };
        add("follows", format!("person{}", i % 10));
        add("knows", format!("person{}", (i * 7) % PERSONS));
        match i % 300 {
            100 => add("badge", format!("badge{i}")),
            200 => add("moderates", format!("tag{i}")),
            _ => {}
        }
    }
    let ctx = StoreTestContext::new().await;
    for quads in quads.chunks(quads.len().div_ceil(steps)) {
        ctx.extend(quads).await;
        ctx.optimize().await;
    }
    ctx
}

/// Returns a store that shares the storage but has another configuration.
fn with_optimizer(ctx: &StoreTestContext, enabled: bool) -> StoreTestContext {
    let context = ctx.store.context();
    let session = context.session_context();
    let mut config = session.copied_config();
    let mut options: RdfFusionOptions = config.rdf_fusion_options_or_default();
    options.execution.join_optimizer = enabled;
    config.options_mut().extensions.insert(options);
    let context = RdfFusionContextBuilder::new()
        .with_storage(Arc::clone(context.storage()))
        .with_runtime_env(Some(session.runtime_env()))
        .with_session_config(Some(config))
        .build()
        .unwrap();
    StoreTestContext::from_store(Store::new(context))
}

/// The pairs of persons with a badge and moderators that follow the same hub. The smallest patterns
/// are the badges and the moderators. The heuristic joins the followers first.
const QUERY: &str = "
    PREFIX : <http://ex.org/>
    SELECT ?a ?b WHERE {
        ?a :badge ?badge .
        ?a :follows ?hub .
        ?b :follows ?hub .
        ?b :knows ?friend .
        ?b :moderates ?tag .
    }";

/// Returns the number of rows that are produced by the joins of the query, and its results.
async fn joined_rows(ctx: &StoreTestContext) -> (usize, Vec<String>) {
    let (results, explanation) = ctx
        .store
        .explain_query_opt(QUERY, QueryOptions::default())
        .await
        .unwrap();
    let QueryResults::Solutions(solutions) = results else {
        panic!("Expected solutions");
    };
    let mut solutions = solutions
        .map(|solution| format!("{:?}", solution.unwrap()))
        .collect::<Vec<_>>()
        .await;
    solutions.sort();

    let mut rows = 0;
    let mut plans = vec![explanation.execution_plan];
    while let Some(plan) = plans.pop() {
        // Deletions in the log are applied with anti joins.
        if let Some(join) = plan.downcast_ref::<HashJoinExec>()
            && *join.join_type() == JoinType::Inner
        {
            rows += plan.metrics().and_then(|m| m.output_rows()).unwrap_or(0);
        }
        plans.extend(plan.children().into_iter().cloned());
    }
    (rows, solutions)
}

/// Checks that the optimizer finds a plan with much smaller intermediate results.
async fn assert_avoids_large_intermediate_results(ctx: &StoreTestContext) {
    let (heuristic_rows, expected) = joined_rows(&with_optimizer(ctx, false)).await;
    let (optimized_rows, actual) = joined_rows(&with_optimizer(ctx, true)).await;
    assert_eq!(expected, actual);
    assert!(!expected.is_empty());
    assert!(
        optimized_rows * 5 < heuristic_rows,
        "The joins produce {optimized_rows} (optimizer) and {heuristic_rows} (heuristic) rows"
    );
}

/// Returns the estimated number of distinct objects of a predicate and the number of files.
async fn estimate_objects(ctx: &StoreTestContext, predicate: &str) -> (usize, usize) {
    let query = format!("SELECT ?s ?o WHERE {{ ?s <http://ex.org/{predicate}> ?o }}");
    let (_, explanation) = ctx
        .store
        .explain_query_opt(&query, QueryOptions::default())
        .await
        .unwrap();
    let mut scan = explanation.execution_plan;
    while !scan.name().ends_with("QuadScanExec") {
        let child = Arc::clone(scan.children()[0]);
        scan = child;
    }
    let statistics = StatisticsContext::new()
        .compute(scan.as_ref(), &StatisticsArgs::new())
        .unwrap();
    let column = scan.schema().index_of("o").unwrap();
    let distinct = statistics.column_statistics[column].distinct_count;
    let description = displayable(scan.as_ref()).one_line().to_string();
    let files = description.matches(".parquet").count();
    (*distinct.get_value().unwrap(), files)
}

#[tokio::test]
async fn test_join_optimizer_avoids_large_intermediate_results() {
    assert_avoids_large_intermediate_results(&setup(1).await).await;
}

#[tokio::test]
async fn test_join_optimizer_with_multiple_files() {
    let ctx = setup(3).await;
    let (hubs, files) = estimate_objects(&ctx, "follows").await;
    assert_eq!(files, 3);
    assert!((5..=40).contains(&hubs), "{hubs} instead of 10 hubs");
    assert_avoids_large_intermediate_results(&ctx).await;
}

/// The estimate is still available after the files have been merged by a compaction.
#[tokio::test]
async fn test_join_optimizer_after_compaction() {
    let ctx = setup(6).await;
    let (hubs, files) = estimate_objects(&ctx, "follows").await;
    assert_eq!(
        files, 3,
        "4 files are compacted, 2 have been added since then"
    );
    assert!((5..=40).contains(&hubs), "{hubs} instead of 10 hubs");
    assert_avoids_large_intermediate_results(&ctx).await;
}

/// Operations that are not in the quad tables are considered.
#[tokio::test]
async fn test_join_optimizer_with_pending_operations() {
    let ctx = setup(2).await;
    let update = "
        PREFIX : <http://ex.org/>
        DELETE WHERE { :person100 :badge ?badge } ;
        INSERT DATA { :person1 :badge :badge1 . :person2 :moderates :tag2 }";
    ctx.store.update(update).await.unwrap();
    assert_avoids_large_intermediate_results(&ctx).await;
}
