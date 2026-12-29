use futures::StreamExt;
use rdf_fusion::common::config::{OptimizationLevel, RdfFusionOptions};
use rdf_fusion::common::{GraphNameRef, NamedNodeRef, QuadRef};
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::store::Store;
use rdf_fusion_execution::RdfFusionContextBuilder;

/// Queries whose plans require rewrites by DataFusion's optimizer rules. Each query is paired with
/// its expected number of solutions.
const QUERIES: &[(&str, usize)] = &[
    // The join on the nullable variable ?o requires `SimplifyExpressions` (`coalesce`).
    (
        "SELECT * WHERE {
            ?s <http://example.org/p1> ?x .
            OPTIONAL { ?s <http://example.org/p2> ?o }
            OPTIONAL { ?x <http://example.org/p2> ?o }
        }",
        2,
    ),
    // EXISTS is planned as a subquery that must be decorrelated.
    (
        "SELECT ?s WHERE {
            ?s <http://example.org/p1> ?x .
            FILTER NOT EXISTS { ?x <http://example.org/p2> ?o }
        }",
        1,
    ),
    // DISTINCT must be replaced with an aggregate.
    ("SELECT DISTINCT ?p WHERE { ?s ?p ?o }", 2),
    // A cross join with a filter that can become an equi-join.
    (
        "SELECT * WHERE {
            ?s <http://example.org/p1> ?x .
            ?y <http://example.org/p2> ?z .
            FILTER(?x = ?y)
        }",
        1,
    ),
    ("SELECT ?s WHERE { ?s ?p ?o } ORDER BY ?s LIMIT 1", 1),
    // Aggregations and sorts require repartitioning and merging across partitions.
    (
        "SELECT ?p (COUNT(*) AS ?c) WHERE { ?s ?p ?o } GROUP BY ?p ORDER BY DESC(?c) ?p",
        2,
    ),
    // The union has multiple partitions, which must be repartitioned for the aggregation.
    (
        "SELECT ?p (COUNT(*) AS ?c) WHERE { { ?s ?p ?o } UNION { ?s ?p ?o } } GROUP BY ?p",
        2,
    ),
    // CONSTRUCT with duplicates, constants, and blank nodes across multiple partitions.
    (
        "CONSTRUCT { ?p <http://example.org/used> <http://example.org/yes> } WHERE { ?s ?p ?o }",
        2,
    ),
    (
        "CONSTRUCT { _:n <http://example.org/r> ?s ; <http://example.org/t> ?o } WHERE { ?s <http://example.org/p1> ?o }",
        4,
    ),
];

async fn create_store(level: OptimizationLevel) -> Store {
    let mut options = RdfFusionOptions::default();
    options.execution.optimization_level = level;
    // Multiple partitions, such that the physical plans require repartitioning and merging.
    let mut session_config =
        datafusion::prelude::SessionConfig::new().with_target_partitions(4);
    session_config.options_mut().extensions.insert(options);

    let context = RdfFusionContextBuilder::new()
        .in_memory()
        .with_session_config(Some(session_config))
        .build()
        .unwrap();
    let store = Store::new(context);

    let ex = |name: &str| NamedNodeRef::new_unchecked(name).into_owned();
    let s1 = ex("http://example.org/s1");
    let s2 = ex("http://example.org/s2");
    let o1 = ex("http://example.org/o1");
    let o2 = ex("http://example.org/o2");
    let p1 = ex("http://example.org/p1");
    let p2 = ex("http://example.org/p2");
    for (s, p, o) in [(&s1, &p1, &o1), (&s2, &p1, &o2), (&o1, &p2, &s1)] {
        store
            .insert(QuadRef::new(s, p, o, GraphNameRef::DefaultGraph))
            .await
            .unwrap();
    }
    store
}

async fn count_results(store: &Store, query: &str) -> usize {
    match store.query(query).await.unwrap() {
        QueryResults::Solutions(solutions) => {
            solutions
                .into_record_batch_stream()
                .unwrap()
                .map(|batch| batch.unwrap().num_rows())
                .fold(0, |acc, rows| async move { acc + rows })
                .await
        }
        QueryResults::Graph(mut triples) => {
            let mut count = 0;
            while let Some(triple) = triples.next_ref().await {
                triple.unwrap();
                count += 1;
            }
            count
        }
        QueryResults::Boolean(_) => panic!("Unexpected boolean result for {query}"),
    }
}

#[tokio::test]
async fn test_all_optimization_levels_evaluate_queries() {
    for level in [
        OptimizationLevel::None,
        OptimizationLevel::Default,
        OptimizationLevel::Full,
    ] {
        let store = create_store(level).await;
        for (query, expected) in QUERIES {
            let actual = count_results(&store, query).await;
            assert_eq!(actual, *expected, "Level {level} for query {query}");
        }
    }
}

#[test]
fn test_default_optimization_level() {
    assert_eq!(
        RdfFusionOptions::default().execution.optimization_level,
        OptimizationLevel::Default
    );
}
