//! Tests that the statistics of a Delta Lake storage remain sound while it is updated.

use crate::common::StoreTestContext;
use rdf_fusion::common::{GraphName, NamedNode, Quad, TermRef};
use rdf_fusion::store::Store;
use rdf_fusion_encoding::QuadStorageEncodingName;
use rdf_fusion_extensions::storage::QuadStorageGraphTarget;
use rdf_fusion_extensions::storage::statistics::{
    DEFAULT_GRAPH_HASH, QuadStatistics, TermHash, hash_term,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// The statistics identify terms by their encoded value. With strings, the values are the same in
/// all stores.
const ENCODING: QuadStorageEncodingName = QuadStorageEncodingName::String;

const PREDICATES: u64 = 6;
const GRAPHS: u64 = 3;

/// The maximum relative error of the distinct counts. The standard error of a sketch is 3%.
const MAX_SKETCH_ERROR: f64 = 0.15;

/// Objects with fewer quads are possibly not listed in the statistics of a file. The tests only
/// create a few files.
const MAX_UNLISTED_QUADS: u64 = 4 * 8;

/// A small deterministic random number generator (SplitMix64).
struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }

    fn quad(&mut self) -> Quad {
        let predicate = self.below(PREDICATES);
        let subject = self.below(200);
        // The number of objects depends on the predicate. Small values are more frequent.
        let object = self.below(1 + 10_u64.pow(predicate as u32 % 4));
        let object = self.below(object + 1);
        Quad::new(
            node("s", subject),
            node("p", predicate),
            node("o", object),
            graph(self.below(GRAPHS)),
        )
    }
}

fn node(kind: &str, id: u64) -> NamedNode {
    NamedNode::new_unchecked(format!("http://example.com/{kind}{id}"))
}

fn graph(id: u64) -> GraphName {
    match id {
        0 => GraphName::DefaultGraph,
        id => node("g", id).into(),
    }
}

async fn statistics(store: &Store) -> Option<Arc<QuadStatistics>> {
    let state = store.context().session_context().state();
    let snapshot = store.context().storage().snapshot().await.unwrap();
    snapshot.statistics(&state).await.unwrap()
}

async fn hash<'a>(store: &Store, term: impl Into<TermRef<'a>>) -> TermHash {
    let encoding = store.context().storage().encoding();
    let term = encoding.try_encode_term(term.into()).await.unwrap();
    hash_term(&term.unwrap()).unwrap()
}

/// Computes the statistics of a new store that only contains `quads`.
async fn statistics_from_scratch(quads: &HashSet<Quad>) -> Arc<QuadStatistics> {
    let store = StoreTestContext::new_with_encoding(ENCODING).await.store;
    store.extend(quads.iter().cloned()).await.unwrap();
    store.optimize().await.unwrap();
    statistics(&store).await.unwrap()
}

#[track_caller]
fn assert_close(actual: f64, expected: f64, context: &str) {
    assert!(
        (actual - expected).abs() <= 2.0 + expected * MAX_SKETCH_ERROR,
        "{context}: {actual} instead of {expected}"
    );
}

/// Checks the statistics of a `store` that contains `quads`.
///
/// If there are operations that are not in the quad tables, at most `max_deviation` quads are not
/// counted correctly (e.g., because an inserted quad already exists).
async fn assert_sound(store: &Store, quads: &HashSet<Quad>, max_deviation: u64) {
    let actual = statistics(store).await.expect("No statistics");
    assert!(
        actual.quads().abs_diff(quads.len() as u64) <= max_deviation,
        "{} instead of {} (max deviation: {max_deviation})",
        actual.quads(),
        quads.len()
    );

    let mut quads_per_graph = HashMap::<_, u64>::new();
    for quad in quads {
        *quads_per_graph.entry(&quad.graph_name).or_default() += 1;
    }
    for (graph, expected) in quads_per_graph {
        let hash = match graph {
            GraphName::NamedNode(node) => hash(store, node.as_ref()).await,
            _ => DEFAULT_GRAPH_HASH,
        };
        let count = actual.graphs().get(hash).map_or(0, |entry| entry.count);
        assert!(count.abs_diff(expected) <= max_deviation, "{graph}");
    }

    for predicate in 0..PREDICATES {
        let predicate = node("p", predicate);
        let quads = quads.iter().filter(|q| q.predicate == predicate);
        let expected = quads.clone().count() as u64;
        let hash = hash(store, predicate.as_ref()).await;
        let Some(actual) = actual.predicates().get(&hash) else {
            assert_eq!(expected, 0, "{predicate} is missing");
            continue;
        };
        assert!(actual.quads().abs_diff(expected) <= max_deviation);

        // Terms are not removed from sketches. Hence, the distinct counts are upper bounds.
        let subjects = quads.clone().map(|q| &q.subject).collect::<HashSet<_>>();
        let objects = quads.map(|q| &q.object).collect::<HashSet<_>>();
        for (sketch, expected) in [
            (actual.subjects(), subjects.len() as f64),
            (actual.objects(), objects.len() as f64),
        ] {
            let estimate = sketch.estimate();
            assert!(estimate >= expected * (1.0 - MAX_SKETCH_ERROR) - 2.0);
            if max_deviation == 0 {
                assert_close(estimate, expected, predicate.as_str());
            }
        }
    }
}

/// Checks that the statistics are equal to the ones of a new store.
async fn assert_equal_to_scratch(store: &Store, quads: &HashSet<Quad>) {
    let actual = statistics(store).await.unwrap();
    let expected = statistics_from_scratch(quads).await;
    assert_eq!(actual.quads(), expected.quads());
    for predicate in 0..PREDICATES {
        let predicate = hash(store, node("p", predicate).as_ref()).await;
        let actual = actual.predicates().get(&predicate);
        let expected = expected.predicates().get(&predicate);
        assert_eq!(actual.map(|p| p.quads()), expected.map(|p| p.quads()));
        let (Some(actual), Some(expected)) = (actual, expected) else {
            continue;
        };
        assert_eq!(actual.subjects().estimate(), expected.subjects().estimate());
        assert_eq!(actual.objects().estimate(), expected.objects().estimate());
        // The counts are lower bounds, as objects that are rare in a file are not listed.
        for entry in actual.frequent_objects().terms() {
            if let Some(expected) = expected.frequent_objects().get(entry.term) {
                assert!(entry.count <= expected.count);
                assert!(expected.count - entry.count < MAX_UNLISTED_QUADS);
            }
        }
    }
}

async fn run_random_operations(seed: u64) {
    let mut random = Random(seed);
    let store = StoreTestContext::new_with_encoding(ENCODING).await.store;
    let mut quads = HashSet::new();

    let initial = (0..2000).map(|_| random.quad()).collect::<HashSet<_>>();
    store.extend(initial.iter().cloned()).await.unwrap();
    quads.extend(initial);
    store.optimize().await.unwrap();
    assert_sound(&store, &quads, 0).await;

    // The number of quads that are possibly not counted correctly since the last optimization.
    let mut max_deviation = 0;
    for _ in 0..24 {
        match random.below(10) {
            0..=3 => {
                let count = 1 + random.below(300);
                let added = (0..count).map(|_| random.quad()).collect::<Vec<_>>();
                store.extend(added.iter().cloned()).await.unwrap();
                quads.extend(added);
                max_deviation += count;
            }
            4..=5 => {
                let predicate = node("p", random.below(PREDICATES));
                let subject = node("s", random.below(200));
                store
                    .update(&format!("DELETE WHERE {{ {subject} {predicate} ?o }}"))
                    .await
                    .unwrap();
                quads.retain(|q| {
                    !q.graph_name.is_default_graph()
                        || q.predicate != predicate
                        || q.subject != subject.clone().into()
                });
            }
            6 => {
                let removed = random.quad();
                store.remove(&removed).await.unwrap();
                quads.remove(&removed);
                max_deviation += 1;
            }
            7 => {
                let cleared = graph(random.below(GRAPHS));
                let target = match &cleared {
                    GraphName::NamedNode(node) => {
                        QuadStorageGraphTarget::NamedNode(node.clone())
                    }
                    _ => QuadStorageGraphTarget::DefaultGraph,
                };
                store.clear_graph(&target).await.unwrap();
                // Without optimizing, the predicates of the removed quads are not known.
                max_deviation += quads.len() as u64;
                quads.retain(|q| q.graph_name != cleared);
            }
            _ => {
                store.optimize().await.unwrap();
                max_deviation = 0;
                assert_equal_to_scratch(&store, &quads).await;
            }
        }
        assert_sound(&store, &quads, max_deviation).await;
    }

    store.optimize().await.unwrap();
    assert_sound(&store, &quads, 0).await;
    assert_equal_to_scratch(&store, &quads).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_statistics_after_random_operations_1() {
    Box::pin(run_random_operations(1)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_statistics_after_random_operations_2() {
    Box::pin(run_random_operations(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_statistics_after_random_operations_3() {
    Box::pin(run_random_operations(3)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_statistics_include_pending_operations() {
    let store = StoreTestContext::new_with_encoding(ENCODING).await.store;
    let quad = |i| Quad::new(node("s", i), node("p", 0), node("o", i % 2), graph(0));
    store.extend((0..100).map(quad)).await.unwrap();
    store.optimize().await.unwrap();

    // Not optimized: the operations are only in the log.
    store.extend((100..150).map(quad)).await.unwrap();
    store.remove(&quad(0)).await.unwrap();
    let new = Quad::new(node("s", 0), node("p", 1), node("o", 0), graph(1));
    store.insert(&new).await.unwrap();

    let statistics = statistics(&store).await.unwrap();
    assert_eq!(statistics.quads(), 150);
    let p0 = hash(&store, node("p", 0).as_ref()).await;
    let p1 = hash(&store, node("p", 1).as_ref()).await;
    assert_eq!(statistics.predicates()[&p0].quads(), 149);
    assert_eq!(statistics.predicates()[&p1].quads(), 1);
    let subjects = statistics.predicates()[&p0].subjects().estimate();
    assert_close(subjects, 150.0, "subjects");
}
