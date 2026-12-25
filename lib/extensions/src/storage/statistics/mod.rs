//! Statistics about the quads in a storage. They are used for estimating cardinalities.
//!
//! [`QuadStatistics`] are collected with a [`QuadStatisticsCollector`], are mergeable, and have a
//! bounded, versioned serialization.

mod codec;
mod collector;
mod frequent;
mod hash;
mod sketch;

pub use codec::{QUAD_STATISTICS_VERSION, QuadStatisticsDecodingError};
pub use collector::QuadStatisticsCollector;
pub use frequent::{FrequentTerm, FrequentTerms, MAX_FREQUENT_TERMS};
pub use hash::{DEFAULT_GRAPH_HASH, TermHash, hash_term, hash_terms};
pub use sketch::DistinctSketch;

use std::collections::HashMap;

/// Statistics about a multiset of quads.
///
/// Terms are identified by the [`TermHash`] of their encoded value. Therefore, only statistics
/// of quads with the same encoding can be merged.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QuadStatistics {
    quads: u64,
    graphs: FrequentTerms,
    predicates: HashMap<TermHash, PredicateStatistics>,
    remainder: Option<RemainderStatistics>,
}

/// Statistics about the quads with a particular predicate.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PredicateStatistics {
    quads: u64,
    subjects: DistinctSketch,
    objects: DistinctSketch,
    frequent_objects: FrequentTerms,
}

/// The combined statistics of the predicates that are not listed individually.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemainderStatistics {
    predicates: DistinctSketch,
    statistics: PredicateStatistics,
}

impl QuadStatistics {
    /// The number of quads.
    pub fn quads(&self) -> u64 {
        self.quads
    }

    /// The graphs with the most quads. The default graph is [`DEFAULT_GRAPH_HASH`].
    pub fn graphs(&self) -> &FrequentTerms {
        &self.graphs
    }

    /// The statistics of the individually listed predicates.
    pub fn predicates(&self) -> &HashMap<TermHash, PredicateStatistics> {
        &self.predicates
    }

    /// The combined statistics of the predicates that are not listed in [`Self::predicates`].
    pub fn remainder(&self) -> Option<&RemainderStatistics> {
        self.remainder.as_ref()
    }

    /// The estimated number of distinct predicates.
    pub fn distinct_predicates(&self) -> f64 {
        let remainder = self.remainder.as_ref();
        self.predicates.len() as f64 + remainder.map_or(0.0, |r| r.predicates.estimate())
    }

    /// Computes the statistics of all quads regardless of their predicate.
    pub fn all_predicates(&self) -> PredicateStatistics {
        let mut result = PredicateStatistics::default();
        for statistics in self
            .predicates
            .values()
            .chain(self.remainder.as_ref().map(|r| &r.statistics))
        {
            result.quads += statistics.quads;
            result.subjects.merge(&statistics.subjects);
            result.objects.merge(&statistics.objects);
        }
        result
    }

    /// Adds the quads that are described by `other`.
    ///
    /// The quads should be disjoint. Otherwise, common quads are counted twice.
    pub fn merge(&mut self, other: &QuadStatistics) {
        if self.quads == 0 {
            *self = other.clone();
            return;
        }
        if other.quads == 0 {
            return;
        }

        self.quads += other.quads;
        self.graphs.merge(&other.graphs);
        for (predicate, statistics) in &other.predicates {
            self.predicates
                .entry(*predicate)
                .and_modify(|own| own.merge(statistics))
                .or_insert_with(|| statistics.clone());
        }
        if let Some(other) = &other.remainder {
            let remainder = self.remainder.get_or_insert_default();
            remainder.predicates.merge(&other.predicates);
            remainder.statistics.merge(&other.statistics);
        }
    }

    /// Reduces the number of quads with the given `graph` and `predicate`.
    ///
    /// Distinct counts are not changed, as it is not possible to remove terms from a
    /// [`DistinctSketch`]. They remain upper bounds.
    pub fn remove_quads(&mut self, graph: TermHash, predicate: TermHash, removed: u64) {
        self.quads = self.quads.saturating_sub(removed);
        self.graphs.remove(graph, removed);
        if let Some(statistics) = self.predicates.get_mut(&predicate) {
            statistics.quads = statistics.quads.saturating_sub(removed);
        } else if let Some(remainder) = &mut self.remainder {
            remainder.statistics.quads =
                remainder.statistics.quads.saturating_sub(removed);
        }
    }

    /// Removes the quads of the given `graph`.
    ///
    /// The statistics do not contain the predicates of each graph. Therefore, the number of quads
    /// is reduced uniformly. Distinct counts are not changed (see [`Self::remove_quads`]).
    pub fn remove_graph(&mut self, graph: TermHash) {
        let Some(removed) = self
            .graphs
            .get(graph)
            .map(|entry| entry.count)
            .filter(|_| self.quads > 0)
        else {
            // Graphs that are not listed only have a small share of the quads.
            return;
        };
        let retained = 1.0 - removed as f64 / self.quads as f64;
        self.quads = self.quads.saturating_sub(removed);
        self.graphs.remove(graph, removed);
        for statistics in self
            .predicates
            .values_mut()
            .chain(self.remainder.as_mut().map(|r| &mut r.statistics))
        {
            statistics.quads = (statistics.quads as f64 * retained).round() as u64;
        }
    }
}

impl PredicateStatistics {
    /// The number of quads.
    pub fn quads(&self) -> u64 {
        self.quads
    }

    /// The distinct subjects.
    pub fn subjects(&self) -> &DistinctSketch {
        &self.subjects
    }

    /// The distinct objects.
    pub fn objects(&self) -> &DistinctSketch {
        &self.objects
    }

    /// The most frequent objects.
    pub fn frequent_objects(&self) -> &FrequentTerms {
        &self.frequent_objects
    }

    fn merge(&mut self, other: &PredicateStatistics) {
        if self.quads == 0 {
            *self = other.clone();
            return;
        }
        self.quads += other.quads;
        self.subjects.merge(&other.subjects);
        self.objects.merge(&other.objects);
        self.frequent_objects.merge(&other.frequent_objects);
    }
}

impl RemainderStatistics {
    /// The distinct predicates.
    pub fn predicates(&self) -> &DistinctSketch {
        &self.predicates
    }

    /// The statistics of the quads with any of the [`Self::predicates`].
    pub fn statistics(&self) -> &PredicateStatistics {
        &self.statistics
    }

    fn add(&mut self, predicate: TermHash, statistics: &PredicateStatistics) {
        self.predicates.insert(predicate);
        self.statistics.merge(statistics);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
    use std::sync::Arc;

    type Quad = (Option<i64>, i64, i64, i64);

    fn collect(quads: impl IntoIterator<Item = Quad>) -> QuadStatistics {
        let quads = quads.into_iter().collect::<Vec<_>>();
        let mut collector = QuadStatisticsCollector::new();
        for quads in quads.chunks(1000) {
            let column = |f: fn(&Quad) -> Option<i64>| -> ArrayRef {
                Arc::new(quads.iter().map(f).collect::<Int64Array>())
            };
            let batch = RecordBatch::try_from_iter_with_nullable([
                (COL_GRAPH, column(|q| q.0), true),
                (COL_SUBJECT, column(|q| Some(q.1)), true),
                (COL_PREDICATE, column(|q| Some(q.2)), true),
                (COL_OBJECT, column(|q| Some(q.3)), true),
            ]);
            collector.update(&batch.unwrap()).unwrap();
        }
        collector.finish()
    }

    /// 1000 subjects with a type (2 classes, skewed), and 5 unique values.
    fn example() -> Vec<Quad> {
        let types = (0..1000).map(|s| (None, s, 1, if s % 10 == 0 { 7 } else { 8 }));
        let values = (0..5000).map(|i| (Some(3), i % 1000, 2, 10_000 + i));
        types.chain(values).collect()
    }

    fn hash(id: i64) -> TermHash {
        hash_term(&id.into()).unwrap()
    }

    fn graph_quads(statistics: &QuadStatistics, graph: TermHash) -> u64 {
        statistics.graphs().get(graph).unwrap().count
    }

    #[track_caller]
    fn assert_close(actual: f64, expected: f64) {
        assert!(
            (actual / expected - 1.0).abs() < 0.12,
            "{actual} {expected}"
        );
    }

    #[test]
    fn collects_statistics_per_predicate() {
        let statistics = collect(example());
        assert_eq!(statistics.quads(), 6000);
        assert_eq!(graph_quads(&statistics, DEFAULT_GRAPH_HASH), 1000);
        assert_eq!(graph_quads(&statistics, hash(3)), 5000);

        let types = &statistics.predicates()[&hash(1)];
        assert_eq!(types.quads(), 1000);
        assert_close(types.subjects().estimate(), 1000.0);
        assert!(types.frequent_objects().is_complete());
        let counts = types.frequent_objects().terms().iter();
        assert_eq!(
            counts.map(|e| (e.term, e.count)).collect::<Vec<_>>(),
            [(hash(8), 900), (hash(7), 100)]
        );

        let values = &statistics.predicates()[&hash(2)];
        assert_eq!(values.quads(), 5000);
        assert_close(values.subjects().estimate(), 1000.0);
        assert_close(values.objects().estimate(), 5000.0);
        assert!(!values.frequent_objects().is_complete());
        assert!(values.frequent_objects().terms().is_empty());
    }

    #[test]
    fn collects_subjects_of_frequent_objects() {
        let mut quads = example();
        quads.sort_by_key(|q| (q.0, q.2, q.3, q.1));
        let statistics = collect(quads);
        let types = &statistics.predicates()[&hash(1)];
        for (class, expected) in [(7, 100.0), (8, 900.0)] {
            let entry = types.frequent_objects().get(hash(class)).unwrap();
            assert_close(entry.subjects.as_ref().unwrap().estimate(), expected);
        }
    }

    #[test]
    fn collects_subjects_of_very_frequent_objects_in_unclustered_quads() {
        let statistics = collect(example());
        let types = &statistics.predicates()[&hash(1)];
        let entry = types.frequent_objects().get(hash(8)).unwrap();
        assert_close(entry.subjects.as_ref().unwrap().estimate(), 900.0);
        let entry = types.frequent_objects().get(hash(7)).unwrap();
        assert!(entry.subjects.is_none());
    }

    #[test]
    fn merging_parts_equals_collecting_everything() {
        // The subjects of frequent objects are only complete if the quads are clustered.
        let without_frequent_subjects = |mut statistics: QuadStatistics| {
            for predicate in statistics.predicates.values_mut() {
                let terms = predicate.frequent_objects.terms().iter().cloned();
                let terms = terms.map(|term| FrequentTerm {
                    subjects: None,
                    ..term
                });
                let is_complete = predicate.frequent_objects.is_complete();
                predicate.frequent_objects =
                    FrequentTerms::new(terms.collect(), is_complete);
            }
            statistics
        };

        let mut quads = example();
        let expected = without_frequent_subjects(collect(quads.clone()));
        // Splits the quads of each subject
        quads.sort_by_key(|q| (q.3 % 3, q.1));
        let mut merged = QuadStatistics::default();
        for part in quads.chunks(700) {
            merged.merge(&collect(part.iter().copied()));
        }
        assert_eq!(without_frequent_subjects(merged), expected);
    }

    #[test]
    fn removing_quads_only_changes_counts() {
        let mut statistics = collect(example());
        statistics.remove_quads(DEFAULT_GRAPH_HASH, hash(1), 400);
        statistics.remove_quads(hash(3), hash(99), 1);
        assert_eq!(statistics.quads(), 5599);
        assert_eq!(graph_quads(&statistics, DEFAULT_GRAPH_HASH), 600);
        assert_eq!(statistics.predicates()[&hash(1)].quads(), 600);
    }

    #[test]
    fn removing_a_graph_scales_the_counts() {
        let mut statistics = collect(example());
        statistics.remove_graph(hash(3));
        assert_eq!(statistics.quads(), 1000);
        assert_eq!(statistics.all_predicates().quads(), 1000);
        statistics.remove_graph(DEFAULT_GRAPH_HASH);
        assert_eq!(statistics.quads(), 0);
        assert_eq!(statistics.all_predicates().quads(), 0);
    }

    #[test]
    fn serialization_round_trip() {
        let mut sorted = example();
        sorted.sort_by_key(|q| (q.0, q.2, q.3, q.1));
        for statistics in [collect([]), collect(example()), collect(sorted)] {
            let bytes = statistics.to_bytes(usize::MAX).unwrap();
            assert_eq!(QuadStatistics::from_bytes(&bytes), Ok(statistics));
        }
    }

    #[test]
    fn serialization_is_bounded() {
        // 500 predicates, predicate `p` has `p + 1` quads
        let statistics = collect(
            (0..500).flat_map(|p| (0..=p).map(move |i| (None, i, p, 1000 * p + i))),
        );
        for max_size in [3_500, 20_000, 100_000] {
            let bytes = statistics.to_bytes(max_size).unwrap();
            assert!(bytes.len() <= max_size);
            let read = QuadStatistics::from_bytes(&bytes).unwrap();
            assert_eq!(read.quads(), statistics.quads());
            assert_eq!(read.all_predicates().quads(), statistics.quads());
            assert_close(read.distinct_predicates(), 500.0);
            // The largest predicates are retained.
            assert_eq!(read.predicates().contains_key(&hash(499)), max_size > 3_500);
            assert!(!read.predicates().contains_key(&hash(0)));
        }
        assert_eq!(statistics.to_bytes(1_000), None);
    }

    #[test]
    fn invalid_bytes_are_rejected() {
        let bytes = collect(example()).to_bytes(usize::MAX).unwrap();
        let from_bytes = QuadStatistics::from_bytes;
        let corrupted = Err(QuadStatisticsDecodingError::Corrupted);
        assert_eq!(from_bytes(&[]), corrupted);
        assert_eq!(from_bytes(&bytes[..1]), corrupted);
        assert_eq!(from_bytes(&bytes[..bytes.len() - 1]), corrupted);
        let mut modified = bytes.clone();
        modified[100] ^= 1;
        assert_eq!(from_bytes(&modified), corrupted);
        let mut newer = bytes;
        newer[0] = 2;
        assert_eq!(
            from_bytes(&newer),
            Err(QuadStatisticsDecodingError::UnsupportedVersion(2))
        );
    }
}
