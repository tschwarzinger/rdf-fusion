use super::collector::MIN_COUNT_WITH_SUBJECTS;
use super::hash::TermHash;
use super::sketch::DistinctSketch;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

/// The maximum number of terms in [`FrequentTerms`].
pub const MAX_FREQUENT_TERMS: usize = 32;

/// The maximum number of counters in a [`FrequentTermsCounter`].
const MAX_COUNTERS: usize = 256;

/// The most frequent terms of a multiset.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FrequentTerms {
    /// The terms by descending count.
    terms: Vec<FrequentTerm>,
    /// Whether every term is listed. In this case, the counts are exact.
    is_complete: bool,
}

/// An entry in [`FrequentTerms`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrequentTerm {
    /// The hash of the term.
    pub term: TermHash,
    /// A lower bound of the number of occurrences.
    pub count: u64,
    /// For objects: the distinct subjects of the quads with this object, if collected.
    ///
    /// These sketches capture the correlation between a class (`?s rdf:type <class>`) and the
    /// predicates of its instances.
    pub subjects: Option<DistinctSketch>,
}

impl FrequentTerms {
    pub(super) fn new(mut terms: Vec<FrequentTerm>, mut is_complete: bool) -> Self {
        terms.sort_unstable_by_key(|entry| (std::cmp::Reverse(entry.count), entry.term));
        if terms.len() > MAX_FREQUENT_TERMS {
            terms.truncate(MAX_FREQUENT_TERMS);
            is_complete = false;
        }
        Self { terms, is_complete }
    }

    /// The terms by descending count.
    pub fn terms(&self) -> &[FrequentTerm] {
        &self.terms
    }

    /// Whether every term is listed. In this case, the counts are exact.
    pub fn is_complete(&self) -> bool {
        self.is_complete
    }

    /// Returns the entry of `term` if it is listed.
    pub fn get(&self, term: TermHash) -> Option<&FrequentTerm> {
        self.terms.iter().find(|entry| entry.term == term)
    }

    /// The sum of the counts of all listed terms.
    pub fn total(&self) -> u64 {
        self.terms.iter().map(|entry| entry.count).sum()
    }

    pub(super) fn merge(&mut self, other: &FrequentTerms) {
        let mut terms = std::mem::take(&mut self.terms);
        let own_length = terms.len();
        for entry in &other.terms {
            match terms[..own_length]
                .iter_mut()
                .find(|own| own.term == entry.term)
            {
                Some(own) => {
                    own.subjects = match (own.subjects.take(), &entry.subjects) {
                        (Some(mut subjects), Some(other)) => {
                            subjects.merge(other);
                            Some(subjects)
                        }
                        (Some(subjects), None) => {
                            covers_most(own.count, entry.count).then_some(subjects)
                        }
                        (None, Some(other)) => {
                            covers_most(entry.count, own.count).then(|| other.clone())
                        }
                        (None, None) => None,
                    };
                    own.count += entry.count;
                }
                None => terms.push(entry.clone()),
            }
        }
        *self = Self::new(terms, self.is_complete && other.is_complete);
    }

    /// Reduces the count of `term`.
    pub(super) fn remove(&mut self, term: TermHash, removed: u64) {
        let mut terms = std::mem::take(&mut self.terms);
        if let Some(entry) = terms.iter_mut().find(|entry| entry.term == term) {
            entry.count = entry.count.saturating_sub(removed);
        }
        *self = Self::new(terms, self.is_complete);
    }
}

/// Whether a sketch of the subjects of `known` quads is still useful if `unknown` quads are missing.
fn covers_most(known: u64, unknown: u64) -> bool {
    known >= 9 * unknown
}

/// Finds the most frequent terms with a bounded number of counters.
///
/// If there are too many counters, the median is subtracted from all of them (Misra-Gries with
/// amortized constant time per update). Hence, the counts are lower bounds.
#[derive(Debug, Default)]
pub(super) struct FrequentTermsCounter {
    counters: HashMap<TermHash, Counter, BuildHasherDefault<TermHashHasher>>,
    is_inexact: bool,
}

#[derive(Debug, Default)]
struct Counter {
    count: u64,
    subjects: DistinctSketch,
    /// The number of occurrences whose subjects are unknown.
    without_subjects: u64,
}

impl FrequentTermsCounter {
    /// Adds `count` occurrences of `term`, optionally with the subjects of these quads.
    pub(super) fn add(
        &mut self,
        term: TermHash,
        count: u64,
        subjects: Option<DistinctSketch>,
    ) {
        let counter = self.counters.entry(term).or_default();
        match subjects {
            Some(subjects) if counter.subjects.is_empty() => counter.subjects = subjects,
            Some(subjects) => counter.subjects.merge(&subjects),
            None => counter.without_subjects += count,
        }
        counter.count += count;
        self.limit_counters();
    }

    /// Adds an occurrence of `term` for each of the `subjects`.
    ///
    /// Creating a sketch for each term is too expensive. Hence, the subjects are only collected once
    /// the term is known to be frequent.
    pub(super) fn add_with_subjects(&mut self, term: TermHash, subjects: &[TermHash]) {
        let count = subjects.len() as u64;
        let counter = self.counters.entry(term).or_default();
        if counter.count < MIN_COUNT_WITH_SUBJECTS {
            counter.without_subjects += count;
        } else {
            for subject in subjects {
                counter.subjects.insert(*subject);
            }
        }
        counter.count += count;
        self.limit_counters();
    }

    fn limit_counters(&mut self) {
        if self.counters.len() > MAX_COUNTERS {
            let mut counts = self.counters.values().map(|c| c.count).collect::<Vec<_>>();
            let middle = counts.len() / 2;
            let (_, median, _) = counts.select_nth_unstable(middle);
            let median = *median;
            self.counters.retain(|_, counter| {
                counter.count = counter.count.saturating_sub(median);
                counter.count > 0
            });
            self.is_inexact = true;
        }
    }

    /// Returns the most frequent terms.
    ///
    /// Omits terms with a smaller count than `min_count` if not all terms can be listed.
    pub(super) fn finish(self, min_count: u64) -> FrequentTerms {
        let is_complete = !self.is_inexact && self.counters.len() <= MAX_FREQUENT_TERMS;
        let terms = self
            .counters
            .into_iter()
            .filter(|(_, counter)| is_complete || counter.count >= min_count)
            .map(|(term, counter)| FrequentTerm {
                term,
                count: counter.count,
                subjects: covers_most(
                    counter.count.saturating_sub(counter.without_subjects),
                    counter.without_subjects,
                )
                .then_some(counter.subjects)
                .filter(|subjects| !subjects.is_empty()),
            })
            .collect();
        FrequentTerms::new(terms, is_complete)
    }
}

/// [`TermHash`]es are already uniformly distributed.
#[derive(Debug, Default)]
pub struct TermHashHasher(u64);

impl Hasher for TermHashHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(*byte);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

#[cfg(test)]
mod tests {
    use super::super::hash::hash_i64;
    use super::*;

    #[test]
    fn few_terms_are_exact() {
        let mut counter = FrequentTermsCounter::default();
        for i in 0..100 {
            counter.add(hash_i64(i % 7), 1, None);
        }
        let terms = counter.finish(1);
        assert!(terms.is_complete());
        assert_eq!(terms.total(), 100);
        assert_eq!(terms.get(hash_i64(0)).unwrap().count, 15);
        assert_eq!(terms.get(hash_i64(7)), None);
    }

    #[test]
    fn finds_heavy_hitters_among_many_terms() {
        let mut counter = FrequentTermsCounter::default();
        for i in 0..100_000 {
            counter.add(hash_i64(if i % 10 == 0 { -1 } else { i }), 1, None);
        }
        let terms = counter.finish(1);
        assert!(!terms.is_complete());
        let first = &terms.terms()[0];
        assert_eq!(first.term, hash_i64(-1));
        assert!((9_000..=10_000).contains(&first.count), "{first:?}");
    }

    #[test]
    fn merge_adds_counts() {
        let entry = |term, count| {
            let mut subjects = DistinctSketch::default();
            subjects.insert(hash_i64(count as i64));
            FrequentTerm {
                term,
                count,
                subjects: Some(subjects),
            }
        };
        let mut a = FrequentTerms::new(vec![entry(1, 10), entry(2, 5)], true);
        let b = FrequentTerms::new(vec![entry(2, 7), entry(3, 1)], true);
        a.merge(&b);
        let counts = a.terms().iter().map(|e| (e.term, e.count));
        assert_eq!(counts.collect::<Vec<_>>(), [(2, 12), (1, 10), (3, 1)]);
        let subjects = a.get(2).unwrap().subjects.as_ref().unwrap();
        assert_eq!(subjects.estimate().round(), 2.0);
        assert!(a.is_complete());
        a.merge(&FrequentTerms::new(vec![], false));
        assert!(!a.is_complete());
    }
}
