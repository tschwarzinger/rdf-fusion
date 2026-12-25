use super::frequent::{FrequentTermsCounter, TermHashHasher};
use super::hash::{TermHash, hash_terms};
use super::sketch::DistinctSketch;
use super::{PredicateStatistics, QuadStatistics, RemainderStatistics};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{Result as DFResult, exec_datafusion_err};
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use std::collections::HashMap;
use std::hash::BuildHasherDefault;

/// The maximum number of predicates that are tracked individually while collecting.
const MAX_TRACKED_PREDICATES: usize = 16 * 1024;

/// The subjects of objects with fewer quads are not collected.
pub(super) const MIN_COUNT_WITH_SUBJECTS: u64 = 64;

/// Objects with fewer quads are not listed as frequent, unless all objects are listed.
const MIN_FREQUENT_COUNT: u64 = 8;

/// Collects [`QuadStatistics`] from a stream of encoded quads.
///
/// The quads can have any order, but sorted quads are processed faster.
#[derive(Debug, Default)]
pub struct QuadStatisticsCollector {
    quads: u64,
    graphs: FrequentTermsCounter,
    predicate_indexes: HashMap<TermHash, usize, BuildHasherDefault<TermHashHasher>>,
    predicates: Vec<(TermHash, PredicateCollector)>,
    remainder_predicates: DistinctSketch,
    remainder: PredicateCollector,
    /// The current run of quads with the same predicate and object.
    run: ObjectRun,
}

/// A run of quads with the same predicate and object.
///
/// If the quads are clustered by predicate and object (e.g., `GPOS`), the run has all quads of the
/// object (in the graph). This allows collecting the subjects of the most frequent objects without
/// keeping track of all objects at once. For other orders, the first subjects of each object are
/// missing (see [`FrequentTermsCounter::add_with_subjects`]).
#[derive(Debug, Default)]
struct ObjectRun {
    predicate: TermHash,
    object: TermHash,
    count: u64,
    subjects: DistinctSketch,
}

#[derive(Debug, Default)]
struct PredicateCollector {
    quads: u64,
    subjects: DistinctSketch,
    objects: DistinctSketch,
    frequent_objects: FrequentTermsCounter,
}

/// The hashed terms of a batch of quads.
struct HashedQuads {
    graphs: Vec<TermHash>,
    subjects: Vec<TermHash>,
    predicates: Vec<TermHash>,
    objects: Vec<TermHash>,
}

impl HashedQuads {
    fn try_new(batch: &RecordBatch) -> DFResult<Self> {
        let hashes = |name: &str| {
            let column = batch
                .column_by_name(name)
                .ok_or_else(|| exec_datafusion_err!("Missing quad column '{name}'."))?;
            hash_terms(column.as_ref())
        };
        Ok(Self {
            graphs: hashes(COL_GRAPH)?,
            subjects: hashes(COL_SUBJECT)?,
            predicates: hashes(COL_PREDICATE)?,
            objects: hashes(COL_OBJECT)?,
        })
    }
}

impl PredicateCollector {
    fn finish(self) -> PredicateStatistics {
        PredicateStatistics {
            quads: self.quads,
            subjects: self.subjects,
            objects: self.objects,
            // Average objects are covered by the number of distinct objects.
            frequent_objects: self.frequent_objects.finish(MIN_FREQUENT_COUNT),
        }
    }
}

impl QuadStatisticsCollector {
    /// Creates a new [`QuadStatisticsCollector`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds the quads in `batch`, whose columns are identified by their names.
    ///
    /// If the quads of all batches are not clustered by predicate and object, the subjects of an
    /// object are only collected if it is very frequent (see [`Self::update_unsorted`]).
    pub fn update(&mut self, batch: &RecordBatch) -> DFResult<()> {
        self.update_hashed(&HashedQuads::try_new(batch)?);
        Ok(())
    }

    /// Clusters the quads in `batches` by predicate and object before adding them. This requires
    /// 32 bytes per quad.
    pub fn update_unsorted(&mut self, batches: &[RecordBatch]) -> DFResult<()> {
        let mut quads = Vec::with_capacity(batches.iter().map(|b| b.num_rows()).sum());
        for batch in batches {
            let batch = HashedQuads::try_new(batch)?;
            quads.extend((0..batch.graphs.len()).map(|i| {
                (
                    batch.predicates[i],
                    batch.objects[i],
                    batch.graphs[i],
                    batch.subjects[i],
                )
            }));
        }
        quads.sort_unstable();
        self.update_hashed(&HashedQuads {
            predicates: quads.iter().map(|q| q.0).collect(),
            objects: quads.iter().map(|q| q.1).collect(),
            graphs: quads.iter().map(|q| q.2).collect(),
            subjects: quads.iter().map(|q| q.3).collect(),
        });
        Ok(())
    }

    fn update_hashed(&mut self, quads: &HashedQuads) {
        let HashedQuads {
            graphs,
            subjects,
            predicates,
            objects,
        } = quads;
        let num_rows = graphs.len();

        self.quads += num_rows as u64;
        for run in graphs.chunk_by(|a, b| a == b) {
            self.graphs.add(run[0], run.len() as u64, None);
        }

        let mut start = 0;
        for run in predicates.chunk_by(|a, b| a == b) {
            let range = start..start + run.len();
            start = range.end;

            let predicate_hash = run[0];
            let predicate = self.predicate_mut(predicate_hash);
            predicate.quads += run.len() as u64;
            for run in subjects[range.clone()].chunk_by(|a, b| a == b) {
                predicate.subjects.insert(run[0]);
            }
            for run in objects[range.clone()].chunk_by(|a, b| a == b) {
                predicate.objects.insert(run[0]);
            }

            let mut start = range.start;
            for run in objects[range].chunk_by(|a, b| a == b) {
                let range = start..start + run.len();
                start = range.end;
                // Runs at the start or the end may continue in another batch.
                let is_complete = range.start > 0 && range.end < num_rows;
                if is_complete && (run.len() as u64) < MIN_COUNT_WITH_SUBJECTS {
                    self.predicate_mut(predicate_hash)
                        .frequent_objects
                        .add_with_subjects(run[0], &subjects[range]);
                } else {
                    self.add_to_run(predicate_hash, run[0], &subjects[range]);
                }
            }
        }
    }

    fn add_to_run(
        &mut self,
        predicate: TermHash,
        object: TermHash,
        subjects: &[TermHash],
    ) {
        if self.run.predicate != predicate || self.run.object != object {
            self.finish_run();
            self.run = ObjectRun {
                predicate,
                object,
                ..ObjectRun::default()
            };
        }
        self.run.count += subjects.len() as u64;
        for subject in subjects {
            self.run.subjects.insert(*subject);
        }
    }

    fn finish_run(&mut self) {
        let run = std::mem::take(&mut self.run);
        if run.count > 0 {
            let subjects = (run.count >= MIN_COUNT_WITH_SUBJECTS).then_some(run.subjects);
            self.predicate_mut(run.predicate)
                .frequent_objects
                .add(run.object, run.count, subjects);
        }
    }

    fn predicate_mut(&mut self, predicate: TermHash) -> &mut PredicateCollector {
        if let Some(index) = self.predicate_indexes.get(&predicate) {
            return &mut self.predicates[*index].1;
        }
        if self.predicates.len() >= MAX_TRACKED_PREDICATES {
            self.remainder_predicates.insert(predicate);
            return &mut self.remainder;
        }
        let index = self.predicates.len();
        self.predicate_indexes.insert(predicate, index);
        self.predicates.push((predicate, Default::default()));
        &mut self.predicates[index].1
    }

    /// Returns the statistics of all added quads.
    pub fn finish(mut self) -> QuadStatistics {
        self.finish_run();
        QuadStatistics {
            quads: self.quads,
            graphs: self.graphs.finish(1),
            predicates: self
                .predicates
                .into_iter()
                .map(|(predicate, collector)| (predicate, collector.finish()))
                .collect(),
            remainder: (self.remainder.quads > 0).then(|| RemainderStatistics {
                predicates: self.remainder_predicates,
                statistics: self.remainder.finish(),
            }),
        }
    }
}
