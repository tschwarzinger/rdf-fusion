use super::frequent::{FrequentTerm, FrequentTerms, MAX_FREQUENT_TERMS};
use super::sketch::DistinctSketch;
use super::{PredicateStatistics, QuadStatistics, RemainderStatistics};
use twox_hash::XxHash64;

/// The version of the serialization format.
///
/// Must be increased for each change of the format, the sketches, or the term hashes.
pub const QUAD_STATISTICS_VERSION: u8 = 1;

/// The size of the trailing checksum.
const CHECKSUM_SIZE: usize = size_of::<u64>();

/// The reason why serialized [`QuadStatistics`] cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum QuadStatisticsDecodingError {
    #[error("Unsupported version of the quad statistics: {0}")]
    UnsupportedVersion(u8),
    #[error("The quad statistics are corrupted.")]
    Corrupted,
}

impl QuadStatistics {
    /// Serializes the statistics into at most `max_size` bytes.
    ///
    /// If the statistics are larger, the subjects of frequent objects are omitted, starting with
    /// the predicates that have the fewest quads. If this is not enough, the predicates with the
    /// fewest quads are combined into a single entry. Returns [`None`] if not even the combined
    /// entry fits.
    ///
    /// All numbers are little-endian:
    ///
    /// ```text
    /// version: u8, quads: u64, graphs: frequent terms,
    /// number of predicates: u32, (hash: u64, predicate statistics)*,
    /// has remainder: u8, [predicates: sketch, predicate statistics],
    /// checksum of the previous bytes (XXH64): u64
    ///
    /// predicate statistics = quads: u64, subjects: sketch, objects: sketch, objects: frequent terms
    /// frequent terms = is complete: u8, length: u8, frequent term*
    /// frequent term = hash: u64, count: u64, has subjects: u8, [subjects: sketch]
    /// ```
    pub fn to_bytes(&self, max_size: usize) -> Option<Vec<u8>> {
        let mut entries = self
            .predicates
            .iter()
            .map(|(predicate, statistics)| {
                let mut bytes = predicate.to_le_bytes().to_vec();
                write_predicate(statistics, SubjectsOfObjects::Omit, &mut bytes);
                (*predicate, statistics, bytes)
            })
            .collect::<Vec<_>>();
        entries.sort_unstable_by_key(|(predicate, statistics, _)| {
            (std::cmp::Reverse(statistics.quads), *predicate)
        });

        let mut header = vec![QUAD_STATISTICS_VERSION];
        header.extend_from_slice(&self.quads.to_le_bytes());
        write_frequent_terms(&self.graphs, SubjectsOfObjects::Omit, &mut header);

        // Reserve the space of the remainder only if it is necessary.
        let fixed_size = header.len() + size_of::<u32>() + 1 + CHECKSUM_SIZE;
        let entries_size = entries.iter().map(|(_, _, b)| b.len()).sum::<usize>();
        let mut remainder = self.remainder.clone();
        let size = fixed_size + entries_size + remainder_size(remainder.as_ref());
        if size <= max_size {
            // Use the remaining space for the subjects of the frequent objects.
            let mut available = max_size - size;
            for (predicate, statistics, bytes) in &mut entries {
                let mut larger = predicate.to_le_bytes().to_vec();
                write_predicate(statistics, SubjectsOfObjects::Store, &mut larger);
                let additional = larger.len() - bytes.len();
                if additional > available {
                    break;
                }
                available -= additional;
                *bytes = larger;
            }
        } else {
            let mut size = fixed_size + MAX_REMAINDER_SIZE;
            if size > max_size {
                return None;
            }
            let retained = entries
                .iter()
                .take_while(|(_, _, bytes)| {
                    size += bytes.len();
                    size <= max_size
                })
                .count();
            let combined = remainder.get_or_insert_default();
            for (predicate, statistics, _) in entries.drain(retained..) {
                combined.add(predicate, statistics);
            }
        }

        let mut result = header;
        result.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for (_, _, bytes) in entries {
            result.extend_from_slice(&bytes);
        }
        result.push(u8::from(remainder.is_some()));
        if let Some(remainder) = remainder {
            write_remainder(&remainder, &mut result);
        }
        let checksum = XxHash64::oneshot(0, &result);
        result.extend_from_slice(&checksum.to_le_bytes());
        debug_assert!(result.len() <= max_size);
        Some(result)
    }

    /// Reads statistics written by [`Self::to_bytes`].
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, QuadStatisticsDecodingError> {
        match bytes.first() {
            Some(&QUAD_STATISTICS_VERSION) => {}
            Some(version) => {
                return Err(QuadStatisticsDecodingError::UnsupportedVersion(*version));
            }
            None => return Err(QuadStatisticsDecodingError::Corrupted),
        }
        Self::try_read(bytes).ok_or(QuadStatisticsDecodingError::Corrupted)
    }

    fn try_read(bytes: &[u8]) -> Option<Self> {
        let (content, checksum) = bytes.split_last_chunk::<CHECKSUM_SIZE>()?;
        if XxHash64::oneshot(0, content) != u64::from_le_bytes(*checksum) {
            return None;
        }

        let input = &mut &content[1..];
        let quads = read_u64(input)?;
        let graphs = read_frequent_terms(input)?;
        let predicates = read_u32(input)?;
        let predicates = (0..predicates)
            .map(|_| Some((read_u64(input)?, read_predicate(input)?)))
            .collect::<Option<_>>()?;
        let remainder = match read_u8(input)? {
            0 => None,
            _ => Some(RemainderStatistics {
                predicates: DistinctSketch::read_from(input)?,
                statistics: read_predicate(input)?,
            }),
        };
        input.is_empty().then_some(Self {
            quads,
            graphs,
            predicates,
            remainder,
        })
    }
}

/// An upper bound for the size of a serialized [`RemainderStatistics`].
const MAX_REMAINDER_SIZE: usize = 3 * (2 + 768) + 8 + 2 + MAX_FREQUENT_TERMS * 17;

fn remainder_size(remainder: Option<&RemainderStatistics>) -> usize {
    remainder.map_or(0, |_| MAX_REMAINDER_SIZE)
}

fn write_remainder(remainder: &RemainderStatistics, output: &mut Vec<u8>) {
    remainder.predicates.write_to(output);
    write_predicate(&remainder.statistics, SubjectsOfObjects::Omit, output);
}

/// Whether to store [`FrequentTerm::subjects`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum SubjectsOfObjects {
    Store,
    Omit,
}

fn write_predicate(
    statistics: &PredicateStatistics,
    subjects: SubjectsOfObjects,
    output: &mut Vec<u8>,
) {
    output.extend_from_slice(&statistics.quads.to_le_bytes());
    statistics.subjects.write_to(output);
    statistics.objects.write_to(output);
    write_frequent_terms(&statistics.frequent_objects, subjects, output);
}

fn read_predicate(input: &mut &[u8]) -> Option<PredicateStatistics> {
    Some(PredicateStatistics {
        quads: read_u64(input)?,
        subjects: DistinctSketch::read_from(input)?,
        objects: DistinctSketch::read_from(input)?,
        frequent_objects: read_frequent_terms(input)?,
    })
}

fn write_frequent_terms(
    terms: &FrequentTerms,
    subjects: SubjectsOfObjects,
    output: &mut Vec<u8>,
) {
    output.push(u8::from(terms.is_complete()));
    output.push(terms.terms().len() as u8);
    for entry in terms.terms() {
        output.extend_from_slice(&entry.term.to_le_bytes());
        output.extend_from_slice(&entry.count.to_le_bytes());
        match &entry.subjects {
            Some(sketch) if subjects == SubjectsOfObjects::Store => {
                output.push(1);
                sketch.write_to(output);
            }
            _ => output.push(0),
        }
    }
}

fn read_frequent_terms(input: &mut &[u8]) -> Option<FrequentTerms> {
    let is_complete = read_u8(input)? != 0;
    let length = read_u8(input)?;
    let terms = (0..length)
        .map(|_| {
            Some(FrequentTerm {
                term: read_u64(input)?,
                count: read_u64(input)?,
                subjects: match read_u8(input)? {
                    0 => None,
                    _ => Some(DistinctSketch::read_from(input)?),
                },
            })
        })
        .collect::<Option<Vec<_>>>()?;
    Some(FrequentTerms::new(terms, is_complete))
}

fn read_u8(input: &mut &[u8]) -> Option<u8> {
    input.split_off_first().copied()
}

fn read_u32(input: &mut &[u8]) -> Option<u32> {
    Some(u32::from_le_bytes(*input.split_off(..4)?.first_chunk()?))
}

fn read_u64(input: &mut &[u8]) -> Option<u64> {
    Some(u64::from_le_bytes(*input.split_off(..8)?.first_chunk()?))
}
