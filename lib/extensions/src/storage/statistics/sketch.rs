/// The number of bits of the hash that select the register.
const INDEX_BITS: u32 = 10;

/// The number of registers of a [`DistinctSketch`].
const REGISTERS: usize = 1 << INDEX_BITS;

/// The number of hash bits that determine the rank.
const RANK_BITS: u32 = u64::BITS - INDEX_BITS;

/// The largest rank of a hash, which is only reached if all rank bits are zero.
const MAX_RANK: u8 = RANK_BITS as u8 + 1;

/// The number of bits of the rank in a sparse entry. The other bits are the register's index.
const SPARSE_RANK_BITS: u32 = 6;

/// Sketches with more non-zero registers are stored densely in memory.
const MAX_SPARSE_REGISTERS: usize = 128;

/// The size of the dense registers on disk (6 bits per register).
const PACKED_SIZE: usize = REGISTERS * 6 / 8;

/// The number of distinguishing registers that are necessary to estimate an overlap.
const MIN_OVERLAP_EVIDENCE: f64 = 4.0;

/// A HyperLogLog sketch of a set of hashed terms (standard error of about 3.25%).
///
/// Sketches can be united ([`Self::merge`]), but it is not possible to remove terms.
///
/// The hashes must be uniformly distributed, see [`hash_terms`](super::hash_terms).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DistinctSketch {
    registers: Registers,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Registers {
    /// The non-zero registers, ordered by their index: `index << SPARSE_RANK_BITS | rank`.
    Sparse(Vec<u16>),
    Dense(Box<[u8; REGISTERS]>),
}

impl Default for DistinctSketch {
    fn default() -> Self {
        Self {
            registers: Registers::Sparse(Vec::new()),
        }
    }
}

impl DistinctSketch {
    /// Adds the term with the given `hash`.
    #[inline]
    pub fn insert(&mut self, hash: u64) {
        let index = (hash >> RANK_BITS) as usize;
        // The marker bit bounds the rank to `MAX_RANK`.
        let rank = ((hash << INDEX_BITS) | (1 << (INDEX_BITS - 1))).leading_zeros() + 1;
        self.update_register(index, rank as u8);
    }

    #[inline]
    fn update_register(&mut self, index: usize, rank: u8) {
        match &mut self.registers {
            Registers::Dense(registers) => {
                registers[index] = registers[index].max(rank);
            }
            Registers::Sparse(entries) => {
                let entry = sparse_entry(index, rank);
                let position = entries
                    .partition_point(|e| usize::from(e >> SPARSE_RANK_BITS) < index);
                match entries.get_mut(position) {
                    Some(e) if usize::from(*e >> SPARSE_RANK_BITS) == index => {
                        *e = (*e).max(entry);
                    }
                    _ => {
                        entries.insert(position, entry);
                        if entries.len() > MAX_SPARSE_REGISTERS {
                            self.registers = Registers::Dense(self.to_dense());
                        }
                    }
                }
            }
        }
    }

    /// Adds all terms of `other`.
    pub fn merge(&mut self, other: &DistinctSketch) {
        match (&mut self.registers, &other.registers) {
            (Registers::Dense(registers), Registers::Dense(other)) => {
                for (register, other) in registers.iter_mut().zip(other.iter()) {
                    *register = (*register).max(*other);
                }
            }
            (_, Registers::Sparse(entries)) => {
                for (index, rank) in entries.iter().copied().map(split_sparse_entry) {
                    self.update_register(index, rank);
                }
            }
            (Registers::Sparse(_), Registers::Dense(other)) => {
                let mut registers = other.clone();
                for (register, own) in registers.iter_mut().zip(self.to_dense().iter()) {
                    *register = (*register).max(*own);
                }
                self.registers = Registers::Dense(registers);
            }
        }
    }

    /// Whether no term has been added.
    pub fn is_empty(&self) -> bool {
        matches!(&self.registers, Registers::Sparse(entries) if entries.is_empty())
    }

    /// Estimates the number of distinct terms.
    ///
    /// Uses the estimator of Ertl ("New cardinality estimation algorithms for HyperLogLog
    /// sketches", 2017), which needs no empirical bias correction for small sets.
    pub fn estimate(&self) -> f64 {
        if self.is_empty() {
            return 0.0;
        }

        let mut histogram = [0_u32; MAX_RANK as usize + 1];
        for rank in self.to_dense().iter() {
            histogram[usize::from(*rank)] += 1;
        }

        let m = REGISTERS as f64;
        let mut z = m * tau(1.0 - f64::from(histogram[usize::from(MAX_RANK)]) / m);
        for rank in (1..MAX_RANK).rev() {
            z = 0.5 * (z + f64::from(histogram[usize::from(rank)]));
        }
        z += m * sigma(f64::from(histogram[0]) / m);
        m * m / (2.0 * std::f64::consts::LN_2 * z)
    }

    /// Estimates the number of terms that are in both sets. Returns [`None`] if the sketches do
    /// not contain enough information, which is the case if one set is much smaller than the other.
    ///
    /// Inclusion-exclusion (`|A| + |B| - |A ∪ B|`) is useless if the sizes of the sets differ, as
    /// the error is relative to the larger one. Instead, this estimates how many terms of the
    /// smaller set `B` are missing in `A`: each of them increases the register `j` of `A` with a
    /// probability of `2^-A[j] / m`. The terms that are missing are the ones that explain the
    /// observed number of increased registers. If `B` is a subset of `A`, no register increases.
    pub fn estimate_overlap(&self, other: &DistinctSketch) -> Option<f64> {
        let (own_size, other_size) = (self.estimate(), other.estimate());
        let (large, small, small_size) = if own_size >= other_size {
            (self, other, other_size)
        } else {
            (other, self, own_size)
        };
        if small.is_empty() {
            return Some(0.0);
        }

        let large = large.to_dense();
        let small = small.to_dense();
        let increased = large
            .iter()
            .zip(small.iter())
            .filter(|(l, s)| s > l)
            .count();

        let mut histogram = [0_u32; MAX_RANK as usize + 1];
        for rank in large.iter() {
            histogram[usize::from(*rank)] += 1;
        }
        let expected_increased = |missing: f64| -> f64 {
            histogram
                .iter()
                .enumerate()
                .filter(|(_, count)| **count > 0)
                .map(|(rank, count)| {
                    let probability = 0.5_f64.powi(rank as i32) / REGISTERS as f64;
                    f64::from(*count) * -(-missing * probability).exp_m1()
                })
                .sum()
        };

        // The number of increased registers if the sets were disjoint.
        let evidence = expected_increased(small_size);
        if evidence < MIN_OVERLAP_EVIDENCE {
            return None;
        }

        let increased = increased as f64;
        let missing = if increased >= evidence {
            small_size
        } else {
            let (mut low, mut high) = (0.0, small_size);
            for _ in 0..20 {
                let middle = f64::midpoint(low, high);
                if expected_increased(middle) < increased {
                    low = middle;
                } else {
                    high = middle;
                }
            }
            f64::midpoint(low, high)
        };

        // An overlap below the noise cannot be told apart from no overlap.
        let noise = 0.5 * small_size / evidence.sqrt();
        Some((small_size - missing).max(noise))
    }

    fn to_dense(&self) -> Box<[u8; REGISTERS]> {
        match &self.registers {
            Registers::Dense(registers) => registers.clone(),
            Registers::Sparse(entries) => {
                let mut registers = Box::new([0; REGISTERS]);
                for (index, rank) in entries.iter().copied().map(split_sparse_entry) {
                    registers[index] = rank;
                }
                registers
            }
        }
    }

    fn sparse_entries(&self) -> Vec<u16> {
        match &self.registers {
            Registers::Sparse(entries) => entries.clone(),
            Registers::Dense(registers) => registers
                .iter()
                .enumerate()
                .filter(|(_, rank)| **rank > 0)
                .map(|(index, rank)| sparse_entry(index, *rank))
                .collect(),
        }
    }

    /// Appends the serialized sketch: the number of sparse entries (`u16`) followed by the entries,
    /// or `u16::MAX` followed by the packed registers.
    pub(super) fn write_to(&self, output: &mut Vec<u8>) {
        let entries = self.sparse_entries();
        if entries.len() * 2 < PACKED_SIZE {
            output.extend_from_slice(&(entries.len() as u16).to_le_bytes());
            for entry in entries {
                output.extend_from_slice(&entry.to_le_bytes());
            }
            return;
        }

        output.extend_from_slice(&u16::MAX.to_le_bytes());
        for chunk in self.to_dense().chunks_exact(4) {
            let packed = chunk
                .iter()
                .enumerate()
                .fold(0_u32, |acc, (i, rank)| acc | u32::from(*rank) << (6 * i));
            output.extend_from_slice(&packed.to_le_bytes()[..3]);
        }
    }

    /// Reads a sketch written by [`Self::write_to`]. Returns [`None`] if the bytes are invalid.
    pub(super) fn read_from(input: &mut &[u8]) -> Option<Self> {
        let mut result = Self::default();
        let length = u16::from_le_bytes(*input.split_off(..2)?.first_chunk()?);
        if length == u16::MAX {
            let packed = input.split_off(..PACKED_SIZE)?;
            for (chunk_index, chunk) in packed.chunks_exact(3).enumerate() {
                let chunk = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], 0]);
                for i in 0..4 {
                    let rank = (chunk >> (6 * i) & 0x3F) as u8;
                    if rank > MAX_RANK {
                        return None;
                    }
                    if rank > 0 {
                        result.update_register(chunk_index * 4 + i, rank);
                    }
                }
            }
        } else {
            let entries = input.split_off(..usize::from(length) * 2)?;
            for entry in entries.chunks_exact(2) {
                let entry = u16::from_le_bytes([entry[0], entry[1]]);
                let (index, rank) = split_sparse_entry(entry);
                if rank == 0 || rank > MAX_RANK {
                    return None;
                }
                result.update_register(index, rank);
            }
        }
        Some(result)
    }
}

fn sparse_entry(index: usize, rank: u8) -> u16 {
    (index as u16) << SPARSE_RANK_BITS | u16::from(rank)
}

fn split_sparse_entry(entry: u16) -> (usize, u8) {
    (
        usize::from(entry >> SPARSE_RANK_BITS),
        (entry & ((1 << SPARSE_RANK_BITS) - 1)) as u8,
    )
}

fn sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }
    let mut y = 1.0;
    let mut z = x;
    loop {
        x *= x;
        let previous = z;
        z += x * y;
        y += y;
        if z == previous {
            return z;
        }
    }
}

fn tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }
    let mut y = 1.0;
    let mut z = 1.0 - x;
    loop {
        x = x.sqrt();
        let previous = z;
        y *= 0.5;
        z -= (1.0 - x).powi(2) * y;
        if z == previous {
            return z / 3.0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::hash::hash_i64;
    use super::*;
    use std::ops::Range;

    fn sketch(range: Range<i64>) -> DistinctSketch {
        let mut sketch = DistinctSketch::default();
        for i in range {
            sketch.insert(hash_i64(i));
        }
        sketch
    }

    #[track_caller]
    fn assert_close(actual: f64, expected: f64, tolerance: f64) {
        assert!(
            (actual - expected).abs() <= tolerance * expected,
            "{actual} is not within {tolerance} of {expected}"
        );
    }

    #[test]
    fn estimates_across_magnitudes() {
        assert_eq!(sketch(0..0).estimate(), 0.0);
        assert_close(sketch(0..1).estimate(), 1.0, 0.01);
        for size in [10, 100, 1_000, 10_000, 100_000, 1_000_000] {
            assert_close(sketch(0..size).estimate(), size as f64, 0.1);
        }
    }

    #[test]
    fn extreme_hashes_have_valid_ranks() {
        let mut sketch = DistinctSketch::default();
        sketch.insert(0);
        sketch.insert(u64::MAX);
        assert_eq!(
            sketch.sparse_entries(),
            vec![sparse_entry(0, MAX_RANK), sparse_entry(REGISTERS - 1, 1)]
        );
    }

    #[test]
    fn merge_is_equal_to_a_single_sketch() {
        for (a, b) in [(50, 100), (50, 5_000), (4_000, 5_000), (4_990, 5_000)] {
            let mut merged = sketch(0..a);
            merged.merge(&sketch(a / 2..b));
            assert_eq!(merged.to_dense(), sketch(0..b).to_dense());
        }
    }

    #[test]
    fn overlap_of_sets_with_different_sizes() {
        let large = sketch(0..100_000);
        // Contained
        assert_close(
            large.estimate_overlap(&sketch(0..5_000)).unwrap(),
            5_000.0,
            0.1,
        );
        // Partially contained
        assert_close(
            large.estimate_overlap(&sketch(97_500..102_500)).unwrap(),
            2_500.0,
            0.5,
        );
        // Disjoint
        let overlap = large.estimate_overlap(&sketch(100_000..105_000)).unwrap();
        assert!(overlap > 0.0 && overlap < 1_500.0, "{overlap}");
        // Not enough information
        assert_eq!(large.estimate_overlap(&sketch(0..20)), None);
    }

    #[test]
    fn serialization_round_trip() {
        for size in [0, 1, 100, 300, 400, 1_000, 100_000] {
            let sketch = sketch(0..size);
            let mut bytes = Vec::new();
            sketch.write_to(&mut bytes);
            assert!(bytes.len() <= 2 + PACKED_SIZE);

            let mut input = bytes.as_slice();
            assert_eq!(DistinctSketch::read_from(&mut input), Some(sketch));
            assert!(input.is_empty());
            if !bytes.is_empty() {
                let mut truncated = &bytes[..bytes.len() - 1];
                assert_eq!(DistinctSketch::read_from(&mut truncated), None);
            }
        }
    }
}
