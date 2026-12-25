//! A small, portable random number generator.
//!
//! The seeds of findings must stay valid across platforms and dependency updates. The generators of
//! the `rand` crate do not guarantee this (e.g., `StdRng` may change in any release).

/// A xoshiro256++ generator that is seeded with SplitMix64.
#[derive(Debug, Clone)]
pub struct Rng {
    state: [u64; 4],
}

impl Rng {
    /// Creates a generator from a seed.
    pub fn new(seed: u64) -> Self {
        let mut seed = seed;
        Self {
            state: std::array::from_fn(|_| split_mix_64(&mut seed)),
        }
    }

    /// Returns the next random number.
    pub fn next_u64(&mut self) -> u64 {
        let s = &mut self.state;
        let result = s[0].wrapping_add(s[3]).rotate_left(23).wrapping_add(s[0]);
        let t = s[1] << 17;
        s[2] ^= s[0];
        s[3] ^= s[1];
        s[1] ^= s[2];
        s[0] ^= s[3];
        s[2] ^= t;
        s[3] = s[3].rotate_left(45);
        result
    }

    /// Returns a number in `0..bound`. The bias is irrelevant for the small bounds of the fuzzer.
    pub fn below(&mut self, bound: usize) -> usize {
        assert!(bound > 0, "The bound must be positive");
        (self.next_u64() % bound as u64) as usize
    }

    /// Returns a number in `min..=max`.
    pub fn between(&mut self, min: usize, max: usize) -> usize {
        min + self.below(max - min + 1)
    }

    /// Returns `true` with the given probability in percent.
    pub fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    /// Returns a random element of a non-empty slice.
    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }

    /// Returns a random item. The probability of an item is proportional to its weight.
    pub fn weighted<T: Copy>(&mut self, items: &[(usize, T)]) -> T {
        let total = items.iter().map(|(weight, _)| weight).sum();
        let mut position = self.below(total);
        for (weight, item) in items {
            if position < *weight {
                return *item;
            }
            position -= weight;
        }
        unreachable!("The position is smaller than the sum of the weights")
    }

    /// Shuffles the items.
    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i + 1));
        }
    }

    /// Returns `len` random bytes.
    pub fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next_u64() as u8).collect()
    }
}

/// Derives the seed of a single case from the seed of the run and the index of the case.
pub fn case_seed(run_seed: u64, index: u64) -> u64 {
    let mut state = run_seed ^ index.wrapping_mul(0xA076_1D64_78BD_642F);
    split_mix_64(&mut state)
}

fn split_mix_64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeds_are_stable() {
        let mut rng = Rng::new(42);
        assert_eq!(rng.next_u64(), 15_021_278_609_987_233_951);
        assert_eq!(case_seed(0, 0), 16_294_208_416_658_607_535);
    }
}
