//! Minimizes failing cases.

use crate::case::{Case, Part};
use crate::generate::text::{matching_bracket, tokenize};
use datafusion::common::instant::Instant;
use std::time::Duration;

/// The limits of a minimization.
#[derive(Debug, Clone, Copy)]
pub struct MinimizeOptions {
    pub max_attempts: usize,
    pub max_duration: Duration,
}

impl Default for MinimizeOptions {
    fn default() -> Self {
        Self {
            max_attempts: 3_000,
            max_duration: Duration::from_secs(90),
        }
    }
}

/// Reduces `case` as long as `is_failing` returns `true` for the reduced case.
///
/// `is_failing` must check that the failure is still the same one.
pub fn minimize(
    case: &Case,
    options: MinimizeOptions,
    is_failing: impl FnMut(&Case) -> bool,
) -> Case {
    let mut minimizer = Minimizer {
        case: case.clone(),
        is_failing,
        attempts: options.max_attempts,
        deadline: Instant::now() + options.max_duration,
    };
    loop {
        let before = minimizer.case.clone();
        for index in 0..before.parts().len() {
            minimizer.minimize_part(index);
        }
        // Reducing one part often allows for reducing another part.
        if minimizer.case == before || minimizer.is_exhausted() {
            return minimizer.case;
        }
    }
}

struct Minimizer<F> {
    case: Case,
    is_failing: F,
    attempts: usize,
    deadline: Instant,
}

impl<F: FnMut(&Case) -> bool> Minimizer<F> {
    fn is_exhausted(&self) -> bool {
        self.attempts == 0 || Instant::now() > self.deadline
    }

    /// Replaces the part if the case still fails.
    fn try_part(&mut self, index: usize, part: Part) -> bool {
        if self.is_exhausted() {
            return false;
        }
        let Some(candidate) = self.case.with_part(index, part) else {
            return false;
        };
        if candidate == self.case {
            return false;
        }
        self.attempts -= 1;
        let failing = (self.is_failing)(&candidate);
        if failing {
            self.case = candidate;
        }
        failing
    }

    fn minimize_part(&mut self, index: usize) {
        // The number of parts can depend on the content of other parts.
        let Some(part) = self.case.parts().into_iter().nth(index) else {
            return;
        };
        match part {
            Part::Items(items) => {
                self.remove_ranges(items, &|items| Part::Items(items.to_vec()), index);
            }
            Part::Sparql(text) => self.minimize_sparql(index, &text),
            Part::Text(text) => {
                let lines = text.split_inclusive('\n').map(str::to_owned).collect();
                let to_part = |items: &[String]| Part::Text(items.concat());
                let lines = self.remove_ranges(lines, &to_part, index);
                let characters = lines.concat().chars().map(String::from).collect();
                self.remove_ranges(characters, &to_part, index);
            }
        }
    }

    /// Removes ranges of decreasing size.
    fn remove_ranges(
        &mut self,
        mut items: Vec<String>,
        to_part: &dyn Fn(&[String]) -> Part,
        index: usize,
    ) -> Vec<String> {
        let mut size = items.len();
        while size > 0 {
            let mut start = 0;
            while start < items.len() {
                let mut candidate = items.clone();
                candidate.drain(start..(start + size).min(items.len()));
                if self.try_part(index, to_part(&candidate)) {
                    items = candidate;
                } else {
                    start += size;
                }
            }
            size /= 2;
        }
        items
    }

    fn minimize_sparql(&mut self, index: usize, text: &str) {
        let to_part = |tokens: &[String]| Part::Sparql(tokens.join(" "));
        let mut tokens = tokenize(text);
        // Normalizes the whitespace.
        self.try_part(index, to_part(&tokens));

        // Replace groups by smaller ones.
        let mut start = 0;
        while start < tokens.len() {
            let Some(end) = matching_bracket(&tokens, start) else {
                start += 1;
                continue;
            };
            // Include up to three preceding tokens (e.g., the name of a function).
            let mut candidates = Vec::new();
            for first in (start.saturating_sub(3)..=start).chain([start]) {
                candidates.push((first..end + 1, Vec::new()));
                candidates.push((first..end + 1, tokens[start + 1..end].to_vec()));
            }
            for replacement in ["?x", "1", "\"a\"", ":p"] {
                for first in [start.saturating_sub(1), start] {
                    candidates.push((first..end + 1, vec![replacement.to_owned()]));
                }
            }
            let mut changed = false;
            for (range, replacement) in candidates {
                let mut candidate = tokens.clone();
                candidate.splice(range, replacement);
                if candidate.len() < tokens.len()
                    && self.try_part(index, to_part(&candidate))
                {
                    tokens = candidate;
                    changed = true;
                    break;
                }
            }
            if !changed {
                start += 1;
            }
        }

        let mut tokens = self.remove_ranges(tokens, &to_part, index);

        // Replace the remaining terms by simpler ones.
        for i in 0..tokens.len() {
            let replacements: &[&str] = match tokens[i].chars().next() {
                Some('"' | '\'') => &["1", "\"a\"", "\"\""],
                Some(':' | '<') => &[":p", ":a"],
                _ => continue,
            };
            for replacement in replacements {
                if tokens[i] == *replacement {
                    break;
                }
                let mut candidate = tokens.clone();
                (*replacement).clone_into(&mut candidate[i]);
                if self.try_part(index, to_part(&candidate)) {
                    tokens = candidate;
                    break;
                }
            }
        }
    }
}
