use datafusion::logical_expr::utils::expr_to_columns;
use datafusion::logical_expr::{Expr, Operator};
use std::collections::HashSet;

/// Estimates the number of results of quad patterns and their joins.
///
/// The number of results of a set of patterns is the product of their sizes and a selectivity for
/// each join. The selectivity of joining two columns is `1 / max(a, b)`, where `a` and `b` are the
/// sizes of the domains from which the values are drawn (i.e., the smaller domain is contained in the
/// larger one). The estimate only depends on the set of patterns, not on their order.
///
/// The domain consists of the distinct values of the column. However, if the pattern has a bound
/// subject or object (e.g., `?s :type :Product`), its values are only a sample of a larger domain:
/// the subjects of two such patterns are not contained in each other. In this case, the domain is
/// assumed to have at least the size of the smallest other domain of the variable that is not a
/// sample.
pub(super) struct CardinalityEstimator {
    patterns: Vec<PatternEstimate>,
    joins: Vec<VariableJoins>,
    filters: Vec<FilterEstimate>,
}

/// The estimate for a single pattern.
#[derive(Debug, Clone)]
pub(super) struct PatternEstimate {
    pub rows: f64,
    pub columns: Vec<ColumnEstimate>,
    /// Whether the subject or object is bound.
    pub is_sample: bool,
}

#[derive(Debug, Clone)]
pub(super) struct ColumnEstimate {
    pub name: String,
    /// The number of distinct values in the column.
    pub distinct: f64,
}

/// The joins of the patterns that have a common variable.
struct VariableJoins {
    /// The patterns that contain the variable and the size of the domain (ascending).
    patterns: Vec<(usize, f64)>,
}

struct FilterEstimate {
    /// The patterns that contain each of the columns of the filter.
    patterns_per_column: Vec<u64>,
    selectivity: f64,
}

/// The result of a pattern never becomes smaller than this value. Otherwise, a single estimate of
/// zero hides the cost of all other joins.
const MIN_ROWS: f64 = 0.1;

impl CardinalityEstimator {
    /// Creates a new [`CardinalityEstimator`] for (at most 64) `patterns`.
    pub fn new(mut patterns: Vec<PatternEstimate>) -> Self {
        assert!(patterns.len() <= 64, "Patterns are represented as bits");
        for pattern in &mut patterns {
            pattern.rows = pattern.rows.max(MIN_ROWS);
            for column in &mut pattern.columns {
                column.distinct = column.distinct.min(pattern.rows).max(1.0);
            }
        }
        let joins = find_joins(&patterns);
        Self {
            patterns,
            joins,
            filters: Vec::new(),
        }
    }

    /// Adds a filter that is evaluated as soon as all of its columns are available.
    ///
    /// Filters without columns are ignored.
    pub fn add_filter(&mut self, filter: &Expr) {
        let mut columns = HashSet::new();
        if expr_to_columns(filter, &mut columns).is_err() || columns.is_empty() {
            return;
        }
        let patterns_per_column = columns
            .iter()
            .map(|column| {
                self.patterns
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| p.columns.iter().any(|c| c.name == column.name))
                    .fold(0, |mask, (idx, _)| mask | 1 << idx)
            })
            .collect::<Vec<u64>>();
        let distinct = columns
            .iter()
            .flat_map(|column| {
                self.patterns.iter().filter_map(move |p| {
                    let column = p.columns.iter().find(|c| c.name == column.name)?;
                    Some(column.distinct)
                })
            })
            .fold(1.0, f64::max);
        self.filters.push(FilterEstimate {
            patterns_per_column,
            selectivity: match filter_kind(filter) {
                FilterKind::Equality => 1.0 / distinct,
                FilterKind::Inequality => 1.0,
                FilterKind::Range => 1.0 / 3.0,
                FilterKind::Other => 0.5,
            },
        });
    }

    /// Estimates the number of rows of a single pattern before applying any filter.
    pub fn pattern_rows(&self, pattern: usize) -> f64 {
        self.patterns[pattern].rows
    }

    /// Estimates the number of distinct values of `column` in the given pattern.
    pub fn distinct_values(&self, pattern: usize, column: &str) -> Option<f64> {
        self.patterns[pattern]
            .columns
            .iter()
            .find(|c| c.name == column)
            .map(|c| c.distinct)
    }

    /// Estimates the number of rows of joining all patterns in the bit set `patterns`.
    pub fn join_rows(&self, patterns: u64) -> f64 {
        let mut rows = 1.0;
        for (idx, pattern) in self.patterns.iter().enumerate() {
            if patterns & 1 << idx != 0 {
                rows *= pattern.rows;
            }
        }

        // The patterns that are already connected, represented by the smallest pattern.
        let mut groups = [0_u8; 64];
        for (idx, group) in groups.iter_mut().enumerate() {
            *group = idx as u8;
        }
        for join in &self.joins {
            let mut joined = join
                .patterns
                .iter()
                .filter(|(pattern, _)| patterns & 1 << *pattern != 0);
            let Some((base_pattern, _)) = joined.next() else {
                continue;
            };
            for (other_pattern, domain) in joined {
                let selectivity = 1.0 / domain;
                let (a, b) = (groups[*base_pattern], groups[*other_pattern]);
                if a == b {
                    // The patterns are already joined on another variable. Usually, the variables
                    // are correlated.
                    rows *= selectivity.sqrt();
                } else {
                    rows *= selectivity;
                    for group in &mut groups {
                        if *group == b {
                            *group = a;
                        }
                    }
                }
            }
        }

        for filter in &self.filters {
            let is_evaluated = filter
                .patterns_per_column
                .iter()
                .all(|column| column & patterns != 0);
            if is_evaluated {
                rows *= filter.selectivity;
            }
        }
        rows
    }
}

/// Determines the selectivity of a filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterKind {
    Equality,
    Inequality,
    Range,
    Other,
}

/// Classifies a filter by its outermost comparison.
fn filter_kind(filter: &Expr) -> FilterKind {
    match filter {
        Expr::Alias(alias) => filter_kind(&alias.expr),
        Expr::BinaryExpr(binary) => match binary.op {
            Operator::Eq | Operator::IsNotDistinctFrom => FilterKind::Equality,
            Operator::NotEq | Operator::IsDistinctFrom => FilterKind::Inequality,
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                FilterKind::Range
            }
            _ => FilterKind::Other,
        },
        Expr::ScalarFunction(function) => match function.name() {
            "EBV" => function.args.first().map_or(FilterKind::Other, filter_kind),
            "EQ" | "sameTerm" => FilterKind::Equality,
            "LT" | "LEQ" | "GT" | "GEQ" => FilterKind::Range,
            _ => FilterKind::Other,
        },
        Expr::Not(expr) if filter_kind(expr) == FilterKind::Equality => {
            FilterKind::Inequality
        }
        Expr::IsNotNull(_) => FilterKind::Inequality,
        _ => FilterKind::Other,
    }
}

/// Finds the variables that occur in multiple patterns.
fn find_joins(patterns: &[PatternEstimate]) -> Vec<VariableJoins> {
    let mut names = patterns
        .iter()
        .flat_map(|pattern| pattern.columns.iter().map(|c| c.name.as_str()))
        .collect::<Vec<_>>();
    names.sort_unstable();
    names.dedup();

    let mut joins = Vec::new();
    for name in names {
        let columns = patterns.iter().enumerate().filter_map(|(idx, pattern)| {
            let column = pattern.columns.iter().find(|c| c.name == name)?;
            Some((idx, column.distinct, pattern.is_sample))
        });
        let smallest_domain = columns
            .clone()
            .filter(|(_, _, is_sample)| !is_sample)
            .map(|(_, distinct, _)| distinct)
            .fold(f64::INFINITY, f64::min);
        let mut patterns = columns
            .map(|(idx, distinct, is_sample)| match is_sample {
                true if smallest_domain.is_finite() => {
                    (idx, distinct.max(smallest_domain))
                }
                _ => (idx, distinct),
            })
            .collect::<Vec<_>>();
        if patterns.len() > 1 {
            patterns.sort_by(|(_, a), (_, b)| a.total_cmp(b));
            joins.push(VariableJoins { patterns });
        }
    }
    joins
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use datafusion::logical_expr::{col, lit};

    /// Creates a pattern from its rows and the distinct values of its columns.
    pub fn pattern(rows: f64, columns: &[(&str, f64)]) -> PatternEstimate {
        let columns = columns.iter().map(|(name, distinct)| ColumnEstimate {
            name: (*name).to_owned(),
            distinct: *distinct,
        });
        PatternEstimate {
            rows,
            columns: columns.collect(),
            is_sample: false,
        }
    }

    /// Creates a pattern with a bound object.
    fn sample(rows: f64, subject: &str) -> PatternEstimate {
        PatternEstimate {
            is_sample: true,
            ..pattern(rows, &[(subject, rows)])
        }
    }

    #[track_caller]
    fn assert_rows(estimator: &CardinalityEstimator, patterns: u64, expected: f64) {
        let actual = estimator.join_rows(patterns);
        assert!(
            (actual / expected - 1.0).abs() < 1e-9,
            "{actual} instead of {expected}"
        );
    }

    #[test]
    fn stars_and_chains() {
        let estimator = CardinalityEstimator::new(vec![
            pattern(10_000.0, &[("s", 10_000.0), ("friend", 6_000.0)]),
            pattern(2_000.0, &[("s", 2_000.0), ("name", 2_000.0)]),
            pattern(8_000.0, &[("friend", 8_000.0), ("age", 80.0)]),
        ]);
        assert_rows(&estimator, 0b011, 2_000.0);
        assert_rows(&estimator, 0b101, 10_000.0);
        assert_rows(&estimator, 0b111, 2_000.0);
        // A Cartesian product.
        assert_rows(&estimator, 0b110, 16_000_000.0);
    }

    #[test]
    fn hubs_explode() {
        let lives_in = |s| pattern(10_000.0, &[(s, 10_000.0), ("city", 100.0)]);
        let estimator = CardinalityEstimator::new(vec![lives_in("a"), lives_in("b")]);
        assert_rows(&estimator, 0b11, 1_000_000.0);
    }

    #[test]
    fn bound_objects_are_independent() {
        let estimator = CardinalityEstimator::new(vec![
            sample(100.0, "s"),
            sample(50.0, "s"),
            pattern(1_000.0, &[("s", 1_000.0), ("label", 900.0)]),
            pattern(5_000.0, &[("s", 5_000.0), ("feature", 80.0)]),
        ]);
        assert_rows(&estimator, 0b0011, 5.0);
        assert_rows(&estimator, 0b0101, 100.0);
        assert_rows(&estimator, 0b0111, 5.0);

        // Without another pattern, the size of the domain is unknown.
        let estimator =
            CardinalityEstimator::new(vec![sample(100.0, "s"), sample(50.0, "s")]);
        assert_rows(&estimator, 0b11, 50.0);
    }

    /// The second common variable is considered to be correlated.
    #[test]
    fn cycles_are_damped() {
        let columns = [("a", 100.0), ("b", 100.0)];
        let estimator = CardinalityEstimator::new(vec![
            pattern(1_000.0, &columns),
            pattern(1_000.0, &columns),
        ]);
        assert_rows(&estimator, 0b11, 1_000.0);
    }

    #[test]
    fn distinct_values_are_limited_by_the_rows() {
        let estimator = CardinalityEstimator::new(vec![pattern(5.0, &[("s", 100.0)])]);
        assert_eq!(estimator.distinct_values(0, "s"), Some(5.0));
        assert_eq!(estimator.distinct_values(0, "o"), None);
    }

    #[test]
    fn filters_reduce_the_estimate_once_all_columns_are_available() {
        let mut estimator = CardinalityEstimator::new(vec![
            pattern(3_000.0, &[("a", 3_000.0), ("n", 1_000.0)]),
            pattern(3_000.0, &[("a", 3_000.0), ("o", 500.0)]),
        ]);
        estimator.add_filter(&col("n").eq(col("o")));
        estimator.add_filter(&col("n").gt(lit("a")));
        assert_rows(&estimator, 0b01, 1_000.0);
        assert_rows(&estimator, 0b10, 3_000.0);
        assert_rows(&estimator, 0b11, 1.0);
    }
}
