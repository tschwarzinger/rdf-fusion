use crate::bgp::cardinality::{CardinalityEstimator, HashedQuadPattern, ScanRows};
use crate::bgp::planner::{PreparedPattern, references_any};
use datafusion::common::Column;
use datafusion::common::stats::Precision;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::utils::expr_to_columns;
use rdf_fusion_common::QuadComponent;
use rdf_fusion_extensions::storage::statistics::QuadStatistics;
use rdf_fusion_logical::quad_pattern::QuadPatternNode;
use std::collections::{HashMap, HashSet};
use tracing::debug;

/// The order in which the patterns of a BGP are joined.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum JoinTree {
    /// The pattern with the given index.
    Pattern(usize),
    /// Joins the build side (left) with the probe side (right).
    Join(Box<JoinTree>, Box<JoinTree>),
}

impl JoinTree {
    pub(super) fn join(build: JoinTree, probe: JoinTree) -> Self {
        Self::Join(Box::new(build), Box::new(probe))
    }

    /// The indexes of the patterns in the tree.
    pub(super) fn contained_patterns(&self) -> Vec<usize> {
        match self {
            JoinTree::Pattern(idx) => vec![*idx],
            JoinTree::Join(build, probe) => {
                let mut result = build.contained_patterns();
                result.extend(probe.contained_patterns());
                result
            }
        }
    }
}

/// The parts of a BGP that are necessary for optimizing the join order.
pub(super) struct OptimizerInput<'a> {
    pub patterns: &'a [PreparedPattern],
    /// The logical nodes of the `patterns`.
    pub nodes: &'a [&'a QuadPatternNode],
    pub hashed_patterns: &'a [HashedQuadPattern],
    pub filters: &'a [Expr],
    pub columns_to_decode: &'a [Column],
    /// The orders in which the storage can look up quads.
    pub sort_orders: Vec<Vec<QuadComponent>>,
    /// The maximum number of values for looking up rows on the probe side.
    pub max_lookup_values: usize,
}

/// The join tree of the heuristic is retained if the cost of the best tree is not lower than this
/// share. Small differences are within the error of the estimates.
const MAX_COST_RATIO: f64 = 0.8;

/// The join tree of the heuristic is retained if the optimizer saves less. This corresponds to about
/// 0.2 ms.
const MIN_SAVED_COST: f64 = 20_000.0;

impl OptimizerInput<'_> {
    /// Replaces the `join_trees` with cheaper ones. Each tree consists of the same patterns as
    /// before.
    pub(super) fn optimize(
        &self,
        statistics: &QuadStatistics,
        join_trees: &mut [JoinTree],
    ) {
        let mut variables = Variables::default();
        for pattern in self.patterns {
            variables.add(pattern);
        }
        if variables.names.len() > u64::BITS as usize {
            return;
        }

        let estimator = self.create_estimator(statistics);
        let optimizer = JoinOptimizer {
            estimator: &estimator,
            patterns: (0..self.patterns.len())
                .map(|idx| self.pattern_cost(idx, &estimator, &variables))
                .collect(),
            filters: self.nested_loop_filters(&variables),
            max_pushed_values: self.max_lookup_values as f64,
            row_cost: self.row_cost(),
        };
        for tree in join_trees {
            let patterns = tree
                .contained_patterns()
                .into_iter()
                .fold(0, |acc, idx| acc | 1 << idx);
            let cost = optimizer.cost(tree);
            if cost < MIN_SAVED_COST {
                continue;
            }
            let Some((best, best_cost)) = optimizer.optimize(patterns) else {
                continue;
            };
            debug!(
                "Estimated {} rows. Cost of the heuristic: {cost}, cost of the optimizer: {best_cost}",
                estimator.join_rows(patterns)
            );
            if best_cost < cost * MAX_COST_RATIO && best_cost + MIN_SAVED_COST < cost {
                *tree = best;
            }
        }
    }

    /// The cost of processing a row, see [`JoinOptimizer::row_cost`].
    fn row_cost(&self) -> f64 {
        if self.has_object_ids() {
            1.0
        } else {
            DECODED_ROW_COST
        }
    }

    fn has_object_ids(&self) -> bool {
        self.patterns.iter().all(|pattern| {
            let schema = pattern.exec.schema();
            schema
                .fields()
                .iter()
                .all(|field| field.data_type().is_primitive())
        })
    }

    fn create_estimator<'a>(
        &self,
        statistics: &'a QuadStatistics,
    ) -> CardinalityEstimator<'a> {
        let scan_rows = self
            .patterns
            .iter()
            .map(|pattern| match pattern.num_rows {
                Precision::Exact(rows) => ScanRows::Exact(rows),
                Precision::Inexact(rows) => ScanRows::AtMost(rows),
                Precision::Absent => ScanRows::Unknown,
            })
            .collect::<Vec<_>>();
        // Variables that have been bound to a constant while planning are not part of the node.
        let bound_columns = self
            .patterns
            .iter()
            .zip(self.nodes)
            .map(|(pattern, node)| {
                let schema = pattern.exec.schema();
                let names = schema.fields().iter().map(|f| f.name());
                names
                    .filter(|name| !is_variable(node, name))
                    .cloned()
                    .collect()
            })
            .collect::<Vec<_>>();
        let mut estimator = CardinalityEstimator::new(
            statistics,
            self.hashed_patterns,
            &scan_rows,
            &bound_columns,
        );
        // Filters on decoded columns are evaluated after joining all patterns. Hence, they do not
        // reduce the intermediate results.
        let has_object_ids = self.has_object_ids();
        for filter in self.filters {
            if !has_object_ids || !references_any(filter, self.columns_to_decode) {
                estimator.add_filter(filter);
            }
        }
        estimator
    }

    fn pattern_cost(
        &self,
        idx: usize,
        estimator: &CardinalityEstimator<'_>,
        variables: &Variables,
    ) -> PatternCost {
        let pattern = &self.patterns[idx];
        let scanned_rows = match pattern.num_rows.get_value() {
            _ if pattern.is_materialized => 0.0,
            Some(rows) => *rows as f64,
            None => estimator.pattern_rows(idx),
        };

        let quad_pattern = self.nodes[idx].quad_pattern();
        let bound = quad_pattern.bound_components();
        let components = quad_pattern.compute_projected_components();
        let lookup_variables = self
            .sort_orders
            .iter()
            .filter_map(|order| order.iter().find(|c| !bound.contains(c)))
            .filter_map(|component| {
                let (_, name) = components.iter().find(|(c, _)| c == component)?;
                variables.mask(name)
            })
            .fold(0, |acc, mask| acc | mask);
        PatternCost {
            variables: variables.patterns[idx],
            scanned_rows,
            lookup_variables,
            distinct: components
                .iter()
                .filter_map(|(_, name)| {
                    let variable = *variables.names.get(name)?;
                    Some((variable, estimator.distinct_values(idx, name)?))
                })
                .collect(),
        }
    }

    /// Returns the variables of the filters that connect patterns in a nested loop join.
    ///
    /// Evaluating a filter on columns that must be decoded decodes the columns in the join tree.
    /// Hence, these filters are not considered (see `BgpPlanner::create_heuristic_join_trees`).
    fn nested_loop_filters(&self, variables: &Variables) -> Vec<u64> {
        self.filters
            .iter()
            .filter_map(|filter| {
                let mut columns = HashSet::new();
                expr_to_columns(filter, &mut columns).ok()?;
                let must_decode = columns.iter().any(|c| {
                    self.columns_to_decode
                        .iter()
                        .any(|decode| decode.name == c.name)
                });
                if must_decode || columns.len() < 2 {
                    return None;
                }
                columns
                    .iter()
                    .map(|c| variables.mask(&c.name))
                    .try_fold(0, |acc, mask| Some(acc | mask?))
            })
            .collect()
    }
}

fn is_variable(node: &QuadPatternNode, name: &str) -> bool {
    node.quad_pattern()
        .compute_projected_components()
        .iter()
        .any(|(_, variable)| variable == name)
}

/// Assigns a bit to each variable of a BGP.
#[derive(Default)]
struct Variables {
    names: HashMap<String, usize>,
    /// The bit set of the variables in each pattern.
    patterns: Vec<u64>,
}

impl Variables {
    fn add(&mut self, pattern: &PreparedPattern) {
        let mut mask = 0;
        for field in pattern.exec.schema().fields() {
            let next = self.names.len();
            let bit = *self.names.entry(field.name().clone()).or_insert(next);
            mask |= 1_u64.checked_shl(bit as u32).unwrap_or(0);
        }
        self.patterns.push(mask);
    }

    fn mask(&self, name: &str) -> Option<u64> {
        self.names.get(name).map(|bit| 1 << bit)
    }
}

/// The cost of a pattern that is relevant for the [`JoinOptimizer`].
#[derive(Debug, Clone)]
pub(super) struct PatternCost {
    /// The bit set of the variables in the pattern.
    pub variables: u64,
    /// The number of rows that a full scan reads. Zero if the pattern is already materialized.
    pub scanned_rows: f64,
    /// The variables for which the storage can look up a few values without scanning the entire
    /// pattern.
    pub lookup_variables: u64,
    /// The variables (positions of their bits) and the number of their distinct values.
    pub distinct: Vec<(usize, f64)>,
}

/// The weights of the operations in the cost model, relative to reading a row of a scan (about 10 ns
/// for object ids).
///
/// The hash table is more expensive to build than to probe. Furthermore, rows on the build side
/// must be buffered.
const BUILD_ROW_COST: f64 = 2.0;
const PROBE_ROW_COST: f64 = 1.0;
const OUTPUT_ROW_COST: f64 = 1.0;
const NESTED_LOOP_ROW_COST: f64 = 0.1;

/// The cost of pushing a distinct value of the build side into the scans on the probe side (about
/// 40 µs). Pruning the files, reading the pages of the value, and evaluating the filter is expensive
/// compared to scanning a few pages completely, regardless of the size of the scan.
const PUSHED_VALUE_COST: f64 = 4096.0;

/// The cost of each row on the build side if its values are pushed into the probe side. The pushed
/// list contains duplicates.
const PUSHED_ROW_COST: f64 = 100.0;

/// The cost of processing a row if the terms are not encoded as object ids. Reading a string that
/// passes the pushed filters takes 1 µs or more.
const DECODED_ROW_COST: f64 = 20.0;

/// The maximum number of patterns for which all join trees are enumerated. If all patterns have a
/// common variable (stars), the enumeration takes less than 1 ms for 8 patterns, but 4 ms for 10.
const MAX_EXHAUSTIVE_PATTERNS: usize = 8;

/// Finds the cheapest order for joining the patterns of a BGP.
///
/// The cost of a plan is the number of rows that are read by the scans, inserted into hash tables,
/// probed, and produced. The probe side of a hash join is filtered by the values of the build side
/// (sideways information passing). If there are only a few values, they are always pushed into the
/// scans, and the storage looks them up instead of scanning the entire pattern. The cost model
/// includes this decision but cannot influence it.
pub(super) struct JoinOptimizer<'a> {
    pub estimator: &'a CardinalityEstimator<'a>,
    pub patterns: Vec<PatternCost>,
    /// The variables of the filters that can be evaluated in a nested loop join.
    pub filters: Vec<u64>,
    /// The maximum number of distinct values that are pushed into the probe side as a list.
    pub max_pushed_values: f64,
    /// The cost of processing a row, relative to a row of object ids. In contrast, the cost of
    /// pushing values into the scans hardly depends on the encoding.
    pub row_cost: f64,
}

/// A plan for a set of patterns.
#[derive(Debug, Clone)]
struct Plan {
    tree: JoinTree,
    patterns: u64,
    variables: u64,
    rows: f64,
    cost: f64,
}

impl JoinOptimizer<'_> {
    /// Returns the cheapest join tree for the given set of patterns.
    ///
    /// Returns [`None`] if the patterns are not connected.
    pub(super) fn optimize(&self, patterns: u64) -> Option<(JoinTree, f64)> {
        let plan = if patterns.count_ones() as usize <= MAX_EXHAUSTIVE_PATTERNS {
            self.enumerate(patterns)
        } else {
            self.join_greedily(patterns)
        };
        plan.map(|plan| (plan.tree, plan.cost))
    }

    /// Computes the cost of an existing join tree.
    pub(super) fn cost(&self, tree: &JoinTree) -> f64 {
        self.plan_tree(tree).cost
    }

    fn plan_tree(&self, tree: &JoinTree) -> Plan {
        match tree {
            JoinTree::Pattern(idx) => self.plan_pattern(*idx),
            JoinTree::Join(build, probe) => {
                let build = self.plan_tree(build);
                let probe = self.plan_tree(probe);
                let rows = self.estimator.join_rows(build.patterns | probe.patterns);
                self.plan_join(&build, &probe, rows)
            }
        }
    }

    fn plan_pattern(&self, idx: usize) -> Plan {
        Plan {
            tree: JoinTree::Pattern(idx),
            patterns: 1 << idx,
            variables: self.patterns[idx].variables,
            rows: self.estimator.join_rows(1 << idx),
            cost: self.patterns[idx].scanned_rows * self.row_cost,
        }
    }

    fn plan_join(&self, build: &Plan, probe: &Plan, rows: f64) -> Plan {
        Plan {
            tree: JoinTree::join(build.tree.clone(), probe.tree.clone()),
            patterns: build.patterns | probe.patterns,
            variables: build.variables | probe.variables,
            rows,
            cost: self.join_cost(build, probe, rows),
        }
    }

    fn join_cost(&self, build: &Plan, probe: &Plan, rows: f64) -> f64 {
        let common = build.variables & probe.variables;
        if common == 0 {
            // The smaller side is buffered.
            return build.cost
                + probe.cost
                + self.row_cost
                    * (build.rows
                        + build.rows * probe.rows * NESTED_LOOP_ROW_COST
                        + rows * OUTPUT_ROW_COST);
        }

        let mut probe_cost = probe.cost + probe.rows * PROBE_ROW_COST * self.row_cost;
        if probe.cost > 0.0
            && let pushed_values = self.distinct_values(build, common)
            && pushed_values <= self.max_pushed_values
        {
            let pushdown_cost =
                pushed_values * PUSHED_VALUE_COST + build.rows * PUSHED_ROW_COST;
            probe_cost = match &probe.tree {
                JoinTree::Pattern(idx)
                    if self.patterns[*idx].lookup_variables & common != 0 =>
                {
                    pushdown_cost + rows * PROBE_ROW_COST * self.row_cost
                }
                _ => probe_cost + pushdown_cost,
            };
        }
        build.cost
            + probe_cost
            + self.row_cost * (build.rows * BUILD_ROW_COST + rows * OUTPUT_ROW_COST)
    }

    /// Estimates the number of distinct values that a plan has for the given variables.
    fn distinct_values(&self, plan: &Plan, variables: u64) -> f64 {
        let mut result = 1.0;
        let mut remaining = variables;
        while remaining != 0 {
            let variable = remaining.trailing_zeros() as usize;
            remaining &= remaining - 1;
            let distinct = self
                .patterns
                .iter()
                .enumerate()
                .filter(|(idx, _)| plan.patterns & 1 << idx != 0)
                .filter_map(|(_, pattern)| {
                    let (_, distinct) =
                        pattern.distinct.iter().find(|(v, _)| *v == variable)?;
                    Some(*distinct)
                })
                .fold(f64::INFINITY, f64::min);
            result *= distinct;
        }
        result.min(plan.rows).max(1.0)
    }

    /// Whether the plans have a common variable or enable a filter.
    fn is_connected(&self, a: u64, b: u64) -> bool {
        a & b != 0
            || self.filters.iter().any(|filter| {
                filter & a != 0 && filter & b != 0 && filter & !(a | b) == 0
            })
    }

    /// Finds the cheapest plan with dynamic programming over the subsets of `patterns`.
    fn enumerate(&self, patterns: u64) -> Option<Plan> {
        let indexes = (0..64)
            .filter(|idx| patterns & 1 << idx != 0)
            .collect::<Vec<usize>>();
        // The sets are represented by bits that refer to the positions in `indexes`.
        let num_sets = 1_usize << indexes.len();
        let to_patterns = |set: usize| {
            indexes
                .iter()
                .enumerate()
                .filter(|(position, _)| set & 1 << position != 0)
                .fold(0_u64, |acc, (_, idx)| acc | 1 << idx)
        };

        let mut plans: Vec<Option<Plan>> = vec![None; num_sets];
        for (position, idx) in indexes.iter().enumerate() {
            plans[1 << position] = Some(self.plan_pattern(*idx));
        }
        for set in 1..num_sets {
            if set.is_power_of_two() {
                continue;
            }
            let mut rows = None;
            let mut best: Option<(usize, f64)> = None;
            let mut build_set = (set - 1) & set;
            while build_set != 0 {
                if let (Some(build), Some(probe)) =
                    (&plans[build_set], &plans[set & !build_set])
                    && self.is_connected(build.variables, probe.variables)
                {
                    let rows = *rows.get_or_insert_with(|| {
                        self.estimator.join_rows(to_patterns(set))
                    });
                    // The probe side may be cheaper if values are looked up.
                    if best.is_some_and(|(_, best_cost)| build.cost >= best_cost) {
                        build_set = (build_set - 1) & set;
                        continue;
                    }
                    let cost = self.join_cost(build, probe, rows);
                    if best.is_none_or(|(_, best_cost)| cost < best_cost) {
                        best = Some((build_set, cost));
                    }
                }
                build_set = (build_set - 1) & set;
            }
            if let (Some((build_set, _)), Some(rows)) = (best, rows)
                && let (Some(build), Some(probe)) =
                    (&plans[build_set], &plans[set & !build_set])
            {
                plans[set] = Some(self.plan_join(build, probe, rows));
            }
        }
        plans.pop().flatten()
    }

    /// Repeatedly joins the two plans that are the cheapest to join (greedy operator ordering).
    fn join_greedily(&self, patterns: u64) -> Option<Plan> {
        let mut plans = (0..64)
            .filter(|idx| patterns & 1 << idx != 0)
            .map(|idx| self.plan_pattern(idx))
            .collect::<Vec<_>>();
        let mut rows = HashMap::<u64, f64>::new();
        while plans.len() > 1 {
            let mut best: Option<(usize, usize, f64, f64)> = None;
            for (i, build) in plans.iter().enumerate() {
                for (j, probe) in plans.iter().enumerate() {
                    if i == j || !self.is_connected(build.variables, probe.variables) {
                        continue;
                    }
                    let joined = build.patterns | probe.patterns;
                    let rows = *rows
                        .entry(joined)
                        .or_insert_with(|| self.estimator.join_rows(joined));
                    // The scans have to be executed in any case.
                    let cost =
                        self.join_cost(build, probe, rows) - build.cost - probe.cost;
                    if best.is_none_or(|(_, _, best_cost, _)| cost < best_cost) {
                        best = Some((i, j, cost, rows));
                    }
                }
            }
            let (i, j, _, rows) = best?;
            let joined = self.plan_join(&plans[i], &plans[j], rows);
            plans.swap_remove(i.max(j));
            plans.swap_remove(i.min(j));
            plans.push(joined);
        }
        plans.pop()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bgp::cardinality::tests::{collect, estimator, pattern};
    use rdf_fusion_common::QuadPattern;
    use rdf_fusion_extensions::storage::statistics::QuadStatistics;

    /// 10,000 persons with an age and 5 follows (100 hubs), 10 of them are moderators, and 10,000
    /// posts that are not related to them.
    fn example() -> QuadStatistics {
        let persons = (0..10_000).flat_map(|i| {
            let person = format!("person{i}");
            let mut result = vec![
                (person.clone(), "type", "Person".to_owned()),
                (person.clone(), "age", format!("age{}", i % 70)),
            ];
            result.extend((0..5).map(|f| {
                (
                    person.clone(),
                    "follows",
                    format!("person{}", (i * 5 + f) % 100),
                )
            }));
            if i % 1000 == 7 {
                result.push((person, "moderates", format!("tag{i}")));
            }
            result
        });
        let posts = (0..10_000).map(|i| (format!("post{i}"), "type", "Post".to_owned()));
        collect(persons.chain(posts))
    }

    async fn optimize(patterns: &[QuadPattern]) -> (JoinTree, f64, f64) {
        let statistics = example();
        let estimator = estimator(&statistics, patterns).await;
        let mut names = Vec::<String>::new();
        let costs = patterns
            .iter()
            .enumerate()
            .map(|(idx, pattern)| {
                let mut variables = 0;
                let mut distinct = Vec::new();
                for (_, name) in pattern.compute_projected_components() {
                    let position = names.iter().position(|n| *n == name);
                    let bit = position.unwrap_or(names.len());
                    variables |= 1 << bit;
                    distinct.push((bit, estimator.distinct_values(idx, &name).unwrap()));
                    if position.is_none() {
                        names.push(name);
                    }
                }
                PatternCost {
                    variables,
                    scanned_rows: estimator.pattern_rows(idx),
                    lookup_variables: 0,
                    distinct,
                }
            })
            .collect::<Vec<_>>();
        let optimizer = JoinOptimizer {
            estimator: &estimator,
            patterns: costs,
            filters: vec![],
            max_pushed_values: 150.0,
            row_cost: 1.0,
        };
        let all = (1 << patterns.len()) - 1;
        let (tree, cost) = optimizer.optimize(all).unwrap();
        assert!((optimizer.cost(&tree) / cost - 1.0).abs() < 1e-9);
        let greedy = optimizer.join_greedily(all).unwrap();
        (tree, cost, greedy.cost)
    }

    /// Returns whether the pattern is joined before any other join is executed.
    fn is_joined_first(tree: &JoinTree, pattern: usize) -> bool {
        match tree {
            JoinTree::Pattern(_) => false,
            JoinTree::Join(build, probe) => match (build.as_ref(), probe.as_ref()) {
                (JoinTree::Pattern(a), JoinTree::Pattern(b)) => {
                    [*a, *b].contains(&pattern)
                }
                _ => is_joined_first(build, pattern) || is_joined_first(probe, pattern),
            },
        }
    }

    #[tokio::test]
    async fn starts_with_the_selective_pattern() {
        let (tree, cost, greedy_cost) = optimize(&[
            pattern("?s type Person"),
            pattern("?s age ?age"),
            pattern("?s follows ?o"),
            pattern("?s moderates ?tag"),
        ])
        .await;
        assert!(is_joined_first(&tree, 3), "{tree:?}");
        assert_eq!(tree.contained_patterns().len(), 4);
        assert!(cost <= greedy_cost);
    }

    #[tokio::test]
    async fn postpones_exploding_joins() {
        // Joining the followers of the hubs creates 500 rows for each hub.
        let (tree, _, _) = optimize(&[
            pattern("?a follows ?hub"),
            pattern("?b follows ?hub"),
            pattern("?a moderates ?tag"),
            pattern("?b moderates ?tag2"),
        ])
        .await;
        let JoinTree::Join(build, probe) = &tree else {
            panic!("Expected a join: {tree:?}");
        };
        // Both sides are reduced first (bushy join tree).
        let mut sides = [build.contained_patterns(), probe.contained_patterns()];
        sides.iter_mut().for_each(|side| side.sort_unstable());
        sides.sort();
        assert_eq!(sides, [vec![0, 2], vec![1, 3]]);
    }

    #[tokio::test]
    async fn disconnected_patterns_are_not_optimized() {
        let statistics = example();
        let patterns = [pattern("?a age ?x"), pattern("?b age ?y")];
        let estimator = estimator(&statistics, &patterns).await;
        let cost = |variables| PatternCost {
            variables,
            scanned_rows: 10.0,
            lookup_variables: 0,
            distinct: vec![],
        };
        let mut optimizer = JoinOptimizer {
            estimator: &estimator,
            patterns: vec![cost(0b0011), cost(0b1100)],
            filters: vec![],
            max_pushed_values: 150.0,
            row_cost: 1.0,
        };
        assert!(optimizer.optimize(0b11).is_none());

        // A filter connects the patterns.
        optimizer.filters.push(0b1010);
        assert!(optimizer.optimize(0b11).is_some());
    }
}
