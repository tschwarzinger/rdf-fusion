use datafusion::common::Result as DFResult;
use datafusion::logical_expr::utils::expr_to_columns;
use datafusion::logical_expr::{Expr, Operator};
use rdf_fusion_common::{
    ActiveGraph, GraphName, NamedNodePattern, QuadComponent, QuadPattern, TermPattern,
    TermRef,
};
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_extensions::storage::statistics::{
    DEFAULT_GRAPH_HASH, DistinctSketch, FrequentTerms, PredicateStatistics,
    QuadStatistics, TermHash, hash_term,
};
use std::borrow::Cow;
use std::cell::OnceCell;
use std::collections::HashSet;

/// A quad pattern whose terms are represented like in the [`QuadStatistics`].
#[derive(Debug, Clone)]
pub struct HashedQuadPattern {
    /// The hashes of the active graphs.
    graphs: GraphSelection,
    subject: Option<TermHash>,
    predicate: Option<TermHash>,
    object: Option<TermHash>,
    /// The names of the variables, and the component each of them binds.
    variables: Vec<(QuadComponent, String)>,
    /// Whether a variable occurs in the subject and in the object.
    subject_equals_object: bool,
    /// Whether a term of the pattern does not exist in the storage.
    has_unknown_term: bool,
}

#[derive(Debug, Clone)]
enum GraphSelection {
    All,
    Named,
    Listed(Vec<TermHash>),
}

impl HashedQuadPattern {
    /// Creates a new [`HashedQuadPattern`] from a `pattern` that is matched against a storage with
    /// the given `encoding`.
    pub async fn try_new(
        pattern: &QuadPattern,
        encoding: &QuadStorageEncoding,
    ) -> DFResult<Self> {
        let mut has_unknown_term = false;
        let mut hash =
            async |term: TermRef<'_>| match encoding.try_encode_term(term).await? {
                Some(term) => hash_term(&term).map(Some),
                None => {
                    has_unknown_term = true;
                    Ok(None)
                }
            };

        let variables = pattern.compute_projected_components();
        let bound = pattern.bound_components();
        let triple = &pattern.triple_pattern;
        let subject = match bound.contains(&QuadComponent::Subject) {
            true => hash(term_ref(&triple.subject)).await?,
            false => None,
        };
        let object = match bound.contains(&QuadComponent::Object) {
            true => hash(term_ref(&triple.object)).await?,
            false => None,
        };
        let predicate = match &triple.predicate {
            NamedNodePattern::NamedNode(node) => hash(node.as_ref().into()).await?,
            NamedNodePattern::Variable(_) => None,
        };
        let graphs = match &pattern.active_graph {
            ActiveGraph::DefaultGraph => GraphSelection::Listed(vec![DEFAULT_GRAPH_HASH]),
            ActiveGraph::AllGraphs => GraphSelection::All,
            ActiveGraph::AnyNamedGraph => GraphSelection::Named,
            ActiveGraph::Union(graphs) => {
                let mut hashes = Vec::with_capacity(graphs.len());
                for graph in graphs {
                    hashes.extend(match graph {
                        GraphName::DefaultGraph => Some(DEFAULT_GRAPH_HASH),
                        GraphName::NamedNode(node) => hash(node.as_ref().into()).await?,
                        GraphName::BlankNode(node) => hash(node.as_ref().into()).await?,
                    });
                }
                // An unknown graph does not imply that the pattern has no matches.
                GraphSelection::Listed(hashes)
            }
        };
        let is_single_graph = pattern.active_graph.is_bound_to_single_graph();

        Ok(Self {
            subject_equals_object: triple.subject == triple.object
                && !bound.contains(&QuadComponent::Subject),
            has_unknown_term: has_unknown_term
                && (is_single_graph || !matches!(graphs, GraphSelection::Listed(_))),
            graphs,
            subject,
            predicate,
            object,
            variables,
        })
    }
}

fn term_ref(pattern: &TermPattern) -> TermRef<'_> {
    match pattern {
        TermPattern::NamedNode(node) => node.as_ref().into(),
        TermPattern::BlankNode(node) => node.as_ref().into(),
        TermPattern::Literal(literal) => literal.as_ref().into(),
        TermPattern::Variable(_) => unreachable!("The component is bound"),
    }
}

/// What is known about the number of rows of a pattern from planning its scan.
#[derive(Debug, Clone, Copy)]
pub enum ScanRows {
    /// The scan returns exactly this number of rows.
    Exact(usize),
    /// The scan reads at most this number of rows.
    AtMost(usize),
    Unknown,
}

/// Estimates the number of results of quad patterns and their joins.
///
/// The number of results of a set of patterns is the product of their sizes and a selectivity for
/// each join. The selectivity of joining the columns `a` and `b` is `overlap / (|a| * |b|)`, where
/// `|a|` and `|b|` are the number of terms from which the values are drawn (e.g., the subjects of
/// a predicate), and `overlap` is the number of common terms. It is derived from the sketches in
/// the [`QuadStatistics`]. The estimate only depends on the set of patterns, not on their order.
pub struct CardinalityEstimator<'a> {
    patterns: Vec<PatternEstimate<'a>>,
    joins: Vec<VariableJoins>,
    filters: Vec<FilterEstimate>,
}

/// The estimate for a single pattern.
struct PatternEstimate<'a> {
    rows: f64,
    columns: Vec<ColumnEstimate<'a>>,
}

struct ColumnEstimate<'a> {
    name: String,
    /// The number of distinct values in the column.
    distinct: f64,
    /// The terms from which the values are drawn.
    domain: Option<Domain<'a>>,
    /// The most frequent values, and the number of rows they refer to.
    frequent: Option<(&'a FrequentTerms, f64)>,
}

#[derive(Clone)]
struct Domain<'a> {
    terms: Cow<'a, DistinctSketch>,
    size: f64,
}

/// The joins of the patterns that have a common variable.
struct VariableJoins {
    /// The patterns that contain the variable, by ascending size of the domain.
    patterns: Vec<usize>,
    /// The selectivity of joining each pair in `patterns` (row-major).
    selectivities: Vec<f64>,
}

struct FilterEstimate {
    /// The patterns that contain each of the columns of the filter.
    patterns_per_column: Vec<u64>,
    selectivity: f64,
}

/// The result of a pattern never becomes smaller than this value. Otherwise, a single estimate of
/// zero hides the cost of all other joins.
const MIN_ROWS: f64 = 0.1;

impl<'a> CardinalityEstimator<'a> {
    /// Creates a new [`CardinalityEstimator`] for (at most 64) `patterns`.
    ///
    /// `bound_columns` are the names of variables that are bound to a single value.
    pub fn new(
        statistics: &'a QuadStatistics,
        patterns: &[HashedQuadPattern],
        scan_rows: &[ScanRows],
        bound_columns: &[Vec<String>],
    ) -> Self {
        assert!(patterns.len() <= 64, "Patterns are represented as bits");
        let all_predicates = OnceCell::new();
        let patterns = patterns
            .iter()
            .enumerate()
            .map(|(idx, pattern)| {
                let rows = scan_rows.get(idx).copied().unwrap_or(ScanRows::Unknown);
                let mut estimate =
                    estimate_pattern(statistics, &all_predicates, pattern, rows);
                let bound_columns = bound_columns.get(idx).into_iter().flatten();
                estimate
                    .columns
                    .extend(bound_columns.map(|name| ColumnEstimate {
                        name: name.clone(),
                        distinct: 1.0,
                        domain: None,
                        frequent: None,
                    }));
                estimate
            })
            .collect::<Vec<_>>();
        let joins = estimate_joins(&patterns);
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
                .enumerate()
                .filter(|(_, pattern)| patterns & 1 << **pattern != 0);
            let Some((base, base_pattern)) = joined.next() else {
                continue;
            };
            for (other, other_pattern) in joined {
                let selectivity = join.selectivities[base * join.patterns.len() + other];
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

fn estimate_pattern<'a>(
    statistics: &'a QuadStatistics,
    all_predicates: &OnceCell<PredicateStatistics>,
    pattern: &HashedQuadPattern,
    scan_rows: ScanRows,
) -> PatternEstimate<'a> {
    // 1. Predicate
    let mut num_predicates = 1.0;
    let (quads, predicate) = match pattern.predicate {
        Some(predicate) => match statistics.predicates().get(&predicate) {
            Some(predicate) => (predicate.quads() as f64, Some(Cow::Borrowed(predicate))),
            None => match statistics.remainder() {
                Some(remainder) => {
                    let distinct = remainder.predicates().estimate().max(1.0);
                    (remainder.statistics().quads() as f64 / distinct, None)
                }
                None => (0.0, None),
            },
        },
        None => {
            num_predicates = statistics.distinct_predicates().max(1.0);
            let all = all_predicates.get_or_init(|| statistics.all_predicates());
            (all.quads() as f64, Some(Cow::Owned(all.clone())))
        }
    };
    let mut rows = quads * graph_selectivity(statistics, &pattern.graphs);

    // 2. Subject and object
    let domain = |terms: Cow<'a, DistinctSketch>| {
        let size = terms.estimate().max(1.0);
        Domain { terms, size }
    };
    let (mut subjects, objects, frequent) = match predicate {
        Some(Cow::Borrowed(predicate)) => (
            Some(domain(Cow::Borrowed(predicate.subjects()))),
            Some(domain(Cow::Borrowed(predicate.objects()))),
            Some(predicate.frequent_objects()),
        ),
        Some(Cow::Owned(predicate)) => (
            Some(domain(Cow::Owned(predicate.subjects().clone()))),
            Some(domain(Cow::Owned(predicate.objects().clone()))),
            None,
        ),
        None => (None, None, None),
    };
    let size = |domain: &Option<Domain<'_>>| {
        // Without statistics, assume few quads per term.
        domain.as_ref().map_or(quads / 2.0, |d| d.size).max(1.0)
    };

    if let Some(object) = pattern.object {
        let selectivity = match frequent {
            Some(frequent) if quads > 0.0 => {
                let (selectivity, entry) =
                    object_selectivity(frequent, object, quads, size(&objects));
                if let Some(entry) = entry {
                    subjects = Some(domain(Cow::Borrowed(entry)));
                }
                selectivity
            }
            _ => 1.0 / size(&objects),
        };
        rows *= selectivity;
    }
    if pattern.subject.is_some() {
        rows /= size(&subjects);
    }
    if pattern.subject_equals_object {
        rows /= size(&subjects).max(size(&objects));
    }
    if pattern.has_unknown_term {
        rows = 0.0;
    }

    // 3. Observations during planning
    match scan_rows {
        ScanRows::Exact(exact) => rows = exact as f64,
        ScanRows::AtMost(bound) => rows = rows.min(bound as f64),
        ScanRows::Unknown => {}
    }
    rows = rows.max(MIN_ROWS);

    let columns = pattern
        .variables
        .iter()
        .map(|(component, name)| {
            let (distinct, domain) = match component {
                QuadComponent::Subject => (size(&subjects), subjects.clone()),
                QuadComponent::Object => (size(&objects), objects.clone()),
                QuadComponent::Predicate => (num_predicates, None),
                QuadComponent::GraphName => {
                    (statistics.graphs().terms().len().max(1) as f64, None)
                }
            };
            ColumnEstimate {
                name: name.clone(),
                distinct: distinct.min(rows).max(1.0),
                domain,
                frequent: frequent
                    .filter(|_| *component == QuadComponent::Object)
                    .map(|frequent| (frequent, quads)),
            }
        })
        .collect();
    PatternEstimate { rows, columns }
}

/// Estimates the share of the quads in the active graphs.
fn graph_selectivity(statistics: &QuadStatistics, graphs: &GraphSelection) -> f64 {
    let quads = statistics.quads() as f64;
    if quads == 0.0 {
        return 1.0;
    }
    let listed = statistics.graphs();
    let share = |graph: TermHash| match listed.get(graph) {
        Some(entry) => entry.count as f64 / quads,
        None if listed.is_complete() => 0.0,
        // At most as many quads as the smallest listed graph.
        None => listed
            .terms()
            .last()
            .map_or(1.0, |entry| entry.count as f64 / quads),
    };
    let selectivity: f64 = match graphs {
        GraphSelection::All => 1.0,
        GraphSelection::Named => 1.0 - share(DEFAULT_GRAPH_HASH),
        GraphSelection::Listed(graphs) => graphs.iter().map(|graph| share(*graph)).sum(),
    };
    selectivity.clamp(0.0, 1.0)
}

/// Estimates the share of the quads with the given object, and returns their subjects if known.
fn object_selectivity(
    frequent: &FrequentTerms,
    object: TermHash,
    quads: f64,
    distinct: f64,
) -> (f64, Option<&DistinctSketch>) {
    if let Some(entry) = frequent.get(object) {
        let selectivity = (entry.count as f64 / quads).min(1.0);
        return (selectivity, entry.subjects.as_ref());
    }
    if frequent.is_complete() {
        return (0.0, None);
    }
    let (share, distinct) = infrequent_objects(frequent, quads, distinct);
    (share / distinct, None)
}

/// Returns the share of the quads whose objects are not listed in `frequent`, and the number of
/// these objects.
fn infrequent_objects(frequent: &FrequentTerms, quads: f64, distinct: f64) -> (f64, f64) {
    if frequent.is_complete() {
        return (0.0, 1.0);
    }
    let share = (1.0 - frequent.total() as f64 / quads).max(0.0);
    let distinct = (distinct - frequent.terms().len() as f64).max(1.0);
    (share, distinct)
}

fn estimate_joins(patterns: &[PatternEstimate<'_>]) -> Vec<VariableJoins> {
    let mut names = patterns
        .iter()
        .flat_map(|pattern| pattern.columns.iter().map(|c| c.name.as_str()))
        .collect::<Vec<_>>();
    names.sort_unstable();
    names.dedup();

    let mut joins = Vec::new();
    for name in names {
        let mut columns = patterns
            .iter()
            .enumerate()
            .filter_map(|(idx, pattern)| {
                let column = pattern.columns.iter().find(|c| c.name == name)?;
                Some((idx, column))
            })
            .collect::<Vec<_>>();
        if columns.len() < 2 {
            continue;
        }
        let domain_size =
            |c: &ColumnEstimate<'_>| c.domain.as_ref().map_or(c.distinct, |d| d.size);
        columns.sort_by(|(_, a), (_, b)| domain_size(a).total_cmp(&domain_size(b)));

        let mut selectivities = vec![1.0; columns.len() * columns.len()];
        for (i, (_, a)) in columns.iter().enumerate() {
            for (j, (_, b)) in columns.iter().enumerate().skip(i + 1) {
                selectivities[i * columns.len() + j] = join_selectivity(a, b);
            }
        }
        joins.push(VariableJoins {
            patterns: columns.iter().map(|(idx, _)| *idx).collect(),
            selectivities,
        });
    }
    joins
}

/// Estimates the share of the pairs of rows that have the same value.
fn join_selectivity(a: &ColumnEstimate<'_>, b: &ColumnEstimate<'_>) -> f64 {
    let (Some(a_domain), Some(b_domain)) = (&a.domain, &b.domain) else {
        // The smaller set of values is contained in the larger one.
        return 1.0 / a.distinct.max(b.distinct);
    };
    let smaller = a_domain.size.min(b_domain.size);
    let overlap = a_domain
        .terms
        .estimate_overlap(&b_domain.terms)
        .unwrap_or(smaller)
        .min(smaller);

    if let (Some((a_frequent, a_quads)), Some((b_frequent, b_quads))) =
        (a.frequent, b.frequent)
        && a_quads > 0.0
        && b_quads > 0.0
    {
        return frequent_join_selectivity(
            (a_frequent, a_quads, a_domain.size),
            (b_frequent, b_quads, b_domain.size),
            overlap,
        );
    }
    overlap / (a_domain.size * b_domain.size)
}

/// Estimates the selectivity of a join between objects, which are often skewed.
fn frequent_join_selectivity(
    (a, a_quads, a_distinct): (&FrequentTerms, f64, f64),
    (b, b_quads, b_distinct): (&FrequentTerms, f64, f64),
    overlap: f64,
) -> f64 {
    let (a_rest, a_rest_distinct) = infrequent_objects(a, a_quads, a_distinct);
    let (b_rest, b_rest_distinct) = infrequent_objects(b, b_quads, b_distinct);

    let mut selectivity = 0.0;
    for entry in a.terms() {
        let share = entry.count as f64 / a_quads;
        selectivity += match b.get(entry.term) {
            Some(other) => share * other.count as f64 / b_quads,
            None => {
                let is_contained = (overlap / a_distinct).min(1.0);
                share * is_contained * b_rest / b_rest_distinct
            }
        };
    }
    for entry in b.terms() {
        if a.get(entry.term).is_none() {
            let is_contained = (overlap / b_distinct).min(1.0);
            let share = entry.count as f64 / b_quads;
            selectivity += share * is_contained * a_rest / a_rest_distinct;
        }
    }
    let rest_overlap = overlap.min(a_rest_distinct).min(b_rest_distinct);
    selectivity + a_rest * b_rest * rest_overlap / (a_rest_distinct * b_rest_distinct)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
    use datafusion::logical_expr::{col, lit};
    use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
    use rdf_fusion_common::{BlankNodeMatchingMode, NamedNode, TriplePattern, Variable};
    use rdf_fusion_extensions::storage::statistics::QuadStatisticsCollector;
    use std::sync::Arc;

    fn node(name: &str) -> NamedNode {
        NamedNode::new_unchecked(format!("http://example.com/{name}"))
    }

    /// Collects the statistics of triples with the given IRIs.
    pub fn collect(
        triples: impl IntoIterator<Item = (String, &'static str, String)>,
    ) -> QuadStatistics {
        let mut triples = triples
            .into_iter()
            .map(|(s, p, o)| [&s, p, &o].map(|name| node(name).to_string()))
            .collect::<Vec<_>>();
        triples.sort_by(|a, b| [&a[1], &a[2], &a[0]].cmp(&[&b[1], &b[2], &b[0]]));
        let column = |idx: usize| -> ArrayRef {
            let values = triples.iter().map(|triple| triple[idx].as_str());
            Arc::new(StringArray::from_iter_values(values))
        };
        let graphs = Arc::new(StringArray::new_null(triples.len())) as ArrayRef;
        let batch = RecordBatch::try_from_iter_with_nullable([
            (COL_GRAPH, graphs, true),
            (COL_SUBJECT, column(0), true),
            (COL_PREDICATE, column(1), true),
            (COL_OBJECT, column(2), true),
        ]);
        let mut collector = QuadStatisticsCollector::new();
        collector.update(&batch.unwrap()).unwrap();
        collector.finish()
    }

    /// Parses patterns like `?s name ?o`.
    pub fn pattern(pattern: &str) -> QuadPattern {
        let terms = pattern.split(' ').collect::<Vec<_>>();
        let term = |text: &str| match text.strip_prefix('?') {
            Some(name) => TermPattern::Variable(Variable::new_unchecked(name)),
            None => TermPattern::NamedNode(node(text)),
        };
        let predicate = match term(terms[1]) {
            TermPattern::Variable(variable) => NamedNodePattern::Variable(variable),
            _ => NamedNodePattern::NamedNode(node(terms[1])),
        };
        QuadPattern::new(
            ActiveGraph::DefaultGraph,
            None,
            TriplePattern {
                subject: term(terms[0]),
                predicate,
                object: term(terms[2]),
            },
            BlankNodeMatchingMode::Variable,
        )
    }

    pub async fn estimator<'a>(
        statistics: &'a QuadStatistics,
        patterns: &[QuadPattern],
    ) -> CardinalityEstimator<'a> {
        let mut hashed = Vec::new();
        for pattern in patterns {
            let encoding = QuadStorageEncoding::String;
            hashed.push(
                HashedQuadPattern::try_new(pattern, &encoding)
                    .await
                    .unwrap(),
            );
        }
        CardinalityEstimator::new(statistics, &hashed, &[], &[])
    }

    async fn estimate(statistics: &QuadStatistics, patterns: &[&str]) -> f64 {
        let patterns = patterns.iter().map(|p| pattern(p)).collect::<Vec<_>>();
        let estimator = estimator(statistics, &patterns).await;
        estimator.join_rows((1 << patterns.len()) - 1)
    }

    #[track_caller]
    fn assert_close(actual: f64, expected: f64) {
        let is_close = (actual / expected - 1.0).abs() < 0.3;
        assert!(is_close, "{actual} instead of {expected}");
    }

    /// 2,000 cats with a name and 3 friends, 8,000 dogs with an owner. Half of them live in the
    /// same city.
    fn example() -> QuadStatistics {
        collect((0..10_000).flat_map(|i| {
            let s = format!("animal{i}");
            let city = if i % 2 == 0 { 0 } else { i % 1000 };
            let mut result = vec![(s.clone(), "livesIn", format!("city{city}"))];
            if i < 2_000 {
                result.push((s.clone(), "type", "Cat".to_owned()));
                result.push((s.clone(), "name", format!("name{i}")));
                for j in 0..3 {
                    let friend = format!("animal{}", (i * 3 + j) % 6_000);
                    result.push((s.clone(), "friend", friend));
                }
            } else {
                result.push((s.clone(), "type", "Dog".to_owned()));
                result.push((s, "owner", format!("owner{}", i % 500)));
            }
            result
        }))
    }

    #[tokio::test]
    async fn single_patterns() {
        let statistics = example();
        assert_close(estimate(&statistics, &["?s type ?o"]).await, 10_000.0);
        assert_close(estimate(&statistics, &["?s type Cat"]).await, 2_000.0);
        assert_close(estimate(&statistics, &["animal5 friend ?o"]).await, 3.0);
        assert_close(estimate(&statistics, &["?s owner owner7"]).await, 16.0);
        assert_close(estimate(&statistics, &["?s ?p ?o"]).await, 36_000.0);
        assert!(estimate(&statistics, &["?s missing ?o"]).await < 1.0);
        assert!(estimate(&statistics, &["?s type Missing"]).await < 1.0);
    }

    #[tokio::test]
    async fn stars_consider_correlations() {
        let statistics = example();
        let cats = ["?s type Cat", "?s name ?n", "?s friend ?f"];
        assert_close(estimate(&statistics, &cats).await, 6_000.0);
        // Dogs have no name.
        let dogs = ["?s type Dog", "?s name ?n"];
        assert!(estimate(&statistics, &dogs).await < 100.0);
    }

    #[tokio::test]
    async fn chains_and_skewed_objects() {
        let statistics = example();
        let friends = ["?a friend ?b", "?b name ?n"];
        assert_close(estimate(&statistics, &friends).await, 2_000.0);

        // The 5,000 inhabitants of the first city dominate the result.
        let neighbors = ["?a livesIn ?c", "?b livesIn ?c"];
        assert_close(estimate(&statistics, &neighbors).await, 25_050_000.0);
    }

    #[tokio::test]
    async fn filters_reduce_the_estimate_once_all_columns_are_available() {
        let statistics = example();
        let patterns = [pattern("?a name ?n"), pattern("?a owner ?o")];
        let mut estimator = estimator(&statistics, &patterns).await;
        let joined = estimator.join_rows(0b11);
        estimator.add_filter(&col("n").eq(col("o")));
        estimator.add_filter(&col("n").gt(lit("a")));
        assert_close(estimator.join_rows(0b01), 2_000.0 / 3.0);
        assert!(estimator.join_rows(0b11) < joined / 1_000.0);
    }

    #[tokio::test]
    async fn observed_rows_take_precedence() {
        let statistics = example();
        let pattern = pattern("?s type Cat");
        let hashed = [
            HashedQuadPattern::try_new(&pattern, &QuadStorageEncoding::String)
                .await
                .unwrap(),
        ];
        for (rows, expected) in [
            (ScanRows::Exact(10), 10.0),
            (ScanRows::AtMost(100), 100.0),
            (ScanRows::AtMost(1_000_000), 2_000.0),
        ] {
            let estimator = CardinalityEstimator::new(&statistics, &hashed, &[rows], &[]);
            assert_close(estimator.pattern_rows(0), expected);
        }
    }
}
