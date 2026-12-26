//! Shared setup for the tests that switch a quad pattern scan to another quad table at execution
//! time, once the dynamic filter of a hash join restricts a column to a few values.
//!
//! The tests themselves live in the `parquet` and `delta` modules.

use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use rdf_fusion_common::config::RdfFusionOptions;
use rdf_fusion_common::{GraphName, Literal, NamedNode, Quad};
use rdf_fusion_execution::results::QueryResults;
use rdf_fusion_execution::sparql::QueryOptions;
use rdf_fusion_execution::{RdfFusionContext, RdfFusionContextBuilder};
use rdf_fusion_extensions::storage::QuadStorage;
use rdf_fusion_sparql_parser::ParserOptions;
use std::sync::Arc;
use url::Url;

/// The number of authors, each with a name.
const NUM_AUTHORS: usize = 20_000;
/// The number of distinct names. Hence, multiple authors share a name.
const NUM_NAMES: usize = 1_000;
/// The number of rows per page. The pages are small, such that a lookup only reads a few of them.
const ROWS_PER_PAGE: usize = 100;

pub(super) const PREFIX: &str = "PREFIX ex: <http://example.org/>";

pub(super) const DISABLE_SWITCHING: (&str, &str) =
    ("rdf_fusion.execution.quad_table_switching", "false");

/// Runs queries against a storage with the quad tables GPOS, GSPO, and GOSP (like dblp).
///
/// The storage contains `NUM_AUTHORS` authors with a name, and publications `pub<k>` that are
/// authored by `k` authors. The names are not ordered like the authors. The Parquet and Delta
/// tests create the storage and use this type to run the queries.
pub(super) struct SwitchTest {
    context: SessionContext,
    storage: Arc<dyn QuadStorage>,
}

/// The result of a query.
pub(super) struct QueryResult {
    /// The sorted solutions.
    pub(super) solutions: Vec<String>,
    /// The executed plan.
    pub(super) execution_plan: Arc<dyn ExecutionPlan>,
    /// The executed plan, with metrics.
    pub(super) plan: String,
    /// The executed plan, without metrics.
    pub(super) plan_without_metrics: String,
    /// The executed plan in the default (non-verbose) format, without metrics.
    pub(super) plan_default: String,
    /// The bytes scanned by the scans during execution.
    pub(super) bytes_scanned: usize,
    /// The bytes scanned by the scans during planning.
    pub(super) bytes_scanned_planning: usize,
    /// The bytes scanned while planning the alternative scans of quad table switches.
    pub(super) switch_bytes_scanned_planning: usize,
    /// The rows decoded by the scans (i.e., not pruned by statistics or the page index).
    pub(super) rows_decoded: usize,
    /// Summarized join nodes in plan order.
    joins: Vec<String>,
    /// Summarized `ParquetQuadScanExec` nodes in plan order.
    scans: Vec<String>,
}

/// Builder for running a switching test scenario and rendering a readable transcript.
pub(super) struct Scenario<'a> {
    test: &'a SwitchTest,
    sparql: String,
    options: Vec<(&'static str, &'static str)>,
    compare_baseline: bool,
    reuse_metadata_cache: bool,
}

impl<'a> Scenario<'a> {
    /// Sets a session option for this scenario.
    pub(super) fn option(mut self, key: &'static str, value: &'static str) -> Self {
        self.options.push((key, value));
        self
    }

    /// Also runs the query with quad table switching disabled, asserting identical solutions
    /// and recording baseline metrics for comparison.
    pub(super) fn compare_with_baseline(mut self) -> Self {
        self.compare_baseline = true;
        self
    }

    /// Reuses the shared `RuntimeEnv` (and its metadata cache) instead of creating a fresh one.
    pub(super) fn reuse_metadata_cache(mut self) -> Self {
        self.reuse_metadata_cache = true;
        self
    }

    /// Executes the scenario and returns its [`ScenarioRun`].
    pub(super) async fn run(self) -> ScenarioRun {
        let query = format!("{PREFIX} {}", self.sparql);
        let result = self
            .test
            .run_inner(&query, &self.options, self.reuse_metadata_cache)
            .await;
        let baseline = if self.compare_baseline {
            let mut baseline_options = self.options.clone();
            baseline_options.push(DISABLE_SWITCHING);
            let baseline = self
                .test
                .run_inner(&query, &baseline_options, self.reuse_metadata_cache)
                .await;
            assert_eq!(
                result.solutions, baseline.solutions,
                "Switched solutions differed from baseline.\nPlan:\n{}",
                result.plan
            );
            Some(baseline)
        } else {
            None
        };
        ScenarioRun {
            options: self.options,
            result,
            baseline,
        }
    }
}

/// The outcome of a [`Scenario`], with a compact [`Self::transcript`] for snapshot assertions.
pub(super) struct ScenarioRun {
    options: Vec<(&'static str, &'static str)>,
    pub(super) result: QueryResult,
    pub(super) baseline: Option<QueryResult>,
}

impl ScenarioRun {
    /// Formats a compact, deterministic transcript of options, solution count, joins, and each
    /// scan's dynamic filter and switching decision.
    pub(super) fn transcript(&self) -> String {
        let mut lines = Vec::new();
        if !self.options.is_empty() {
            let opts = self
                .options
                .iter()
                .map(|(k, v)| format!("{}={v}", k.rsplit('.').next().unwrap_or(k)))
                .collect::<Vec<_>>()
                .join(", ");
            lines.push(format!("options: {opts}"));
        }
        let baseline_note = if self.baseline.is_some() {
            " (matches baseline)"
        } else {
            ""
        };
        lines.push(format!(
            "solutions: {}{baseline_note}",
            self.result.solutions.len()
        ));
        if !self.result.joins.is_empty() {
            lines.push("joins:".to_owned());
            for join in &self.result.joins {
                lines.push(format!("  {join}"));
            }
        }
        lines.push("scans:".to_owned());
        for scan in &self.result.scans {
            lines.push(format!("  {scan}"));
        }
        lines.join("\n")
    }

    /// Asserts that switching scanned at least `factor` times fewer bytes than the baseline.
    pub(super) fn assert_scanned_less_by(&self, factor: usize) {
        let baseline = self
            .baseline
            .as_ref()
            .expect("call compare_with_baseline() before asserting baseline metrics");
        assert!(
            self.result.bytes_scanned * factor < baseline.bytes_scanned,
            "Expected the switched scan to read at least {factor}x less: {} vs. {}",
            self.result.bytes_scanned,
            baseline.bytes_scanned
        );
    }

    /// Asserts that switching decoded at least `factor` times fewer rows than the baseline.
    pub(super) fn assert_decoded_fewer_rows_by(&self, factor: usize) {
        let baseline = self
            .baseline
            .as_ref()
            .expect("call compare_with_baseline() before asserting baseline metrics");
        assert!(
            self.result.rows_decoded * factor < baseline.rows_decoded,
            "Expected the switched scan to decode at least {factor}x fewer rows: {} vs. {}",
            self.result.rows_decoded,
            baseline.rows_decoded
        );
    }
}

impl SwitchTest {
    /// Creates a session context that writes small files and pages.
    pub(super) fn session_context() -> SessionContext {
        SessionContext::new_with_config(
            SessionConfig::new()
                .with_batch_size(1024)
                .with_target_partitions(1)
                .set_usize("datafusion.execution.soft_max_rows_per_output_file", 5_000)
                .set_usize("datafusion.execution.parquet.max_row_group_size", 2_000)
                .set_usize(
                    "datafusion.execution.parquet.data_page_row_count_limit",
                    ROWS_PER_PAGE,
                )
                .set_usize(
                    "datafusion.execution.parquet.write_batch_size",
                    ROWS_PER_PAGE,
                ),
        )
    }

    /// Creates a test for the `storage`, which must contain the [`test_quads`]. The `context` must
    /// have been created with [`SwitchTest::session_context`].
    pub(super) fn new(context: SessionContext, storage: Arc<dyn QuadStorage>) -> Self {
        Self { context, storage }
    }

    /// Returns a session that can write into the storage.
    pub(super) fn writing_session(&self) -> SessionContext {
        rdf_fusion_context(&self.context, Arc::clone(&self.storage), &[])
            .session_context()
            .clone()
    }

    /// Starts a query scenario against this storage. [`PREFIX`] is prepended automatically.
    pub(super) fn query(&self, sparql: &str) -> Scenario<'_> {
        Scenario {
            test: self,
            sparql: sparql.to_owned(),
            options: Vec::new(),
            compare_baseline: false,
            reuse_metadata_cache: false,
        }
    }

    /// Runs the query with the given options, either in a new context (with an empty metadata
    /// cache) or reusing the shared `RuntimeEnv` of this test.
    async fn run_inner(
        &self,
        query: &str,
        options: &[(&str, &str)],
        reuse_metadata_cache: bool,
    ) -> QueryResult {
        let runtime_env = if reuse_metadata_cache {
            self.context.runtime_env()
        } else {
            let runtime_env = SessionContext::new().runtime_env();
            runtime_env.object_store_registry.register_store(
                &Url::parse("memory:///").unwrap(),
                self.context
                    .runtime_env()
                    .object_store(
                        datafusion::datasource::object_store::ObjectStoreUrl::parse(
                            "memory://",
                        )
                        .unwrap(),
                    )
                    .unwrap(),
            );
            runtime_env
        };
        let context =
            SessionContext::new_with_config_rt(self.context.copied_config(), runtime_env);
        let rdf_context =
            rdf_fusion_context(&context, Arc::clone(&self.storage), options);

        let query = rdf_fusion_sparql_parser::parse_query(
            &rdf_context.create_view(),
            query,
            &ParserOptions::default(),
        )
        .unwrap();
        let (results, explanation) = rdf_context
            .execute_query(&query, QueryOptions::default())
            .await
            .unwrap();
        let QueryResults::Solutions(mut stream) = results else {
            panic!("Expected solutions");
        };
        let mut solutions = Vec::new();
        while let Some(solution) = stream.next().await {
            let solution = solution.unwrap();
            solutions.push(
                solution
                    .iter()
                    .map(|(variable, term)| format!("{variable}={term}"))
                    .collect::<Vec<_>>()
                    .join(" "),
            );
        }
        solutions.sort();

        let plan = &explanation.execution_plan;
        let mut joins = Vec::new();
        let mut scans = Vec::new();
        collect_plan_summary(plan, &mut joins, &mut scans);
        QueryResult {
            solutions,
            execution_plan: Arc::clone(plan),
            plan: DisplayableExecutionPlan::with_metrics(plan.as_ref())
                .indent(true)
                .to_string(),
            plan_without_metrics: DisplayableExecutionPlan::new(plan.as_ref())
                .indent(true)
                .to_string(),
            plan_default: DisplayableExecutionPlan::new(plan.as_ref())
                .indent(false)
                .to_string(),
            bytes_scanned: sum_metric(plan, "bytes_scanned"),
            bytes_scanned_planning: sum_metric(plan, "bytes_scanned_planning"),
            switch_bytes_scanned_planning: sum_metric(
                plan,
                "switch_bytes_scanned_planning",
            ),
            rows_decoded: sum_metric(plan, "pushdown_rows_matched")
                + sum_metric(plan, "pushdown_rows_pruned"),
            joins,
            scans,
        }
    }
}

/// Creates an [`RdfFusionContext`] that shares the runtime environment of the `context` and uses
/// its configuration with the given `options`.
pub(super) fn rdf_fusion_context(
    context: &SessionContext,
    storage: Arc<dyn QuadStorage>,
    options: &[(&str, &str)],
) -> RdfFusionContext {
    let mut config = context
        .copied_config()
        .with_option_extension(RdfFusionOptions::default());
    config.options_mut().execution.parquet.pushdown_filters = true;
    for (key, value) in options {
        config.options_mut().set(key, value).unwrap();
    }
    RdfFusionContextBuilder::new()
        .with_storage(storage)
        .with_session_config(Some(config))
        .with_runtime_env(Some(context.runtime_env()))
        .build()
        .unwrap()
}

/// Returns the test data (see [`SwitchTest`]).
pub(super) fn test_quads() -> Vec<Quad> {
    let mut quads = Vec::new();
    for author in 0..NUM_AUTHORS {
        // A permutation of the authors, such that the names are not ordered like the authors.
        let name = (author * 7919) % NUM_NAMES;
        quads.push(Quad::new(
            NamedNode::new_unchecked(format!("http://example.org/author{author:05}")),
            NamedNode::new_unchecked("http://example.org/name"),
            Literal::new_simple_literal(format!("Name {name:04}")),
            GraphName::DefaultGraph,
        ));
    }
    for num_authors in [3, 10, 40] {
        for i in 0..num_authors {
            // Spread the authors across the subjects. Two consecutive authors share a name.
            let author =
                ((i / 2) * 4999 + (i % 2) * NUM_NAMES + num_authors) % NUM_AUTHORS;
            quads.push(quad(
                &format!("http://example.org/pub{num_authors}"),
                "http://example.org/authoredBy",
                &format!("http://example.org/author{author:05}"),
            ));
        }
    }
    // The authors of `pub100` are spread evenly across all authors. Hence, looking them up reads
    // a different page for each author.
    for i in 0..100 {
        let author = i * (NUM_AUTHORS / 100);
        quads.push(quad(
            "http://example.org/pub100",
            "http://example.org/authoredBy",
            &format!("http://example.org/author{author:05}"),
        ));
    }
    quads
}

/// Returns the test data as N-Triples.
pub(super) fn test_ntriples() -> String {
    test_quads()
        .into_iter()
        .map(|quad| format!("{quad} .\n"))
        .collect()
}

/// Creates a quad in the default graph from IRIs.
pub(super) fn quad(subject: &str, predicate: &str, object: &str) -> Quad {
    Quad::new(
        NamedNode::new_unchecked(subject),
        NamedNode::new_unchecked(predicate),
        NamedNode::new_unchecked(object),
        GraphName::DefaultGraph,
    )
}

fn collect_plan_summary(
    plan: &Arc<dyn ExecutionPlan>,
    joins: &mut Vec<String>,
    scans: &mut Vec<String>,
) {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        let keys = join
            .on()
            .iter()
            .map(|(left, _)| {
                left.downcast_ref::<Column>()
                    .map(|c| c.name().to_owned())
                    .unwrap_or_else(|| left.to_string())
            })
            .collect::<Vec<_>>()
            .join(", ");
        joins.push(format!("HashJoinExec ({:?}, on=[{keys}])", join.mode));
    } else if plan.name() == "ParquetQuadScanExec" {
        // The verbose format explains why a scan kept the planned quad table.
        let display = DisplayableExecutionPlan::new(plan.as_ref())
            .indent(true)
            .to_string();
        scans.push(summarize_scan(display.trim()));
    }
    for child in plan.children() {
        collect_plan_summary(child, joins, scans);
    }
}

/// Formats a `ParquetQuadScanExec` line as
/// `[?author ex:name ?name] (filter: subject IN) -> [switched to ...]`.
fn summarize_scan(display: &str) -> String {
    let pattern = between(display, "triple_pattern=[", "]")
        .map(shorten_iris)
        .unwrap_or_else(|| "?".to_owned());
    let filter = summarize_dynamic_filter(display);
    let decision = display
        .split_once("quad_table_switch=")
        .map(|(_, d)| d.trim())
        .unwrap_or("none");
    format!("[{pattern}] ({filter}) -> {decision}")
}

fn between<'a>(text: &'a str, start: &str, end: &str) -> Option<&'a str> {
    let (_, after) = text.split_once(start)?;
    let (middle, _) = after.split_once(end)?;
    Some(middle)
}

fn shorten_iris(pattern: &str) -> String {
    pattern
        .split_whitespace()
        .map(|tok| {
            tok.strip_prefix("<http://example.org/")
                .and_then(|s| s.strip_suffix('>'))
                .map(|local| format!("ex:{local}"))
                .unwrap_or_else(|| tok.to_owned())
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn summarize_dynamic_filter(display: &str) -> String {
    let Some(df) = between(display, "DynamicFilter [ ", " ], ") else {
        return "no dynamic filter".to_owned();
    };
    let prefix = if df.contains("CASE ") {
        "partitioned "
    } else {
        ""
    };
    if let Some(args) = between(df, "struct(", ") IN (SET)") {
        let cols = args
            .split(", ")
            .map(|arg| arg.split('@').next().unwrap_or(arg))
            .collect::<Vec<_>>()
            .join(", ");
        return format!("filter: {prefix}struct({cols}) IN");
    }
    if let Some((before_in, _)) = df.split_once(" IN (SET)") {
        let col = before_in
            .rsplit(' ')
            .next()
            .and_then(|c| c.split('@').next())
            .unwrap_or("?");
        return format!("filter: {prefix}{col} IN");
    }
    format!("filter: {prefix}no IN list")
}

/// Sums the metric with the given name over all nodes of the plan.
fn sum_metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    let own = plan
        .metrics()
        .and_then(|metrics| metrics.sum_by_name(name))
        .map(|value| value.as_usize())
        .unwrap_or(0);
    own + plan
        .children()
        .into_iter()
        .map(|child| sum_metric(child, name))
        .sum::<usize>()
}
