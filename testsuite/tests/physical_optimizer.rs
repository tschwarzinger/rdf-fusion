#![cfg(test)]

use anyhow::{Context, Result};
use datafusion::common::config::ConfigOptions;
use datafusion::common::internal_err;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_optimizer::aggregate_statistics::AggregateStatistics;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_optimizer::join_selection::JoinSelection;
use datafusion::physical_optimizer::limit_pushdown::LimitPushdown;
use datafusion::physical_optimizer::limited_distinct_aggregation::LimitedDistinctAggregation;
use datafusion::physical_optimizer::optimizer::ConfigOnlyContext;
use datafusion::physical_optimizer::output_requirements::OutputRequirements;
use datafusion::physical_optimizer::projection_pushdown::ProjectionPushdown;
use datafusion::physical_optimizer::pushdown_sort::PushdownSort;
use datafusion::physical_optimizer::update_aggr_exprs::OptimizeAggregateOrder;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, displayable};
use rdf_fusion::common::DFResult;
use rdf_fusion::common::config::OptimizationLevel;
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion::execution::sparql::optimizer::{
    FastJoinSelection, RemoveOutputRequirements,
};
use rdf_fusion::execution::sparql::{
    QueryOptions, create_optimizer_rules, create_pyhsical_optimizer_rules,
};
use rdf_fusion::options::query_options_to_parser;
use rdf_fusion_sparql_parser::parse_query;
use rdf_fusion_testsuite::store_factories::{
    delta_quads_store_factory, memory_store_factory, parquet_store_factory,
};
use rdf_fusion_testsuite::test::{Test, TestOutcome};
use rdf_fusion_testsuite::w3c::evaluation::store_config_for_test;
use rdf_fusion_testsuite::w3c::files::{TEST_RUNTIME_ENV, W3CTestRuntime};
use rdf_fusion_testsuite::w3c::{StoreFactory, W3CSparqlTestSuiteBuilder, manifest};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const MANIFESTS: &[&str] = &[
    "https://w3c.github.io/rdf-tests/sparql/sparql10/manifest-evaluation.ttl",
    "https://w3c.github.io/rdf-tests/sparql/sparql11/manifest-sparql11-query.ttl",
    "https://codeberg.org/rdf-fusion/rdf-fusion/raw/branch/main/testsuite/rdf-fusion-tests/sparql/manifest.ttl",
];

/// The rules intentionally differ from DataFusion's rules for these tests, which cover bugs of
/// DataFusion's rules.
const TESTS_WITH_DIFFERENT_PLANS: &[&str] = &[
    "#count_distinct_constant_without_solutions",
    "#order_by_equal_variables_in_union",
];

const CONFIGS: &[(OptimizationLevel, usize)] = &[
    (OptimizationLevel::Default, 1),
    (OptimizationLevel::None, 1),
    (OptimizationLevel::Default, 4),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn physical_optimizer_fast_paths_agree_with_inner_rules_memory() -> Result<()> {
    verify_fast_paths_on_w3c_suites(memory_store_factory()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn physical_optimizer_fast_paths_agree_with_inner_rules_parquet() -> Result<()> {
    verify_fast_paths_on_w3c_suites(parquet_store_factory(
        QuadStorageEncodingName::String,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn physical_optimizer_fast_paths_agree_with_inner_rules_delta_object_id()
-> Result<()> {
    verify_fast_paths_on_w3c_suites(delta_quads_store_factory(
        QuadStorageEncodingName::ObjectId,
    ))
    .await
}

async fn verify_fast_paths_on_w3c_suites(store_factory: StoreFactory) -> Result<()> {
    let stats = Arc::new(SuiteStats::default());

    for manifest_url in MANIFESTS {
        let stats_for_factory = Arc::clone(&stats);
        W3CSparqlTestSuiteBuilder::load_manifest(*manifest_url)
            .await?
            .with_store_factory(Arc::clone(&store_factory))
            .ignore_tests_predicate(|test| {
                test.kind.as_str()
                    != "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#QueryEvaluationTest"
                    || TESTS_WITH_DIFFERENT_PLANS
                        .iter()
                        .any(|id| test.id.as_str().ends_with(id))
            })
            .with_test_factory(Arc::new(move |test, store_factory| {
                let test = test.clone();
                let store_factory = Arc::clone(store_factory);
                let stats = Arc::clone(&stats_for_factory);
                Box::pin(async move {
                    Ok(Box::new(FastPathAgreementTest {
                        test_data: test,
                        store_factory,
                        runtime: W3CTestRuntime::new(TEST_RUNTIME_ENV.clone()),
                        stats,
                    }) as Box<dyn Test>)
                })
            }))
            .build()
            .await?
            .run()
            .await
            .assert_success();
    }

    stats.assert_all_fast_paths_exercised();
    Ok(())
}

#[derive(Debug, Default)]
struct RuleStats {
    invocations: AtomicUsize,
    unchanged: AtomicUsize,
    changed: AtomicUsize,
}

#[derive(Debug, Default)]
struct SuiteStats {
    join_selection: Arc<RuleStats>,
    ensure_requirements: Arc<RuleStats>,
    limit_and_projection: Arc<RuleStats>,
    filter_pushdown_pre: Arc<RuleStats>,
    filter_pushdown_post: Arc<RuleStats>,
    optimize_aggregate_order: Arc<RuleStats>,
    aggregate_statistics: Arc<RuleStats>,
    limited_distinct_agg: Arc<RuleStats>,
    pushdown_sort: Arc<RuleStats>,
}

impl SuiteStats {
    fn assert_all_fast_paths_exercised(&self) {
        for (name, stats) in [
            ("FastJoinSelection", &self.join_selection),
            ("SkippableEnsureRequirements", &self.ensure_requirements),
        ] {
            let invocations = stats.invocations.load(Ordering::Relaxed);
            let unchanged = stats.unchanged.load(Ordering::Relaxed);
            let changed = stats.changed.load(Ordering::Relaxed);
            assert!(
                invocations > 0 && unchanged > 0 && changed > 0,
                "Expected {name} to exercise both unchanged and changed paths, got invocations={invocations}, unchanged={unchanged}, changed={changed}"
            );
        }
        for (name, stats) in [
            (
                "LimitPushdown + SinglePassProjectionPushdown",
                &self.limit_and_projection,
            ),
            ("SkippableFilterPushdown (Pre)", &self.filter_pushdown_pre),
            ("SkippableFilterPushdown (Post)", &self.filter_pushdown_post),
            (
                "SkippableOptimizeAggregateOrder",
                &self.optimize_aggregate_order,
            ),
            ("SkippableAggregateStatistics", &self.aggregate_statistics),
            (
                "SkippableLimitedDistinctAggregation",
                &self.limited_distinct_agg,
            ),
            ("SkippablePushdownSort", &self.pushdown_sort),
        ] {
            let invocations = stats.invocations.load(Ordering::Relaxed);
            assert!(invocations > 0, "Expected {name} to be exercised");
        }
    }
}

struct FastPathAgreementTest {
    test_data: manifest::Test,
    store_factory: StoreFactory,
    runtime: W3CTestRuntime,
    stats: Arc<SuiteStats>,
}

#[async_trait::async_trait]
impl Test for FastPathAgreementTest {
    fn id(&self) -> &str {
        self.test_data.id.as_str()
    }

    fn name(&self) -> Option<&str> {
        self.test_data.name.as_deref()
    }

    async fn run(&self) -> Result<TestOutcome> {
        Ok(match self.execute().await {
            Ok(()) => TestOutcome::Success,
            Err(err) => TestOutcome::Failed(err),
        })
    }
}

impl FastPathAgreementTest {
    async fn execute(&self) -> Result<()> {
        let query_file = self.test_data.query.as_deref().context("No action found")?;
        let options = QueryOptions {
            base_iri: query_file.parse().ok(),
            ..QueryOptions::default()
        };
        let query_str = self.runtime.read_file_to_string(query_file).await?;
        let (_ast_query, store_config) = store_config_for_test(
            &self.test_data,
            &query_str,
            &options,
            self.runtime.fresh_env(),
        )?;

        let store = (self.store_factory)(store_config).await?;

        let context_view = store.context().create_view();
        let parser_config = query_options_to_parser(&options).build();
        let query = parse_query(&context_view, &query_str, &parser_config)
            .context("Failure to parse query")?;

        let base_state = store.context().session_context().state();

        for &(level, target_partitions) in CONFIGS {
            let mut config = base_state.config().clone();
            config.options_mut().execution.target_partitions = target_partitions;
            config.options_mut().optimizer.join_reordering = false;

            let optimizer_rules = create_optimizer_rules(context_view.clone(), level);
            let physical_optimizer_rules = wrap_with_verification(
                level,
                create_pyhsical_optimizer_rules(level),
                &self.stats,
            );

            let session_state = SessionStateBuilder::from(base_state.clone())
                .with_config(config)
                .with_optimizer_rules(optimizer_rules)
                .with_physical_optimizer_rules(physical_optimizer_rules)
                .build();

            let optimized_logical = session_state.optimizer().optimize(
                query.logical_plan().clone(),
                &session_state,
                |_, _| {},
            )?;
            session_state
                .query_planner()
                .create_physical_plan(&optimized_logical, &session_state)
                .await
                .with_context(|| {
                    format!(
                        "Fast-path verification failed for level={level}, target_partitions={target_partitions}, query:\n{query_str}"
                    )
                })?;
        }

        Ok(())
    }
}

type PhysicalRuleRef = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

fn wrap_with_verification(
    level: OptimizationLevel,
    rules: Vec<PhysicalRuleRef>,
    stats: &SuiteStats,
) -> Vec<PhysicalRuleRef> {
    let join_selection = JoinSelection::new();
    let ensure_requirements = EnsureRequirements::new();
    let output_requirements_remove = OutputRequirements::new_remove_mode();
    let limit_pushdown = LimitPushdown::new();
    let projection_pushdown = ProjectionPushdown::new();
    let filter_pushdown_pre = FilterPushdown::new();
    let filter_pushdown_post = FilterPushdown::new_post_optimization();
    let optimize_agg_order = OptimizeAggregateOrder::new();
    let aggregate_statistics = AggregateStatistics::new();
    let limited_distinct = LimitedDistinctAggregation::new();
    let pushdown_sort = PushdownSort::new();

    let join_name = join_selection.name();
    let ensure_name = ensure_requirements.name();
    let output_req_name = output_requirements_remove.name();
    let limit_name = limit_pushdown.name();
    let projection_name = projection_pushdown.name();
    let filter_pre_name = filter_pushdown_pre.name();
    let filter_post_name = filter_pushdown_post.name();
    let opt_agg_name = optimize_agg_order.name();
    let agg_stats_name = aggregate_statistics.name();
    let limited_distinct_name = limited_distinct.name();
    let pushdown_sort_name = pushdown_sort.name();

    let mut wrapped_join = 0usize;
    let mut wrapped_ensure = 0usize;
    let mut wrapped_limit_proj = 0usize;

    let mut wrapped: Vec<PhysicalRuleRef> = Vec::with_capacity(rules.len());
    let mut iter = rules.into_iter().peekable();

    while let Some(rule) = iter.next() {
        let name = rule.name();
        if name == join_name {
            wrapped_join += 1;
            wrapped.push(Arc::new(VerifyingRule {
                label: "FastJoinSelection vs JoinSelection",
                fast: vec![rule],
                reference: vec![
                    Arc::new(SwapNonInnerJoins),
                    Arc::new(JoinSelection::new()),
                ],
                stats: Arc::clone(&stats.join_selection),
            }));
        } else if name == ensure_name {
            wrapped_ensure += 1;
            wrapped.push(Arc::new(VerifyingRule {
                label: "SkippableEnsureRequirements vs EnsureRequirements",
                fast: vec![rule],
                reference: vec![Arc::new(EnsureRequirements::new())],
                stats: Arc::clone(&stats.ensure_requirements),
            }));
        } else if level == OptimizationLevel::Default && name == filter_pre_name {
            wrapped.push(Arc::new(VerifyingRule {
                label: "SkippableFilterPushdown(Pre) vs FilterPushdown(Pre)",
                fast: vec![rule],
                reference: vec![Arc::new(FilterPushdown::new())],
                stats: Arc::clone(&stats.filter_pushdown_pre),
            }));
        } else if level == OptimizationLevel::Default && name == filter_post_name {
            wrapped.push(Arc::new(VerifyingRule {
                label: "SkippableFilterPushdown(Post) vs FilterPushdown(Post)",
                fast: vec![rule],
                reference: vec![Arc::new(FilterPushdown::new_post_optimization())],
                stats: Arc::clone(&stats.filter_pushdown_post),
            }));
        } else if level == OptimizationLevel::Default && name == opt_agg_name {
            wrapped.push(Arc::new(VerifyingRule {
                label: "SkippableOptimizeAggregateOrder vs OptimizeAggregateOrder",
                fast: vec![rule],
                reference: vec![Arc::new(OptimizeAggregateOrder::new())],
                stats: Arc::clone(&stats.optimize_aggregate_order),
            }));
        } else if level == OptimizationLevel::Default && name == agg_stats_name {
            wrapped.push(Arc::new(VerifyingRule {
                label: "SkippableAggregateStatistics vs AggregateStatistics",
                fast: vec![rule],
                reference: vec![Arc::new(AggregateStatistics::new())],
                stats: Arc::clone(&stats.aggregate_statistics),
            }));
        } else if level == OptimizationLevel::Default && name == limited_distinct_name {
            wrapped.push(Arc::new(VerifyingRule {
                label: "SkippableLimitedDistinctAggregation vs LimitedDistinctAggregation",
                fast: vec![rule],
                reference: vec![Arc::new(LimitedDistinctAggregation::new())],
                stats: Arc::clone(&stats.limited_distinct_agg),
            }));
        } else if level == OptimizationLevel::Default && name == pushdown_sort_name {
            wrapped.push(Arc::new(VerifyingRule {
                label: "SkippablePushdownSort vs PushdownSort",
                fast: vec![rule],
                reference: vec![Arc::new(PushdownSort::new())],
                stats: Arc::clone(&stats.pushdown_sort),
            }));
        } else if level == OptimizationLevel::Default
            && name == output_req_name
            && iter.peek().is_some_and(|next| next.name() == limit_name)
        {
            let limit_rule = iter.next().unwrap();
            let proj_rule = iter
                .next()
                .expect("Expected ProjectionPushdown after LimitPushdown");
            assert_eq!(proj_rule.name(), projection_name);
            wrapped_limit_proj += 1;
            wrapped.push(Arc::new(VerifyingRule {
                label: "OutputRequirements(Remove) + SkippableLimitPushdown + SinglePassProjectionPushdown vs ProjectionPushdown + OutputRequirements(Remove) + LimitPushdown + ProjectionPushdown",
                fast: vec![rule, limit_rule, proj_rule],
                reference: vec![
                    Arc::new(ProjectionPushdown::new()),
                    // In contrast to DataFusion's rule, it also keeps the order of the result.
                    Arc::new(RemoveOutputRequirements::new()),
                    Arc::new(LimitPushdown::new()),
                    Arc::new(ProjectionPushdown::new()),
                ],
                stats: Arc::clone(&stats.limit_and_projection),
            }));
        } else {
            wrapped.push(rule);
        }
    }

    assert_eq!(wrapped_join, 1, "Expected 1 FastJoinSelection in {level}");
    assert_eq!(
        wrapped_ensure, 1,
        "Expected 1 SkippableEnsureRequirements in {level}"
    );
    match level {
        OptimizationLevel::Default => {
            assert_eq!(
                wrapped_limit_proj, 1,
                "Expected 1 OutputRequirements(Remove) + LimitPushdown + SinglePassProjectionPushdown sequence in {level}"
            );
        }
        OptimizationLevel::None => {
            assert_eq!(wrapped_limit_proj, 0);
        }
        OptimizationLevel::Full => {}
    }

    wrapped
}

/// Runs [`FastJoinSelection::swap_non_inner_joins`], such that [`JoinSelection`] (with
/// `join_reordering` disabled) can serve as the reference for the rest of [`FastJoinSelection`].
#[derive(Debug)]
struct SwapNonInnerJoins;

impl PhysicalOptimizerRule for SwapNonInnerJoins {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        FastJoinSelection::swap_non_inner_joins(plan, context)
    }

    fn name(&self) -> &str {
        "swap_non_inner_joins"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct VerifyingRule {
    label: &'static str,
    fast: Vec<PhysicalRuleRef>,
    reference: Vec<PhysicalRuleRef>,
    stats: Arc<RuleStats>,
}

impl PhysicalOptimizerRule for VerifyingRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.stats.invocations.fetch_add(1, Ordering::Relaxed);
        let mut fast_plan = Arc::clone(&plan);
        for rule in &self.fast {
            fast_plan = rule.optimize_with_context(fast_plan, context)?;
        }
        if Arc::ptr_eq(&plan, &fast_plan) {
            self.stats.unchanged.fetch_add(1, Ordering::Relaxed);
        } else {
            self.stats.changed.fetch_add(1, Ordering::Relaxed);
        }

        let mut reference_plan = Arc::clone(&plan);
        for rule in &self.reference {
            reference_plan = rule.optimize_with_context(reference_plan, context)?;
        }

        assert_plans_agree(
            self.label,
            &plan,
            &fast_plan,
            &reference_plan,
            context.config_options(),
        )?;
        Ok(fast_plan)
    }

    fn name(&self) -> &str {
        self.fast.last().map_or("VerifyingRule", |rule| rule.name())
    }

    fn schema_check(&self) -> bool {
        self.fast.iter().any(|rule| rule.schema_check())
    }
}

fn assert_plans_agree(
    label: &str,
    input: &Arc<dyn ExecutionPlan>,
    fast: &Arc<dyn ExecutionPlan>,
    reference: &Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> DFResult<()> {
    let fast_str = displayable(fast.as_ref()).indent(true).to_string();
    let reference_str = displayable(reference.as_ref()).indent(true).to_string();

    if fast_str != reference_str {
        let input_str = displayable(input.as_ref()).indent(true).to_string();
        return internal_err!(
            "{label} disagreed (target_partitions={}, join_reordering={}):\n\nInput plan:\n{input_str}\nFast-path plan:\n{fast_str}\nReference plan:\n{reference_str}",
            config.execution.target_partitions,
            config.optimizer.join_reordering
        );
    }

    assert_properties_agree(label, fast, reference, config)
}

fn assert_properties_agree(
    label: &str,
    fast: &Arc<dyn ExecutionPlan>,
    reference: &Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> DFResult<()> {
    // `Partitioning::UnknownPartitioning` compares unequal to itself via `PartialEq`, so compare
    // by variant/fields instead.
    if fast.schema() != reference.schema()
        || format!("{:?}", fast.output_partitioning())
            != format!("{:?}", reference.output_partitioning())
        || fast.output_ordering() != reference.output_ordering()
    {
        return internal_err!(
            "{label} produced different plan properties (target_partitions={}, join_reordering={}) on {}:\n  fast:      schema={:?}, partitioning={:?}, ordering={:?}\n  reference: schema={:?}, partitioning={:?}, ordering={:?}",
            config.execution.target_partitions,
            config.optimizer.join_reordering,
            fast.name(),
            fast.schema(),
            fast.output_partitioning(),
            fast.output_ordering(),
            reference.schema(),
            reference.output_partitioning(),
            reference.output_ordering()
        );
    }

    let fast_children = fast.children();
    let reference_children = reference.children();
    if fast_children.len() != reference_children.len() {
        return internal_err!(
            "{label} produced different child counts on {}: {} vs {}",
            fast.name(),
            fast_children.len(),
            reference_children.len()
        );
    }

    for (fast_child, reference_child) in fast_children.into_iter().zip(reference_children)
    {
        assert_properties_agree(label, fast_child, reference_child, config)?;
    }

    Ok(())
}
