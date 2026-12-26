//! Filters that change while a scan of another library is running.
//!
//! The tests control the dynamic filter, so they do not depend on when a join updates it.

mod common;

use common::{Mode, Setup};
use datafusion::common::ScalarValue;
use datafusion::common::instant::Instant;
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::{
    Column, DynamicFilterPhysicalExpr, in_list, lit,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase,
};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use futures::StreamExt;
use rdf_fusion_ext_host::Engine;
use rdf_fusion_ext_sdk::filter::FilterFormat;
use rdf_fusion_ext_sdk::scan_exec::{ExtensionScanExec, FilterMode, ScanOptions};
use std::sync::Arc;
use std::time::Duration;

const DATA: &str = "<http://example.org/a> <http://example.org/value> 1 , 2 .";
const FORMATS: [FilterFormat; 2] = [FilterFormat::Columns, FilterFormat::Protobuf];

async fn engine(filters: FilterMode) -> Engine {
    let options = ScanOptions {
        filters,
        ..ScanOptions::default()
    };
    Setup::new(Mode::Dynamic, "ext_faulty", |_, _| unreachable!())
        .with(|builder| builder.with_index("faults", "").with_scan_options(options))
        .with_data(DATA)
        .build()
        .await
}

fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.is::<ExtensionScanExec>() {
        return Some(Arc::clone(plan));
    }
    plan.children().into_iter().find_map(find_scan)
}

/// Returns the scan `fault` with a new dynamic filter on its only column.
async fn scan(
    engine: &Engine,
    fault: &str,
) -> (Arc<dyn ExecutionPlan>, Arc<DynamicFilterPhysicalExpr>) {
    let query = format!("SELECT ?x {{ ?x <http://example.org/fault/{fault}> \"\" }}");
    let (_, plan) = engine.explain(&query).await.expect("Valid query");
    let scan = find_scan(&plan).expect("Uses the extension");
    let column = Arc::new(Column::new("x", 0));
    let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![column], lit(true)));
    let result = ChildPushdownResult {
        parent_filters: vec![ChildFilterPushdownResult {
            filter: Arc::clone(&filter) as Arc<dyn PhysicalExpr>,
            child_results: Vec::new(),
        }],
        self_filters: Vec::new(),
    };
    let result = scan
        .handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            result,
            &ConfigOptions::default(),
        )
        .expect("Is supported");
    (result.updated_node.expect("Uses the filter"), filter)
}

fn context(engine: &Engine) -> Arc<datafusion::execution::TaskContext> {
    engine.store().context().session_context().task_ctx()
}

fn snapshots(scan: &Arc<dyn ExecutionPlan>) -> u64 {
    let scan = scan.downcast_ref::<ExtensionScanExec>().expect("Is a scan");
    scan.fetched_snapshots()
}

#[tokio::test(flavor = "multi_thread")]
async fn updates_during_the_scan() {
    for format in FORMATS {
        let engine = engine(FilterMode::Live(format)).await;
        let (scan, filter) = scan(&engine, "live-filter").await;
        let mut stream = scan.execute(0, context(&engine)).expect("Valid plan");
        let mut next =
            async || stream.next().await.expect("Is endless").expect("Is valid");
        let batch = next().await;
        assert_eq!(batch.num_rows(), 100);
        let value = ScalarValue::try_from_array(batch.column(0), 0).expect("Is valid");

        // An unchanged filter is not transferred again.
        let before = snapshots(&scan);
        for _ in 0..10 {
            next().await;
        }
        assert_eq!(snapshots(&scan), before);

        // The value of all rows, no value, and again the first list after the filter is complete.
        let schema = scan.schema();
        let list = |values: Vec<ScalarValue>| {
            let values = values.into_iter().map(lit).collect();
            in_list(Arc::new(Column::new("x", 0)), values, &false, &schema)
        };
        let matching = list(vec![value]).expect("Is valid");
        for (expr, rows) in [
            (Arc::clone(&matching), 100),
            (lit(false), 0),
            (matching, 100),
        ] {
            filter.update(expr).expect("Is valid");
            assert_eq!(next().await.num_rows(), rows, "{format:?}");
            next().await;
        }
        assert_eq!(snapshots(&scan), before + 3);
        filter.mark_complete();
        next().await;
        next().await;
        assert_eq!(snapshots(&scan), before + 4);
    }
}

/// A filter that changes after the first poll is ignored. The host must evaluate it again if the
/// result depends on it, as hash joins do.
#[tokio::test(flavor = "multi_thread")]
async fn late_filters_are_only_transferred_once() {
    for format in FORMATS {
        let engine = engine(FilterMode::Late(format)).await;
        let (scan, filter) = scan(&engine, "live-filter").await;
        let mut stream = scan.execute(0, context(&engine)).expect("Valid plan");
        let mut next =
            async || stream.next().await.expect("Is endless").expect("Is valid");
        assert_eq!(next().await.num_rows(), 100);
        filter.update(lit(false)).expect("Is valid");
        assert_eq!(next().await.num_rows(), 100);
        assert_eq!(snapshots(&scan), 0);
    }
}

/// The filter is completed on the runtime of the host, and the extension waits on its own runtime.
#[tokio::test(flavor = "multi_thread")]
async fn waiting_for_a_complete_filter() {
    for format in FORMATS {
        let engine = engine(FilterMode::Live(format)).await;
        let (scan, filter) = scan(&engine, "wait-for-filter").await;
        let mut stream = scan.execute(0, context(&engine)).expect("Valid plan");
        let complete = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            filter.update(lit(false)).expect("Is valid");
            filter.mark_complete();
        };
        let (batch, ()) = tokio::join!(stream.next(), complete);
        let batch = batch.expect("Has one batch").expect("Is valid");
        assert_eq!(batch.num_rows(), 0, "{format:?}");
    }
}

/// The filter of a TopK is completed after the scan. Without the timeout, this is a deadlock.
#[test]
fn waiting_for_a_filter_that_is_never_complete() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    runtime.expect("Valid runtime").block_on(async {
        let engine = engine(FilterMode::Live(FilterFormat::Columns)).await;
        let (scan, _filter) = scan(&engine, "wait-for-filter").await;
        let mut stream = scan.execute(0, context(&engine)).expect("Valid plan");
        let started = Instant::now();
        let batch = tokio::time::timeout(Duration::from_secs(20), stream.next()).await;
        let batch = batch.expect("Is no deadlock").expect("Has one batch");
        assert_eq!(batch.expect("Is valid").num_rows(), 100);
        assert!(started.elapsed() >= Duration::from_millis(250));
    });
}
