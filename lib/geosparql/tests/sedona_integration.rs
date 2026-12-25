//! Tests that SedonaDB works in the session of RDF Fusion, independent of the GeoSPARQL functions.
//!
//! These tests detect incompatible versions of SedonaDB, DataFusion, and GEOS.

use datafusion::arrow::array::{ArrayRef, BinaryArray, Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::JoinType;
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, ScalarUDF, col};
use datafusion::optimizer::Optimizer;
use datafusion::optimizer::push_down_filter::PushDownFilter;
use datafusion::physical_plan::{collect, displayable};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use datafusion::prelude::{SessionConfig, SessionContext};
use rdf_fusion_execution::RdfFusionContextBuilder;
use sedona_common::SedonaOptions;
use sedona_expr::scalar_udf::SedonaScalarUDF;
use sedona_query_planner::optimizer::register_spatial_join_logical_optimizer;
use sedona_query_planner::spatial_join_physical_planner::SpatialJoinExtensionPlanner;
use sedona_schema::datatypes::WKB_GEOMETRY;
use sedona_spatial_join::physical_planner::DefaultSpatialJoinPhysicalPlanner;
use std::sync::Arc;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[tokio::test]
async fn st_intersects() -> TestResult {
    let ctx = session()?;
    let batches = ctx
        .read_batch(geometries("a", &["POINT (1 1)", "POINT (5 5)"]))?
        .select(vec![
            st_intersects_udf()
                .call(vec![col("a_geom"), col("a_geom")])
                .alias("intersects"),
        ])?
        .collect()
        .await?;
    insta::assert_snapshot!(pretty_format_batches(&batches)?, @"
    +------------+
    | intersects |
    +------------+
    | true       |
    | true       |
    +------------+
    ");
    Ok(())
}

#[tokio::test]
async fn spatial_join() -> TestResult {
    let ctx = session()?;
    let left = ctx
        .read_batch(geometries("a", &["POINT (1 1)", "POINT (5 5)"]))?
        .into_unoptimized_plan();
    let right = ctx
        .read_batch(geometries("b", &["POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))"]))?
        .into_unoptimized_plan();
    let left = LogicalPlanBuilder::from(left).alias("l")?.build()?;
    let right = LogicalPlanBuilder::from(right).alias("r")?.build()?;
    let filter: Expr = st_intersects_udf().call(vec![col("l.a_geom"), col("r.b_geom")]);
    let join = LogicalPlanBuilder::from(left)
        .join_on(right, JoinType::Inner, [filter])?
        .build()?;
    // The rule creates SedonaDB's (private) logical node for spatial joins.
    let rule = register_spatial_join_logical_optimizer(
        SessionStateBuilder::new()
            .with_optimizer_rules(vec![Arc::new(PushDownFilter::new())]),
    )?
    .optimizer()
    .take()
    .and_then(|optimizer: Optimizer| optimizer.rules.last().cloned())
    .unwrap();
    assert_eq!(rule.name(), "spatial_join_logical_rewrite");
    let join = rule.rewrite(join, &ctx.state())?.data;
    let plan = LogicalPlanBuilder::from(join)
        .project(vec![col("a_id"), col("b_id")])?
        .build()?;

    let planner = DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(
        SpatialJoinExtensionPlanner::new(vec![Arc::new(
            DefaultSpatialJoinPhysicalPlanner::new(),
        )]),
    )]);
    let plan = planner.create_physical_plan(&plan, &ctx.state()).await?;
    let explain = displayable(plan.as_ref()).indent(false).to_string();
    assert!(explain.contains("SpatialJoinExec"), "{explain}");

    let batches = collect(plan, ctx.task_ctx()).await?;
    insta::assert_snapshot!(pretty_format_batches(&batches)?, @"
    +------+------+
    | a_id | b_id |
    +------+------+
    | 0    | 0    |
    +------+------+
    ");
    Ok(())
}

/// The session of an RDF Fusion context with SedonaDB's options.
fn session() -> datafusion::common::Result<SessionContext> {
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_option_extension(SedonaOptions::default());
    let ctx = RdfFusionContextBuilder::new()
        .with_session_config(Some(config))
        .build()?;
    Ok(ctx.session_context().clone())
}

fn st_intersects_udf() -> ScalarUDF {
    SedonaScalarUDF::from_impl(
        "st_intersects",
        sedona_geos::register::scalar_kernels()
            .into_iter()
            .find(|(name, _)| *name == "st_intersects")
            .unwrap()
            .1,
    )
    .into()
}

/// A batch with the columns `{prefix}_id` and `{prefix}_geom`.
fn geometries(prefix: &str, wkts: &[&str]) -> RecordBatch {
    let ids = Int32Array::from_iter_values(0..i32::try_from(wkts.len()).unwrap());
    let wkbs = wkts.iter().map(|wkt| {
        let geometry: wkt::Wkt<f64> = wkt.parse().unwrap();
        let mut wkb = Vec::new();
        wkb::writer::write_geometry(&mut wkb, &geometry, &Default::default()).unwrap();
        wkb
    });
    let geometry_field = WKB_GEOMETRY
        .to_storage_field(&format!("{prefix}_geom"), true)
        .unwrap();
    let schema = Schema::new(vec![
        Field::new(format!("{prefix}_id"), DataType::Int32, false),
        geometry_field,
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(ids) as ArrayRef,
            Arc::new(BinaryArray::from_iter_values(wkbs)),
        ],
    )
    .unwrap()
}
