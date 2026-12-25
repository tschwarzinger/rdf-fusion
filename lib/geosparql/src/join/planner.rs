//! Plans spatial joins with SedonaDB's operator and our index rectangles and refiner.

use crate::join::candidate::index_rect;
use crate::join::refiner::SpatialJoinRefinerFactory;
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{JoinType, exec_err};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_plan::ExecutionPlan;
use rdf_fusion_common::DFResult;
use sedona_common::SpatialJoinOptions;
use sedona_expr::statistics::GeoStatistics;
use sedona_query_planner::spatial_join_physical_planner::{
    PlanSpatialJoinArgs, SpatialJoinPhysicalPlanner,
};
use sedona_query_planner::spatial_predicate::SpatialPredicate;
use sedona_schema::datatypes::SedonaType;
use sedona_spatial_join::SpatialJoinExec;
use sedona_spatial_join::index::SpatialIndexBuilder;
use sedona_spatial_join::index::default_spatial_index_builder::DefaultSpatialIndexBuilder;
use sedona_spatial_join::index::spatial_index_builder::SpatialJoinBuildMetrics;
use sedona_spatial_join::join_provider::SpatialJoinProvider;
use sedona_spatial_join::operand_evaluator::{
    EvaluatedGeometryArray, EvaluatedGeometryArrayFactory,
};
use sedona_spatial_join::physical_planner::{
    repartition_probe_side, should_swap_join_order,
};
use sedona_spatial_join::utils::bounds::Bounds2D;
use std::sync::Arc;

/// Plans the spatial joins that are created by
/// [`SpatialJoinExtraction`](crate::join::SpatialJoinExtraction).
///
/// The inputs of other spatial joins do not have the required form (see
/// [`JoinOperand`](crate::join::JoinOperand)).
#[derive(Debug, Default)]
pub struct GeoSparqlJoinPlanner;

impl SpatialJoinPhysicalPlanner for GeoSparqlJoinPlanner {
    fn plan_spatial_join(
        &self,
        args: &PlanSpatialJoinArgs<'_>,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        if !matches!(args.spatial_predicate, SpatialPredicate::Relation(_)) {
            return Ok(None);
        }

        // This corresponds to SedonaDB's `DefaultSpatialJoinPhysicalPlanner`.
        let should_swap = args.join_type.supports_swap()
            && should_swap_join_order(
                args.join_options,
                args.physical_left.as_ref(),
                args.physical_right.as_ref(),
            )?;
        let (left, right) = if args.join_options.repartition_probe_side {
            repartition_probe_side(
                Arc::clone(args.physical_left),
                Arc::clone(args.physical_right),
                args.spatial_predicate,
                should_swap,
            )?
        } else {
            (
                Arc::clone(args.physical_left),
                Arc::clone(args.physical_right),
            )
        };
        let join = SpatialJoinExec::try_new(
            left,
            right,
            args.spatial_predicate.clone(),
            args.remainder.cloned(),
            args.join_type,
            None,
            args.join_options,
        )?
        .with_spatial_join_provider(Arc::new(GeoSparqlJoinProvider));
        if should_swap {
            join.swap_inputs().map(Some)
        } else {
            Ok(Some(Arc::new(join)))
        }
    }
}

#[derive(Debug)]
struct GeoSparqlJoinProvider;

impl SpatialJoinProvider for GeoSparqlJoinProvider {
    fn try_new_spatial_index_builder(
        &self,
        schema: SchemaRef,
        spatial_predicate: SpatialPredicate,
        options: SpatialJoinOptions,
        join_type: JoinType,
        probe_threads_count: usize,
        metrics: SpatialJoinBuildMetrics,
    ) -> DFResult<Box<dyn SpatialIndexBuilder>> {
        let builder = DefaultSpatialIndexBuilder::new(
            schema,
            spatial_predicate,
            options,
            join_type,
            probe_threads_count,
            metrics,
        )?
        .with_refiner_factory(Arc::new(SpatialJoinRefinerFactory));
        Ok(Box::new(builder))
    }

    fn estimate_extra_memory_usage(
        &self,
        geo_stats: &GeoStatistics,
        spatial_predicate: &SpatialPredicate,
        options: &SpatialJoinOptions,
    ) -> usize {
        DefaultSpatialIndexBuilder::estimate_extra_memory_usage(
            geo_stats,
            spatial_predicate,
            options,
            Arc::new(SpatialJoinRefinerFactory),
        )
    }

    fn evaluated_array_factory(&self) -> Arc<dyn EvaluatedGeometryArrayFactory> {
        Arc::new(GeometryArrayFactory)
    }
}

/// Computes the rectangles for the index.
#[derive(Debug)]
struct GeometryArrayFactory;

impl EvaluatedGeometryArrayFactory for GeometryArrayFactory {
    fn try_new_evaluated_array(
        &self,
        geometry_array: ArrayRef,
        sedona_type: &SedonaType,
        distance_columnar_value: Option<&ColumnarValue>,
    ) -> DFResult<EvaluatedGeometryArray> {
        let Some(geometries) = geometry_array.as_binary_opt::<i32>() else {
            return exec_err!("Unexpected type: {}", geometry_array.data_type());
        };
        if distance_columnar_value.is_some() {
            return exec_err!("GeoSPARQL only uses topological relations in joins");
        }
        let rects = geometries
            .iter()
            .map(|wkb| {
                let rect = wkb.map(index_rect).transpose()?.flatten();
                Ok(rect.map_or_else(Bounds2D::empty, |rect| {
                    let (min, max) = (rect.min(), rect.max());
                    Bounds2D::new((min.x, max.x), (min.y, max.y))
                }))
            })
            .collect::<DFResult<Vec<_>>>()?;
        EvaluatedGeometryArray::try_new_with_rects(geometry_array, rects, sedona_type)
    }
}
