//! Compares spatial joins with nested loop joins for assigning points to polygons.

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use futures::StreamExt;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rdf_fusion::common::vocab::rdf;
use rdf_fusion::common::{GraphName, Literal, NamedNode, Quad};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::store::Store;
use rdf_fusion_geosparql::GeoSparqlExt;
use rdf_fusion_geosparql::vocab::{AS_WKT, HAS_DEFAULT_GEOMETRY, WKT_LITERAL};
use sedona_common::SedonaOptions;
use std::f64::consts::TAU;
use tokio::runtime::{Builder, Runtime};

/// The patterns for the geometries that are used in the filters.
macro_rules! filter {
    ($filter:literal) => {
        concat!(
            "?point <http://example.com/point> ?a .
             ?polygon <http://example.com/polygon> ?b .
             FILTER(",
            $filter,
            ")"
        )
    };
}

const WITHIN: &str = filter!("geof:sfWithin(?a, ?b)");
/// Requires an exact check of each candidate after the spatial join.
const INSIDE: &str = filter!("geof:ehInside(?a, ?b)");
const DISTANCE: &str = filter!("geof:distance(?a, ?b, uom:metre) < 1000");
/// The features have default geometries, for which the relation is derived.
const PROPERTY: &str = "
    ?point a <http://example.com/Point> ; geo:sfWithin ?polygon .
    ?polygon a <http://example.com/Polygon> .";
/// The same query as [`PROPERTY`] without a topological property.
const FEATURES: &str = "
    ?point a <http://example.com/Point> ; geo:hasDefaultGeometry/geo:asWKT ?a .
    ?polygon a <http://example.com/Polygon> ; geo:hasDefaultGeometry/geo:asWKT ?b .
    FILTER(geof:sfWithin(?a, ?b))";

fn points_in_polygons(c: &mut Criterion) {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    for (name, pattern, is_projected) in [
        ("within", WITHIN, false),
        ("within_projected", WITHIN, true),
        ("inside", INSIDE, false),
        ("distance", DISTANCE, false),
        ("features", FEATURES, false),
        ("features_with_property", PROPERTY, false),
    ] {
        let mut group = c.benchmark_group(format!("points_in_polygons/{name}"));
        group.sample_size(10);
        for (num_points, num_polygons) in [(1_000, 100), (10_000, 100), (50_000, 1_000)] {
            for with_spatial_join in [true, false] {
                let num_pairs = num_points * num_polygons;
                let max_pairs = if pattern == WITHIN && !is_projected {
                    1_000_000
                } else {
                    100_000
                };
                if !with_spatial_join && num_pairs > max_pairs {
                    continue; // This would take too long.
                }
                let store = create_store(
                    &runtime,
                    num_points,
                    num_polygons,
                    with_spatial_join,
                    is_projected,
                    [FEATURES, PROPERTY].contains(&pattern),
                );
                let id = BenchmarkId::new(
                    if with_spatial_join {
                        "spatial_join"
                    } else {
                        "nested_loop"
                    },
                    format!("{num_points}x{num_polygons}"),
                );
                group.bench_function(id, |b| {
                    b.to_async(&runtime).iter(|| count(&store, pattern))
                });
            }
        }
    }
}

async fn count(store: &Store, pattern: &str) -> usize {
    let query = format!(
        "PREFIX geo: <http://www.opengis.net/ont/geosparql#>
         PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
         PREFIX uom: <http://www.opengis.net/def/uom/OGC/1.0/>
         SELECT ?point ?polygon {{ {pattern} }}"
    );
    let QueryResults::Solutions(mut solutions) = store.query(&query).await.unwrap()
    else {
        panic!("Expected solutions");
    };
    let mut count = 0;
    while let Some(solution) = solutions.next().await {
        solution.unwrap();
        count += 1;
    }
    assert!(count > 0);
    count
}

/// Projects longitude and latitude to EPSG:3857.
fn web_mercator(lon: f64, lat: f64) -> (f64, f64) {
    const RADIUS: f64 = 6_378_137.0;
    let y = (std::f64::consts::FRAC_PI_4 + lat.to_radians() / 2.0)
        .tan()
        .ln();
    (RADIUS * lon.to_radians(), RADIUS * y)
}

/// Creates random points and polygons with 32 vertices, which cover about half of the area. The points
/// can be in another CRS than the polygons. Either the literals are directly linked to the points and
/// polygons, or these are features with a class and a default geometry.
fn create_store(
    runtime: &Runtime,
    num_points: usize,
    num_polygons: usize,
    with_spatial_join: bool,
    is_projected: bool,
    with_features: bool,
) -> Store {
    let mut rng = StdRng::seed_from_u64(0);
    let mut quads = Vec::with_capacity(num_points + num_polygons);
    let mut add = |name: &str, class: &str, i: usize, wkt: String| {
        let node =
            |name: &str| NamedNode::new_unchecked(format!("http://example.com/{name}"));
        let subject = node(&format!("{name}{i}"));
        let literal =
            Literal::new_typed_literal(wkt, NamedNode::new_unchecked(WKT_LITERAL));
        let graph = GraphName::DefaultGraph;
        if with_features {
            let geometry = node(&format!("{name}{i}/geometry"));
            let default_geometry = NamedNode::new_unchecked(HAS_DEFAULT_GEOMETRY);
            let as_wkt = NamedNode::new_unchecked(AS_WKT);
            quads.extend([
                Quad::new(subject.clone(), rdf::TYPE, node(class), graph.clone()),
                Quad::new(subject, default_geometry, geometry.clone(), graph.clone()),
                Quad::new(geometry, as_wkt, literal, graph),
            ]);
        } else {
            quads.push(Quad::new(subject, node(name), literal, graph));
        }
    };

    for i in 0..num_points {
        let (x, y) = (rng.random_range(5.0..15.0), rng.random_range(45.0..55.0));
        let point = if is_projected {
            let (x, y) = web_mercator(x, y);
            format!("<http://www.opengis.net/def/crs/EPSG/0/3857> POINT({x} {y})")
        } else {
            format!("POINT({x} {y})")
        };
        add("point", "Point", i, point);
    }
    let radius = (50.0 / num_polygons as f64 / std::f64::consts::PI).sqrt();
    for i in 0..num_polygons {
        let (x, y) = (rng.random_range(5.0..15.0), rng.random_range(45.0..55.0));
        let ring = (0..=32)
            .map(|v| {
                let angle = f64::from(v % 32) / 32.0 * TAU;
                format!("{} {}", x + radius * angle.cos(), y + radius * angle.sin())
            })
            .collect::<Vec<_>>();
        let polygon = format!("POLYGON(({}))", ring.join(", "));
        add("polygon", "Polygon", i, polygon);
    }

    let mut options = SedonaOptions::default();
    options.spatial_join.enable = with_spatial_join;
    runtime.block_on(async {
        let store: Store = RdfFusionContextBuilder::default()
            .in_memory()
            .with_config_extension(options)
            .with_geosparql()
            .try_into()
            .unwrap();
        store.extend(quads).await.unwrap();
        store
    })
}

criterion_group!(benches, points_in_polygons);
criterion_main!(benches);
