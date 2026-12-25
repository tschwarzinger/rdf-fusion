//! Compares spatial joins with nested loop joins for assigning points to polygons.

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use futures::StreamExt;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rdf_fusion::common::{GraphName, Literal, NamedNode, Quad};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::store::Store;
use rdf_fusion_geosparql::GeoSparqlExt;
use rdf_fusion_geosparql::vocab::WKT_LITERAL;
use sedona_common::SedonaOptions;
use sedona_common::option::SpatialLibrary;
use std::f64::consts::TAU;
use tokio::runtime::{Builder, Runtime};

const WITHIN: &str = "geof:sfWithin(?a, ?b)";
/// Requires an exact check of each candidate after the spatial join.
const INSIDE: &str = "geof:ehInside(?a, ?b)";
const DISTANCE: &str = "geof:distance(?a, ?b, uom:metre) < 1000";

fn points_in_polygons(c: &mut Criterion) {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    for (name, filter, is_projected) in [
        ("within", WITHIN, false),
        ("within_projected", WITHIN, true),
        ("inside", INSIDE, false),
        ("distance", DISTANCE, false),
    ] {
        let mut group = c.benchmark_group(format!("points_in_polygons/{name}"));
        group.sample_size(10);
        for (num_points, num_polygons) in [(1_000, 100), (10_000, 100), (50_000, 1_000)] {
            for with_spatial_join in [true, false] {
                let num_pairs = num_points * num_polygons;
                let max_pairs = if filter == WITHIN && !is_projected {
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
                    b.to_async(&runtime).iter(|| count(&store, filter))
                });
            }
        }
    }
}

async fn count(store: &Store, filter: &str) -> usize {
    let query = format!(
        "PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
         PREFIX uom: <http://www.opengis.net/def/uom/OGC/1.0/>
         SELECT ?point ?polygon {{
             ?point <http://example.com/point> ?a .
             ?polygon <http://example.com/polygon> ?b .
             FILTER({filter})
         }}"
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
/// can be in another CRS than the polygons.
fn create_store(
    runtime: &Runtime,
    num_points: usize,
    num_polygons: usize,
    with_spatial_join: bool,
    is_projected: bool,
) -> Store {
    let mut rng = StdRng::seed_from_u64(0);
    let quad = |name: &str, i: usize, wkt: String| {
        let node =
            |name: String| NamedNode::new_unchecked(format!("http://example.com/{name}"));
        let literal =
            Literal::new_typed_literal(wkt, NamedNode::new_unchecked(WKT_LITERAL));
        Quad::new(
            node(format!("{name}{i}")),
            node(name.to_owned()),
            literal,
            GraphName::DefaultGraph,
        )
    };

    let mut quads = Vec::with_capacity(num_points + num_polygons);
    for i in 0..num_points {
        let (x, y) = (rng.random_range(5.0..15.0), rng.random_range(45.0..55.0));
        let point = if is_projected {
            let (x, y) = web_mercator(x, y);
            format!("<http://www.opengis.net/def/crs/EPSG/0/3857> POINT({x} {y})")
        } else {
            format!("POINT({x} {y})")
        };
        quads.push(quad("point", i, point));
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
        quads.push(quad(
            "polygon",
            i,
            format!("POLYGON(({}))", ring.join(", ")),
        ));
    }

    let mut options = SedonaOptions::default();
    options.spatial_join.enable = with_spatial_join;
    options.spatial_join.spatial_library = SpatialLibrary::Geos;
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
