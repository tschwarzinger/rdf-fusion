//! End-to-end tests for spatial joins with all storages and encodings.

use anyhow::{Context, Result, bail};
use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionConfig;
use futures::TryStreamExt;
use insta::assert_snapshot;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion::store::Store;
use rdf_fusion_geosparql::GeoSparqlExt;
use rdf_fusion_geosparql::geometry::parse_wkt_literal;
use rdf_fusion_geosparql::gml::format_gml_literal;
use rdf_fusion_geosparql::relation::Relation;
use rdf_fusion_testsuite::store_factories::create_all_stores;
use sedona_common::SedonaOptions;
use std::fmt::Write;

const PREFIXES: &str = "
PREFIX : <http://example.com/>
PREFIX geo: <http://www.opengis.net/ont/geosparql#>
PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
PREFIX uom: <http://www.opengis.net/def/uom/OGC/1.0/>
";

/// Cities and regions, some of them with unusual literals.
const DATA: &str = r#"
@prefix : <http://example.com/> .
@prefix geo: <http://www.opengis.net/ont/geosparql#> .
:vienna a :City ; geo:hasGeometry [ geo:asWKT "POINT(16.37 48.21)"^^geo:wktLiteral ] ; :population 2000000 .
:graz a :City ; geo:hasGeometry [ geo:asWKT "POINT(15.44 47.07)"^^geo:wktLiteral ] ; :population 300000 .
:bratislava a :City ; geo:hasGeometry [ geo:asWKT "POINT(17.11 48.14)"^^geo:wktLiteral ] ; :population 480000 .
:latlon a :City ; geo:hasGeometry [ geo:asWKT "<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(48.21 16.37)"^^geo:wktLiteral ] .
:gml a :City ; geo:hasGeometry [ geo:asGML "<gml:Point xmlns:gml='http://www.opengis.net/gml/3.2' srsName='http://www.opengis.net/def/crs/EPSG/0/4326'><gml:pos>48.21 16.37</gml:pos></gml:Point>"^^geo:gmlLiteral ] .
:invalid a :City ; geo:hasGeometry [ geo:asWKT "POINT(16.37"^^geo:wktLiteral ] .
:text a :City ; geo:hasGeometry [ geo:asWKT "POINT(16.37 48.21)" ] .
:empty a :City ; geo:hasGeometry [ geo:asWKT "POINT EMPTY"^^geo:wktLiteral ] .
:austria a :Region ; :radius 20000 ; geo:hasGeometry [ geo:asWKT "POLYGON((9 46, 17 46, 17 49, 9 49, 9 46))"^^geo:wktLiteral ] .
:east a :Region ; :radius 60000 ; geo:hasGeometry [ geo:asWKT "POLYGON((16 47.5, 17 47.5, 17 49, 16 49, 16 47.5))"^^geo:wktLiteral ] .
:bowtie a :Region ; geo:hasGeometry [ geo:asWKT "POLYGON((9 46, 17 49, 17 46, 9 49, 9 46))"^^geo:wktLiteral ] .
:nowhere a :Region ; geo:hasGeometry [ geo:asWKT "POLYGON EMPTY"^^geo:wktLiteral ] .
:g { :vienna :label "graph" . :austria :label "graph" . }
"#;

const CITY: &str = "?c a :City ; geo:hasGeometry/geo:asWKT ?wc .";
const REGION: &str = "?r a :Region ; geo:hasGeometry/geo:asWKT ?wr .";

/// Whether a query is expected to use a spatial join.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Plan {
    SpatialJoin,
    Regular,
}

fn queries() -> Vec<(String, Plan)> {
    use Plan::{Regular, SpatialJoin};
    let both = |rest: &str| format!("{CITY} {REGION} {rest}");
    vec![
        (both("FILTER(geof:sfWithin(?wc, ?wr))"), SpatialJoin),
        (both("FILTER(geof:sfContains(?wr, ?wc))"), SpatialJoin),
        // Different serializations
        (
            format!(
                "?c a :City ; geo:hasGeometry/geo:asGML ?wc . {REGION} FILTER(geof:sfWithin(?wc, ?wr))"
            ),
            SpatialJoin,
        ),
        (
            format!(
                "?c a :City ; geo:hasGeometry/(geo:asWKT|geo:asGML) ?wc . {REGION} FILTER(geof:sfWithin(?wc, ?wr))"
            ),
            Regular,
        ),
        // Remaining patterns and filters
        (
            both(
                "?c :population ?p FILTER(geof:sfWithin(?wc, ?wr) && ?p > 400000 && ?c != :graz)",
            ),
            SpatialJoin,
        ),
        (
            both("FILTER(geof:sfWithin(?wc, ?wr) && STRLEN(STR(?c)) < STRLEN(STR(?r)))"),
            SpatialJoin,
        ),
        (
            both(
                "FILTER(geof:sfWithin(?wc, ?wr)) FILTER(geof:distance(?wc, ?wr, uom:metre) < 1)",
            ),
            SpatialJoin,
        ),
        (
            both(
                "FILTER(geof:sfWithin(?wc, ?wr)) FILTER(STRSTARTS(STR(?wc), \"POINT\"))",
            ),
            SpatialJoin,
        ),
        // Distances
        (
            both("FILTER(geof:distance(?wc, ?wr, uom:metre) <= 20000)"),
            SpatialJoin,
        ),
        (
            both("FILTER(0.2 > geof:distance(?wr, ?wc, uom:degree))"),
            SpatialJoin,
        ),
        (
            both(
                "?r :radius ?radius FILTER(geof:distance(?wc, ?wr, uom:metre) < ?radius)",
            ),
            SpatialJoin,
        ),
        (
            both("FILTER(geof:distance(?wc, ?wr, uom:metre) < 1000 * STRLEN(STR(?c)))"),
            SpatialJoin,
        ),
        // The arguments are expressions.
        (
            both("FILTER(geof:sfIntersects(geof:buffer(?wc, 0.2, uom:degree), ?wr))"),
            SpatialJoin,
        ),
        // Multiple spatial joins
        (
            format!(
                "{CITY} {REGION} ?d a :City ; geo:hasGeometry/geo:asWKT ?wd . FILTER(geof:sfWithin(?wc, ?wr) && geof:distance(?wd, ?wc, uom:metre) < 60000)"
            ),
            SpatialJoin,
        ),
        // The components consist of a single pattern.
        (
            "?c geo:asWKT ?wc . ?r geo:asWKT ?wr FILTER(geof:sfOverlaps(?wc, ?wr))"
                .to_owned(),
            SpatialJoin,
        ),
        // Within other operators
        (
            format!(
                "{{ {CITY} {REGION} FILTER(geof:sfWithin(?wc, ?wr)) }} UNION {{ {CITY} }}"
            ),
            SpatialJoin,
        ),
        (
            format!(
                "?r :radius ?radius FILTER EXISTS {{ {CITY} {REGION} FILTER(geof:sfWithin(?wc, ?wr)) }}"
            ),
            SpatialJoin,
        ),
        // Not supported
        (both("FILTER(geof:sfDisjoint(?wc, ?wr))"), Regular),
        (both("FILTER(!geof:sfWithin(?wc, ?wr))"), Regular),
        (
            both("FILTER(geof:distance(?wc, ?wr, uom:metre) > 20000)"),
            Regular,
        ),
        (
            both("FILTER(geof:relate(?wc, ?wr, \"T********\"))"),
            Regular,
        ),
        // Both sides share a variable.
        (
            format!("{CITY} ?c :population ?wr FILTER(geof:sfWithin(?wc, ?wr))"),
            Regular,
        ),
        (
            "GRAPH ?g { ?c :label ?wc . ?r :label ?wr } FILTER(geof:sfWithin(?wc, ?wr))"
                .to_owned(),
            Regular,
        ),
        // The filter does not belong to a single BGP.
        (
            format!("{CITY} OPTIONAL {{ {REGION} FILTER(geof:sfWithin(?wc, ?wr)) }}"),
            Regular,
        ),
        (
            format!(
                "{CITY} {{ {REGION} }} UNION {{ ?r :radius ?wr }} FILTER(geof:sfWithin(?wc, ?wr))"
            ),
            Regular,
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn same_results_as_nested_loops_on_all_storages() -> Result<()> {
    let expected_store = &create_all_stores(DATA, &without_spatial_joins).await?[0].1;
    let mut expected = Vec::new();
    for (query, _) in queries() {
        let (solutions, plan) = execute(expected_store, &query).await?;
        assert!(!plan.contains("SpatialJoinExec"), "{plan}");
        expected.push(solutions);
    }
    // Ensure that the queries have results.
    assert_eq!(expected.iter().filter(|r| r.is_empty()).count(), 3);
    assert_snapshot!(expected[0].join("\n"), @r#"
    ?c=<http://example.com/graz> ?r=<http://example.com/austria> ?wc="POINT(15.44 47.07)"^^<http://www.opengis.net/ont/geosparql#wktLiteral> ?wr="POLYGON((9 46, 17 46, 17 49, 9 49, 9 46))"^^<http://www.opengis.net/ont/geosparql#wktLiteral>
    ?c=<http://example.com/latlon> ?r=<http://example.com/austria> ?wc="<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(48.21 16.37)"^^<http://www.opengis.net/ont/geosparql#wktLiteral> ?wr="POLYGON((9 46, 17 46, 17 49, 9 49, 9 46))"^^<http://www.opengis.net/ont/geosparql#wktLiteral>
    ?c=<http://example.com/latlon> ?r=<http://example.com/east> ?wc="<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(48.21 16.37)"^^<http://www.opengis.net/ont/geosparql#wktLiteral> ?wr="POLYGON((16 47.5, 17 47.5, 17 49, 16 49, 16 47.5))"^^<http://www.opengis.net/ont/geosparql#wktLiteral>
    ?c=<http://example.com/vienna> ?r=<http://example.com/austria> ?wc="POINT(16.37 48.21)"^^<http://www.opengis.net/ont/geosparql#wktLiteral> ?wr="POLYGON((9 46, 17 46, 17 49, 9 49, 9 46))"^^<http://www.opengis.net/ont/geosparql#wktLiteral>
    ?c=<http://example.com/vienna> ?r=<http://example.com/east> ?wc="POINT(16.37 48.21)"^^<http://www.opengis.net/ont/geosparql#wktLiteral> ?wr="POLYGON((16 47.5, 17 47.5, 17 49, 16 49, 16 47.5))"^^<http://www.opengis.net/ont/geosparql#wktLiteral>
    "#);

    for (name, store) in create_all_stores(DATA, &|b| b.with_geosparql()).await? {
        for ((query, expected_plan), expected) in queries().iter().zip(&expected) {
            let (solutions, plan) = execute(&store, query)
                .await
                .with_context(|| format!("{name}: {query}"))?;
            assert_eq!(&solutions, expected, "{name}: {query}");
            assert_eq!(
                plan.contains("SpatialJoinExec"),
                *expected_plan == Plan::SpatialJoin,
                "{name}: {query}\n{plan}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn plans() -> Result<()> {
    let stores = create_all_stores(DATA, &|b| b.with_geosparql()).await?;
    let store = |name: &str| &stores.iter().find(|(n, _)| n == name).unwrap().1;

    let (_, plan) = execute(
        store("memory"),
        "SELECT ?c ?r { ?c :population ?p ; geo:hasGeometry/geo:asWKT ?wc . ?r geo:hasGeometry/geo:asWKT ?wr FILTER(geof:sfWithin(?wc, ?wr) && ?p > 400000) }",
    )
    .await?;
    assert_snapshot!(normalize_plan(&plan), @"
    SpatialJoinExec: join_type=Inner, on=ST_within(lhs:geometry@1, rhs:geometry@1), projection=[c@0, r@2]
      ProjectionExec: expr=[c@0 as c, geosparql_geometry(ENC_TF(wc@1)) as lhs:geometry]
        HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(_:-b0@2, _:-b0@0)], projection=[c@0, wc@4]
          HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(c@0, c@0)], projection=[c@0, p@1, _:-b0@3]
            FilterExec: EBV(GT(ENC_TF(p@1), 5:4:400000))
              MemoryQuadScanExec: constants=[graph=DEFAULT, predicate=<http://example.com/population>], columns=[subject as c, object as p]
            MemoryQuadScanExec: constants=[graph=DEFAULT, predicate=<http://www.opengis.net/ont/geosparql#hasGeometry>], columns=[subject as c, object as _:-b0]
          MemoryQuadScanExec: constants=[graph=DEFAULT, predicate=<http://www.opengis.net/ont/geosparql#asWKT>], columns=[subject as _:-b0, object as wc]
      ProbeShuffleExec: partitioning=RoundRobinBatch(1)
        ProjectionExec: expr=[r@0 as r, geosparql_geometry(ENC_TF(wr@1)) as rhs:geometry]
          HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(_:-b1@1, _:-b1@0)], projection=[r@0, wr@3]
            MemoryQuadScanExec: constants=[graph=DEFAULT, predicate=<http://www.opengis.net/ont/geosparql#hasGeometry>], columns=[subject as r, object as _:-b1]
            MemoryQuadScanExec: constants=[graph=DEFAULT, predicate=<http://www.opengis.net/ont/geosparql#asWKT>], columns=[subject as _:-b1, object as wr]
    ");

    // The WKT literal in the result remains an object id until the end.
    let (_, plan) = execute(
        store("delta-ObjectId"),
        "SELECT ?c ?r ?wc { ?c geo:asWKT ?wc . ?r geo:asWKT ?wr FILTER(geof:distance(?wc, ?wr, uom:metre) < 1000) }",
    )
    .await?;
    assert_snapshot!(normalize_plan(&plan), @"
    ProjectionExec: expr=[c@0 as c, r@2 as r, wc@1 as wc]
      DecodeObjectIdsExec: projections=[decode(c) as c, decode(wc) as wc, decode(r) as r]
        SpatialJoinExec: join_type=Inner, on=ST_intersects(lhs:bounds@3, rhs:geometry@2), filter=EBV(LT(http://www.opengis.net/def/function/geosparql/distance(lhs:value0@0, rhs:value0@1, 2:http://www.opengis.net/def/uom/OGC/1.0/metre), 5:4:1000)), projection=[c@0, wc@1, r@4]
          ProjectionExec: expr=[c@0 as c, wc@1 as wc, lhs:value0@2 as lhs:value0, geosparql_distance_bounds(lhs:value0@2, 5:4:1000, 2:http://www.opengis.net/def/uom/OGC/1.0/metre) as lhs:bounds]
            ProjectionExec: expr=[c@0 as c, wc@1 as wc, ENC_TF(decoded:wc@2) as lhs:value0]
              DecodeObjectIdsExec: projections=[c, wc, decode(decoded:wc) as decoded:wc]
                ProjectionExec: expr=[subject@0 as c, object@1 as wc, object@1 as decoded:wc]
                  FilterExec: graph@0 IS NULL AND predicate@2 = <id>, projection=[subject@1, object@3]
                    DataSourceExec: partitions=1, partition_sizes=[1]
          ProbeShuffleExec: partitioning=RoundRobinBatch(1)
            ProjectionExec: expr=[r@0 as r, rhs:value0@1 as rhs:value0, geosparql_candidate(rhs:value0@1) as rhs:geometry]
              ProjectionExec: expr=[r@0 as r, ENC_TF(decoded:wr@2) as rhs:value0]
                DecodeObjectIdsExec: projections=[r, wr, decode(decoded:wr) as decoded:wr]
                  ProjectionExec: expr=[subject@0 as r, object@1 as wr, object@1 as decoded:wr]
                    FilterExec: graph@0 IS NULL AND predicate@2 = <id>, projection=[subject@1, object@3]
                      DataSourceExec: partitions=1, partition_sizes=[1]
    ");
    Ok(())
}

/// Removes parts of the plan that depend on the identifiers of blank nodes and terms.
fn normalize_plan(plan: &str) -> String {
    plan.lines()
        .map(|line| {
            let line = line.split(", dynamic_filters=").next().unwrap_or(line);
            match line.split_once("predicate@2 = ") {
                Some((start, end)) => {
                    let end = end.trim_start_matches(|c: char| c.is_ascii_digit());
                    format!("{start}predicate@2 = <id>{end}")
                }
                None => line.to_owned(),
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The same point in four CRSs is joined with the same area in two CRSs.
#[tokio::test]
async fn joins_align_crss() -> Result<()> {
    let data = r#"
        @prefix : <http://example.com/> .
        @prefix geo: <http://www.opengis.net/ont/geosparql#> .
        :crs84 :p "POINT(16.3725 48.2083)"^^geo:wktLiteral .
        :epsg4326 :p "<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(48.2083 16.3725)"^^geo:wktLiteral .
        :epsg31256 :p "<http://www.opengis.net/def/crs/EPSG/0/31256> POINT(341100.4425 3000.1767)"^^geo:wktLiteral .
        :epsg3857 :p "<http://www.opengis.net/def/crs/EPSG/0/3857> POINT(1822578.3630 6141578.7583)"^^geo:wktLiteral .
        :outside :p "<http://www.opengis.net/def/crs/EPSG/0/31256> POINT(351100 3000)"^^geo:wktLiteral .
        :area84 :q "POLYGON((16.36 48.20,16.38 48.20,16.38 48.21,16.36 48.21,16.36 48.20))"^^geo:wktLiteral .
        :area31256 :q "<http://www.opengis.net/def/crs/EPSG/0/31256> POLYGON((341000 2900,341200 2900,341200 3100,341000 3100,341000 2900))"^^geo:wktLiteral .
    "#;
    let store = create_all_stores(data, &|b| b.with_geosparql())
        .await?
        .swap_remove(0)
        .1;
    for filter in [
        "geof:sfWithin(?wa, ?wb)",
        "geof:sfContains(?wb, ?wa)",
        "geof:ehInside(?wa, ?wb)",
        "geof:distance(?wa, ?wb, uom:metre) < 100",
        "geof:distance(?wb, ?wa, uom:metre) < 100",
    ] {
        let query = format!("?a :p ?wa . ?b :q ?wb FILTER({filter})");
        let (solutions, plan) = execute(&store, &query).await?;
        assert!(plan.contains("SpatialJoinExec"), "{plan}");
        assert_eq!(solutions.len(), 8, "{filter}: {solutions:#?}");
        assert!(
            !solutions.iter().any(|s| s.contains("/outside>")),
            "{filter}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn unsupported_crs_is_an_error() -> Result<()> {
    let data = r#"
        @prefix : <http://example.com/> .
        @prefix geo: <http://www.opengis.net/ont/geosparql#> .
        :a :p "POINT(1 1)"^^geo:wktLiteral .
        :b :q "<http://www.opengis.net/def/crs/EPSG/0/4979> POINT(1 1)"^^geo:wktLiteral .
    "#;
    let store = create_all_stores(data, &|b| b.with_geosparql())
        .await?
        .swap_remove(0)
        .1;
    let query = "?a :p ?wa . ?b :q ?wb FILTER(geof:sfIntersects(?wa, ?wb))";
    let error = format!("{:?}", execute(&store, query).await.unwrap_err());
    assert!(error.contains("EPSG/0/4979> is not supported"), "{error}");
    Ok(())
}

// The seeds are separate tests such that they run in parallel.

#[tokio::test]
async fn randomized_comparison_with_nested_loops_0() -> Result<()> {
    compare_with_nested_loops(0).await
}

#[tokio::test]
async fn randomized_comparison_with_nested_loops_1() -> Result<()> {
    compare_with_nested_loops(1).await
}

#[tokio::test]
async fn randomized_comparison_with_nested_loops_2() -> Result<()> {
    compare_with_nested_loops(2).await
}

/// Runs the comparison with other seeds, e.g., `SEEDS=100..200 cargo test --release ... -- --ignored`.
#[tokio::test]
#[ignore = "only for extended tests"]
async fn randomized_comparison_with_nested_loops_extended() -> Result<()> {
    let seeds = std::env::var("SEEDS").unwrap_or_else(|_| "100..110".to_owned());
    let (start, end) = seeds.split_once("..").unwrap();
    for seed in start.parse::<u64>()?..end.parse::<u64>()? {
        compare_with_nested_loops(seed).await?;
    }
    Ok(())
}

/// Compares spatial joins with nested loop joins on random geometries.
async fn compare_with_nested_loops(seed: u64) -> Result<()> {
    let mut queries = Relation::ALL
        .into_iter()
        .map(|r| format!("FILTER(geof:{}(?wa, ?wb))", r.name()))
        .collect::<Vec<_>>();
    for side in ["a", "b"] {
        for distance in [
            "geof:distance(?wa, ?wb, uom:metre) < ?r",
            "geof:distance(?wa, ?wb, uom:degree) < ?r / 100000",
        ] {
            queries.push(format!("?{side} :radius ?r FILTER({distance})"));
        }
    }
    for distance in ["0", "150000", "2000000", "\"INF\"^^xsd:double", "-1"] {
        queries.push(format!(
            "FILTER(geof:distance(?wa, ?wb, uom:metre) < {distance})"
        ));
        queries.push(format!(
            "FILTER(geof:distance(?wa, ?wb, uom:metre) <= {distance})"
        ));
    }
    for distance in ["0", "1", "1.5"] {
        queries.push(format!(
            "FILTER(geof:distance(?wa, ?wb, uom:degree) < {distance})"
        ));
        queries.push(format!(
            "FILTER(geof:distance(?wa, ?wb, uom:degree) <= {distance})"
        ));
    }

    let mut num_matches = 0;
    let data = random_data(seed, 60);
    let (nested_loop, spatial, partitioned) = tokio::try_join!(
        create_memory_store(&data, without_spatial_joins),
        create_memory_store(&data, |b| b.with_geosparql()),
        create_memory_store(&data, |b| {
            b.with_session_config(Some(
                SessionConfig::new()
                    .with_target_partitions(4)
                    .with_batch_size(16),
            ))
            .with_geosparql()
        }),
    )?;
    for filter in &queries {
        let query = format!(
            "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> {PREFIXES}
                 SELECT ?a ?b {{ ?a :lhs ?wa . ?b :rhs ?wb . {filter} }}"
        );
        let (expected, plan) = execute(&nested_loop, &query).await?;
        assert!(plan.contains("NestedLoopJoinExec"), "{plan}");
        let mut is_spatial_join = false;
        for store in [&spatial, &partitioned] {
            let (actual, plan) = execute(store, &query).await?;
            is_spatial_join = plan.contains("SpatialJoinExec");
            if actual != expected {
                let difference = |lhs: &[String], rhs: &[String]| {
                    lhs.iter()
                        .filter(|s| !rhs.contains(s))
                        .take(5)
                        .cloned()
                        .collect::<Vec<_>>()
                };
                let missing = difference(&expected, &actual);
                let additional = difference(&actual, &expected);
                panic!(
                    "seed={seed}, {filter}\nmissing: {missing:#?}\nadditional: {additional:#?}\n{data}{plan}"
                );
            }
        }
        let is_disjoint = ["isjoint", "rcc8dc"].iter().any(|d| filter.contains(d));
        assert_eq!(is_spatial_join, !is_disjoint, "{filter}");
        num_matches += expected.len();
    }
    assert!(num_matches > 2_000, "{num_matches}");
    Ok(())
}

/// Creates geometries with coordinates on a small grid, such that all relations occur.
fn random_data(seed: u64, num_geometries: usize) -> String {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut data = String::from(
        "@prefix : <http://example.com/> .\n@prefix geo: <http://www.opengis.net/ont/geosparql#> .\n",
    );
    for predicate in ["lhs", "rhs"] {
        for i in 0..num_geometries {
            let mut literal = random_literal(&mut rng);
            let mut data_type = "wktLiteral";
            if rng.random_ratio(1, 6)
                && let Some(geometry) = parse_wkt_literal(&literal)
            {
                literal = format_gml_literal(&geometry.wkb, &geometry.crs)
                    .unwrap()
                    .replace('"', "'");
                data_type = "gmlLiteral";
            }
            writeln!(
                data,
                ":{predicate}{i} :{predicate} \"{literal}\"^^geo:{data_type} ; :radius {} .",
                i * 5_000
            )
            .unwrap();
        }
    }
    data
}

fn random_literal(rng: &mut StdRng) -> String {
    // Some geometries are next to the antimeridian or to the poles.
    let (x0, y0) = match rng.random_range(0..8) {
        0 => (176, 10),
        1 => (-180, 10),
        2 => (10, 86),
        _ => (10, 45),
    };
    let mut point = |max: i32| {
        let x = x0 + rng.random_range(0..=max);
        let y = y0 + rng.random_range(0..=max.min(4));
        (x, y)
    };
    let (a, b, c, d) = (point(4), point(4), point(4), point(4));
    let p = |(x, y): (i32, i32)| format!("{x} {y}");
    let rect = |(x1, y1): (i32, i32), (x2, y2): (i32, i32)| {
        let (x2, y2) = (
            if x1 == x2 { x2 + 1 } else { x2 },
            if y1 == y2 { y2 - 1 } else { y2 },
        );
        format!("(({x1} {y1}, {x2} {y1}, {x2} {y2}, {x1} {y2}, {x1} {y1}))")
    };
    // Metres in projected CRSs, close to the area of most other geometries.
    let projected = |(x, y): (i32, i32), order: [usize; 2]| {
        let coord = [(x - 10) * 80_000, 5_000_000 + (y - 45) * 110_000];
        format!("{} {}", coord[order[0]], coord[order[1]])
    };
    match rng.random_range(0..26) {
        0..=2 => format!("POINT({})", p(a)),
        3 => format!(
            "<http://www.opengis.net/def/crs/OGC/1.3/CRS84> POINT({})",
            p(a)
        ),
        4 => format!(
            "<http://www.opengis.net/def/crs/EPSG/0/4326> POINT({} {})",
            a.1, a.0
        ),
        5 | 6 => format!("LINESTRING({}, {}, {})", p(a), p(b), p(c)),
        7 => format!("MULTIPOINT(({}), ({}))", p(a), p(b)),
        8 => format!(
            "MULTILINESTRING(({}, {}), ({}, {}))",
            p(a),
            p(b),
            p(c),
            p(d)
        ),
        9..=11 => format!("POLYGON{}", rect(a, b)),
        // Often invalid
        12 => format!(
            "POLYGON(({}, {}, {}, {}, {}))",
            p(a),
            p(b),
            p(c),
            p(d),
            p(a)
        ),
        13 => format!("MULTIPOLYGON({}, {})", rect(a, b), rect(c, d)),
        16 => {
            // Northing and easting
            let [a, b, c] = [a, b, c].map(|p| projected((p.0 - 6, p.1 - 45), [1, 0]));
            format!(
                "<http://www.opengis.net/def/crs/EPSG/0/31256> POLYGON(({a}, {b}, {c}, {a}))"
            )
        }
        17 => format!(
            "<http://www.opengis.net/def/crs/EPSG/0/32632> LINESTRING({}, {})",
            projected((a.0 + 6, a.1), [0, 1]),
            projected((b.0 + 6, b.1), [0, 1])
        ),
        18 => format!(
            "<http://www.opengis.net/def/crs/EPSG/0/32632> POINT({})",
            projected((a.0 + 6, a.1), [0, 1])
        ),
        // Rectangles on a grid of the CRS, such that corners are exactly on the edges of others
        19..=22 => {
            let (a, b) = ((a.0 + 6, a.1), (b.0 + 6 + i32::from(a.0 == b.0), b.1));
            let b = (b.0, if a.1 == b.1 { b.1 + 1 } else { b.1 });
            let corners = [a, (b.0, a.1), b, (a.0, b.1), a].map(|c| projected(c, [0, 1]));
            let code = if c.0 % 3 == 0 { 3857 } else { 32632 };
            format!(
                "<http://www.opengis.net/def/crs/EPSG/0/{code}> POLYGON(({}))",
                corners.join(", ")
            )
        }
        // Longitudes from 180 to 360
        23 => format!("POINT({})", p((a.0 + 360 * i32::from(a.0 < 0), a.1))),
        24 => format!(
            "POLYGON{}",
            rect(
                (a.0 + 360 * i32::from(a.0 < 0), a.1),
                (b.0 + 360 * i32::from(b.0 < 0), b.1)
            )
        ),
        // Close to the antimeridian: NZGD2000 / New Zealand Transverse Mercator 2000
        25 => format!(
            "<http://www.opengis.net/def/crs/EPSG/0/2193> POLYGON(({0} {1}, {0} {2}, {3} {2}, {3} {1}, {0} {1}))",
            9_000_000 + a.1 * 100_000 - 4_500_000,
            1_600_000 + (a.0 % 10) * 150_000,
            1_600_000 + (b.0 % 10) * 150_000 + 70_000,
            9_000_000 + b.1 * 100_000 - 4_450_000,
        ),
        14 => format!("GEOMETRYCOLLECTION(POINT({}), POLYGON{})", p(a), rect(b, c)),
        _ => [
            "POINT EMPTY",
            "POLYGON EMPTY",
            "GEOMETRYCOLLECTION EMPTY",
            "POINT(1",
        ][rng.random_range(0..4)]
        .to_owned(),
    }
}

async fn create_memory_store(
    data: &str,
    configure: impl Fn(RdfFusionContextBuilder) -> RdfFusionContextBuilder,
) -> Result<Store> {
    let store: Store = configure(RdfFusionContextBuilder::default())
        .in_memory()
        .try_into()?;
    store
        .load_from_reader(
            std::io::Cursor::new(data.to_owned()),
            rdf_fusion::storage::rdf_files::RdfFileScanOptions::with_format(
                rdf_fusion::common::RdfFormat::TriG,
            ),
        )
        .await?;
    Ok(store)
}

fn without_spatial_joins(builder: RdfFusionContextBuilder) -> RdfFusionContextBuilder {
    let mut options = SedonaOptions::default();
    options.spatial_join.enable = false;
    builder.with_config_extension(options).with_geosparql()
}

/// Returns the sorted solutions and the physical plan of a query (or a group graph pattern).
async fn execute(store: &Store, query: &str) -> Result<(Vec<String>, String)> {
    let query = if query.contains("PREFIX") {
        query.to_owned()
    } else if query.starts_with("SELECT") {
        format!("{PREFIXES} {query}")
    } else {
        format!("{PREFIXES} SELECT * {{ {query} }}")
    };
    let (results, explanation) = store
        .explain_query_opt(&query, QueryOptions::default())
        .await?;
    let QueryResults::Solutions(solutions) = results else {
        bail!("Expected solutions");
    };
    let mut result = solutions
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .map(|solution| {
            let mut terms = solution
                .iter()
                .map(|(variable, term)| format!("{variable}={term}"))
                .collect::<Vec<_>>();
            terms.sort();
            terms.join(" ")
        })
        .collect::<Vec<_>>();
    result.sort();
    let plan = displayable(explanation.execution_plan.as_ref())
        .indent(false)
        .to_string();
    Ok((result, plan))
}
