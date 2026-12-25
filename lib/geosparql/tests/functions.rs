//! Tests for each function of GeoSPARQL.

use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::QueryResultsFormat;
use rdf_fusion::store::Store;
use rdf_fusion_geosparql::GeoSparqlExt;

type TestResult = anyhow::Result<()>;

const PREFIXES: &str = r#"
PREFIX geo: <http://www.opengis.net/ont/geosparql#>
PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
PREFIX uom: <http://www.opengis.net/def/uom/OGC/1.0/>
PREFIX unit: <http://qudt.org/vocab/unit/>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
"#;

const CRS84: &str = "http://www.opengis.net/def/crs/OGC/1.3/CRS84";
const EPSG_4326: &str = "http://www.opengis.net/def/crs/EPSG/0/4326";

const SQUARE: &str = "POLYGON((0 0,4 0,4 4,0 4,0 0))";
const BOWTIE: &str = "POLYGON((0 0,4 4,4 0,0 4,0 0))";

/// Evaluates a SPARQL expression. The result is empty for expression errors.
async fn try_evaluate(expression: &str) -> anyhow::Result<String> {
    let store: Store = RdfFusionContextBuilder::default()
        .in_memory()
        .with_geosparql()
        .try_into()?;
    let query = format!("{PREFIXES} SELECT ({expression} AS ?result) {{}}");
    let results = store.query(query.as_str()).await?;
    let mut buffer = Vec::new();
    results.write(&mut buffer, QueryResultsFormat::Tsv).await?;
    let result = String::from_utf8(buffer)?;
    Ok(result.trim_start_matches("?result\n").trim_end().to_owned())
}

async fn evaluate(expression: &str) -> String {
    try_evaluate(expression)
        .await
        .unwrap_or_else(|err| panic!("{expression}: {err}"))
}

fn wkt(value: &str) -> String {
    format!("\"{value}\"^^geo:wktLiteral")
}

/// Evaluates a function on WKT literals.
async fn call(function: &str, geometries: &[&str], args: &str) -> String {
    let geometries = geometries.iter().map(|g| wkt(g)).collect::<Vec<_>>();
    evaluate(&format!("geof:{function}({}{args})", geometries.join(", "))).await
}

/// Evaluates a function that returns a geometry. Returns the WKT.
async fn call_wkt(function: &str, geometries: &[&str], args: &str) -> String {
    let result = call(function, geometries, args).await;
    match result.strip_suffix("\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>") {
        Some(result) => result.trim_start_matches('"').to_owned(),
        None => result,
    }
}

async fn call_double(function: &str, geometries: &[&str], args: &str) -> f64 {
    let result = call(function, geometries, args).await;
    let value = result
        .trim_start_matches('"')
        .split('"')
        .next()
        .unwrap_or_default();
    value
        .parse()
        .unwrap_or_else(|_| panic!("Not a number: {result:?}"))
}

/// The number of features in a `geof:` relation: Returns the names of all relations that hold.
async fn relations(prefix: &str, names: &[&str], lhs: &str, rhs: &str) -> String {
    let mut result = Vec::new();
    for name in names {
        match call(&format!("{prefix}{name}"), &[lhs, rhs], "")
            .await
            .as_str()
        {
            "true" => result.push((*name).to_owned()),
            "false" => {}
            "" => result.push(format!("{name}=error")),
            other => panic!("Unexpected result: {other}"),
        }
    }
    result.join(" ")
}

const SF: [&str; 8] = [
    "Equals",
    "Disjoint",
    "Intersects",
    "Touches",
    "Crosses",
    "Within",
    "Contains",
    "Overlaps",
];
const EH: [&str; 8] = [
    "Equals",
    "Disjoint",
    "Meet",
    "Overlap",
    "Covers",
    "CoveredBy",
    "Inside",
    "Contains",
];
const RCC8: [&str; 8] = ["eq", "dc", "ec", "po", "tppi", "tpp", "ntpp", "ntppi"];

#[tokio::test]
async fn simple_features_relations() -> TestResult {
    for (lhs, rhs, expected) in [
        (SQUARE, SQUARE, "Equals Intersects Within Contains"),
        // The start of the ring is irrelevant.
        (
            SQUARE,
            "POLYGON((4 4,0 4,0 0,4 0,4 4))",
            "Equals Intersects Within Contains",
        ),
        (SQUARE, "POLYGON((9 9,10 9,10 10,9 9))", "Disjoint"),
        (
            SQUARE,
            "POLYGON((4 0,8 0,8 4,4 4,4 0))",
            "Intersects Touches",
        ),
        (
            SQUARE,
            "POLYGON((2 2,6 2,6 6,2 6,2 2))",
            "Intersects Overlaps",
        ),
        (SQUARE, "POLYGON((1 1,2 1,2 2,1 1))", "Intersects Contains"),
        ("POINT(1 1)", SQUARE, "Intersects Within"),
        ("POINT(0 1)", SQUARE, "Intersects Touches"),
        (
            "POINT(1 1)",
            "POINT(1 1)",
            "Equals Intersects Within Contains",
        ),
        ("LINESTRING(-1 1,9 1)", SQUARE, "Intersects Crosses"),
        (
            "LINESTRING(0 0,2 2)",
            "LINESTRING(0 2,2 0)",
            "Intersects Crosses",
        ),
        (
            "LINESTRING(0 0,2 0)",
            "LINESTRING(1 0,3 0)",
            "Intersects Overlaps",
        ),
        ("MULTIPOINT((1 1),(9 9))", SQUARE, "Intersects Crosses"),
        // Empty geometries contain the same (i.e., no) points but do not have common points.
        ("POINT EMPTY", SQUARE, "Disjoint"),
        ("POINT EMPTY", "", "Equals Disjoint"),
        // Only two relations are defined for geometry collections.
        (
            "GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(8 8,9 9))",
            SQUARE,
            "Equals=error Intersects Touches=error Crosses=error Within=error Contains=error Overlaps=error",
        ),
    ] {
        assert_eq!(
            relations("sf", &SF, lhs, rhs).await,
            expected,
            "{lhs} {rhs}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn egenhofer_relations() -> TestResult {
    for (lhs, rhs, expected) in [
        (SQUARE, SQUARE, "Equals"),
        (SQUARE, "POLYGON((9 9,10 9,10 10,9 9))", "Disjoint"),
        (SQUARE, "POLYGON((4 0,8 0,8 4,4 4,4 0))", "Meet"),
        (SQUARE, "POLYGON((2 2,6 2,6 6,2 6,2 2))", "Overlap"),
        (SQUARE, "POLYGON((0 0,2 0,2 2,0 0))", "Covers"),
        ("POLYGON((0 0,2 0,2 2,0 0))", SQUARE, "CoveredBy"),
        ("POLYGON((1 1,2 1,2 2,1 1))", SQUARE, "Inside"),
        (SQUARE, "POLYGON((1 1,2 1,2 2,1 1))", "Contains"),
    ] {
        assert_eq!(
            relations("eh", &EH, lhs, rhs).await,
            expected,
            "{lhs} {rhs}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn rcc8_relations() -> TestResult {
    for (lhs, rhs, expected) in [
        (SQUARE, SQUARE, "eq"),
        (SQUARE, "POLYGON((9 9,10 9,10 10,9 9))", "dc"),
        (SQUARE, "POLYGON((4 0,8 0,8 4,4 4,4 0))", "ec"),
        (SQUARE, "POLYGON((2 2,6 2,6 6,2 6,2 2))", "po"),
        (SQUARE, "POLYGON((0 0,2 0,2 2,0 0))", "tppi"),
        ("POLYGON((0 0,2 0,2 2,0 0))", SQUARE, "tpp"),
        ("POLYGON((1 1,2 1,2 2,1 1))", SQUARE, "ntpp"),
        (SQUARE, "POLYGON((1 1,2 1,2 2,1 1))", "ntppi"),
    ] {
        assert_eq!(
            relations("rcc8", &RCC8, lhs, rhs).await,
            expected,
            "{lhs} {rhs}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn relate() -> TestResult {
    let geometries = ["POINT(1 1)", SQUARE];
    assert_eq!(call("relate", &geometries, ", \"0FFFFF212\"").await, "true");
    assert_eq!(call("relate", &geometries, ", \"T*F**F***\"").await, "true");
    assert_eq!(
        call("relate", &geometries, ", \"FF*FF****\"").await,
        "false"
    );
    // Invalid patterns
    for pattern in ["\"T*F\"", "\"X*F**F***\"", "1", "\"\""] {
        assert_eq!(
            call("relate", &geometries, &format!(", {pattern}")).await,
            ""
        );
    }
    Ok(())
}

#[tokio::test]
async fn distance() -> TestResult {
    let points = ["POINT(0 0)", "POINT(1 0)"];
    for (units, expected) in [
        ("uom:metre", 111_319.490_793),
        ("unit:KiloM", 111.319_490),
        ("uom:degree", 1.0),
        ("uom:radian", 0.017_453_292),
        (
            "\"http://www.opengis.net/def/uom/OGC/1.0/metre\"^^xsd:anyURI",
            111_319.490_793,
        ),
    ] {
        let distance = call_double("distance", &points, &format!(", {units}")).await;
        assert!((distance - expected).abs() < 1e-5, "{units}: {distance}");
    }

    // One degree of longitude is shorter further north. The axis order matters.
    let north = format!("<{EPSG_4326}> POINT(60 0)");
    let east = format!("<{EPSG_4326}> POINT(60 1)");
    let distance = call_double("distance", &[&north, &east], ", uom:metre").await;
    assert!((distance - 55_799.47).abs() < 0.1, "{distance}");

    // Geometries that intersect
    let inside = call_double("distance", &["POINT(1 1)", SQUARE], ", uom:metre").await;
    assert_eq!(inside, 0.0);
    Ok(())
}

#[tokio::test]
async fn distance_errors() -> TestResult {
    for (geometries, units) in [
        (["POINT(0 0)", "POINT(1 0)"], "uom:unity"),
        (["POINT(0 0)", "POINT(1 0)"], "\"metre\""),
        (["POINT(0 0)", "POINT(1 0)"], "1"),
        (["POINT(0 0)", "POINT(500 0)"], "uom:metre"),
        (["POINT(0 0)", "POINT EMPTY"], "uom:metre"),
        (["POINT(0 0)", "POINT EMPTY"], "uom:degree"),
        (["POINT(9 0)", BOWTIE], "uom:metre"),
    ] {
        let result = call("distance", &geometries, &format!(", {units}")).await;
        assert_eq!(result, "", "{geometries:?} {units}");
    }
    Ok(())
}

#[tokio::test]
async fn buffer() -> TestResult {
    let envelope = |buffer: String| async move {
        evaluate(&format!("geof:envelope({buffer})")).await
    };
    let expected = "\"POLYGON((0 0,0 4,4 4,4 0,0 0))\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
    let result =
        envelope(format!("geof:buffer({}, 2, uom:degree)", wkt("POINT(2 2)"))).await;
    assert_eq!(result, expected);

    // The points of a buffer in metres have the requested distance, independent of the latitude.
    for lat in ["0", "48", "-80"] {
        let point = wkt(&format!("POINT(16 {lat})"));
        for (radius, units) in [("1000", "uom:metre"), ("1.0", "unit:KiloM")] {
            let buffer = format!("geof:buffer({point}, {radius}, {units})");
            let distance = evaluate(&format!(
                "geof:distance({point}, geof:boundary({buffer}), uom:metre)"
            ))
            .await;
            let distance = distance.trim_matches('"').split('"').next().unwrap();
            let distance: f64 = distance.parse()?;
            // Circles are approximated with 8 segments per quarter.
            assert!((995.0..=1000.01).contains(&distance), "{distance}");
        }
    }

    // A negative radius shrinks polygons.
    let shrunken = call_wkt("buffer", &[SQUARE], ", -1, uom:degree").await;
    assert_eq!(shrunken, "POLYGON((1 1,1 3,3 3,3 1,1 1))");
    Ok(())
}

#[tokio::test]
async fn buffer_errors() -> TestResult {
    for (geometry, args) in [
        ("POINT(0 0)", "1, uom:unity"),
        ("POINT(0 0)", "\"1\", uom:metre"),
        ("POINT(0 0)", "\"NaN\"^^xsd:double, uom:metre"),
        ("POINT(0 0)", "\"INF\"^^xsd:double, uom:metre"),
        // These buffers cannot be represented by a polygon with longitudes and latitudes.
        ("POINT(0 90)", "10, uom:metre"),
        ("POINT(180 0)", "10, uom:metre"),
        ("POINT(0 0)", "5000, unit:KiloM"),
    ] {
        let result = call("buffer", &[geometry], &format!(", {args}")).await;
        assert_eq!(result, "", "{geometry} {args}");
    }
    Ok(())
}

#[tokio::test]
async fn unary_geometry_functions() -> TestResult {
    for (function, geometry, expected) in [
        (
            "convexHull",
            "MULTIPOINT((0 0),(4 0),(4 4),(3 1))",
            "POLYGON((0 0,4 4,4 0,0 0))",
        ),
        (
            "envelope",
            "LINESTRING(1 2,3 4)",
            "POLYGON((1 2,1 4,3 4,3 2,1 2))",
        ),
        ("envelope", "POINT(1 2)", "POINT(1 2)"),
        ("boundary", SQUARE, "LINESTRING(0 0,4 0,4 4,0 4,0 0)"),
        (
            "boundary",
            "LINESTRING(0 0,1 1,2 0)",
            "MULTIPOINT((0 0),(2 0))",
        ),
        // The boundary of invalid polygons is not defined.
        ("boundary", BOWTIE, ""),
    ] {
        assert_eq!(
            call_wkt(function, &[geometry], "").await,
            expected,
            "{function}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn overlay_functions() -> TestResult {
    let args = [SQUARE, "POLYGON((2 0,6 0,6 4,2 4,2 0))"];
    for (function, expected) in [
        ("intersection", "POLYGON((2 0,4 0,4 4,2 4,2 0))"),
        ("union", "POLYGON((0 0,6 0,6 4,0 4,0 0))"),
        ("difference", "POLYGON((0 0,2 0,2 4,0 4,0 0))"),
        (
            "symDifference",
            "MULTIPOLYGON(((0 0,2 0,2 4,0 4,0 0)),((4 0,6 0,6 4,4 4,4 0)))",
        ),
    ] {
        // The start of the rings is not specified.
        let result = call(function, &args, "").await;
        let datatype = "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
        assert!(result.ends_with(datatype), "{function}: {result}");
        let equals = evaluate(&format!(
            "geof:sfEquals(geof:{function}({}, {}), {})",
            wkt(args[0]),
            wkt(args[1]),
            wkt(expected)
        ))
        .await;
        assert_eq!(equals, "true", "{function}: {result}");
        assert_eq!(call(function, &[SQUARE, BOWTIE], "").await, "");
    }
    Ok(())
}

#[tokio::test]
async fn results_keep_the_crs() -> TestResult {
    let polygon = format!("<{EPSG_4326}> POLYGON((0 10,1 10,1 12,0 12,0 10))");
    assert_eq!(
        call_wkt("envelope", &[&polygon], "").await,
        format!("<{EPSG_4326}> POLYGON((0 10,1 10,1 12,0 12,0 10))")
    );
    Ok(())
}

#[tokio::test]
async fn get_srid() -> TestResult {
    let datatype = "^^<http://www.w3.org/2001/XMLSchema#anyURI>";
    let other = "http://www.opengis.net/def/crs/EPSG/0/31256";
    for (geometry, expected) in [
        ("POINT(0 0)".to_owned(), CRS84),
        (format!("<{EPSG_4326}> POINT(0 0)"), EPSG_4326),
        (format!("<{other}> POINT(0 0)"), other),
    ] {
        assert_eq!(
            call("getSRID", &[&geometry], "").await,
            format!("\"{expected}\"{datatype}")
        );
    }
    Ok(())
}

#[tokio::test]
async fn invalid_arguments_are_expression_errors() -> TestResult {
    let point = wkt("POINT(0 0)");
    for expression in [
        format!("geof:sfIntersects({point}, {})", wkt("POINT(0)")),
        format!("geof:sfIntersects({point}, {})", wkt("no geometry")),
        format!("geof:sfIntersects({point}, \"POINT(0 0)\")"),
        format!("geof:sfIntersects({point}, <http://example.org>)"),
        format!("geof:sfIntersects({point}, 1)"),
        format!("geof:sfIntersects({point}, ?unbound)"),
        format!("geof:envelope({})", wkt("POINT(0)")),
        "geof:getSRID(1)".to_owned(),
        // Invalid polygons
        format!("geof:sfIntersects({}, {point})", wkt(BOWTIE)),
    ] {
        assert_eq!(evaluate(&expression).await, "", "{expression}");
    }
    Ok(())
}

#[tokio::test]
async fn unsupported_crs_is_reported() -> TestResult {
    let point_with = |crs| wkt(&format!("<{crs}> POINT(0 0)"));
    // A three-dimensional, an unknown, and a custom CRS
    for crs in [
        "http://www.opengis.net/def/crs/EPSG/0/4979",
        "http://www.opengis.net/def/crs/EPSG/0/999999",
        "http://example.com/crs",
    ] {
        let point = point_with(crs);
        for expression in [
            format!("geof:sfIntersects({point}, {point})"),
            format!("geof:distance({point}, {}, uom:metre)", wkt("POINT(0 0)")),
            format!("geof:envelope({point})"),
            format!("geof:buffer({point}, 1, uom:metre)"),
        ] {
            let error = try_evaluate(&expression).await.unwrap_err().to_string();
            assert!(
                error.contains(&format!("The CRS <{crs}> is not supported")),
                "{error}"
            );
        }
    }
    let point = point_with("http://example.com/crs");
    // Other functions still work.
    assert_eq!(
        evaluate(&format!("DATATYPE({point}) = geo:wktLiteral")).await,
        "true"
    );
    Ok(())
}

#[tokio::test]
async fn equality_of_geometries() -> TestResult {
    let equals = |lhs: &str, rhs: &str| format!("{} = {}", wkt(lhs), wkt(rhs));
    assert_eq!(
        evaluate(&equals("POINT(1 2)", "POINT (1.0 2)")).await,
        "true"
    );
    // The literals may represent the same geometry.
    assert_eq!(
        evaluate(&equals("POINT(1 2)", "MULTIPOINT((1 2))")).await,
        ""
    );
    Ok(())
}

/// The same point in several CRSs. The coordinates have been computed with the tool `cs2cs` of PROJ.
const VIENNA: [&str; 6] = [
    "POINT(16.3725 48.2083)",
    "<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(48.2083 16.3725)",
    // Northing first
    "<http://www.opengis.net/def/crs/EPSG/0/31256> POINT(341100.4425 3000.1767)",
    "<http://www.opengis.net/def/crs/EPSG/0/31287> POINT(483194.5356 625826.3812)",
    // Easting first
    "<http://www.opengis.net/def/crs/EPSG/0/3857> POINT(1822578.3630 6141578.7583)",
    "<http://www.opengis.net/def/crs/EPSG/0/25833> POINT(601968.4286 5340362.9828)",
];

/// Transformations between datums ignore the height, which leads to errors of about one millimetre.
const MAX_CRS_ERROR: f64 = 0.01;

#[tokio::test]
async fn crss_are_aligned() -> TestResult {
    let graz = "POINT(15.4395 47.0707)";
    let expected = call_double("distance", &[VIENNA[0], graz], ", uom:metre").await;
    let around = "POLYGON((16.3724 48.2082,16.3726 48.2082,16.3726 48.2084,16.3724 48.2084,16.3724 48.2082))";
    for lhs in VIENNA {
        for rhs in VIENNA {
            let distance = call_double("distance", &[lhs, rhs], ", uom:metre").await;
            assert!(distance < MAX_CRS_ERROR, "{lhs} {rhs}: {distance}");
        }
        let distance = call_double("distance", &[graz, lhs], ", uom:metre").await;
        assert!(
            (distance - expected).abs() < MAX_CRS_ERROR,
            "{lhs}: {distance}"
        );
        assert_eq!(call("sfWithin", &[lhs, around], "").await, "true");
        assert_eq!(call("sfContains", &[around, lhs], "").await, "true");
        assert_eq!(
            call("relate", &[lhs, around], ", \"T*F**F***\"").await,
            "true"
        );
        assert_eq!(call("sfWithin", &[lhs, graz], "").await, "false");
    }
    // Both CRSs have the same coordinates. Hence, there are no rounding errors.
    assert_eq!(call("sfEquals", &[VIENNA[0], VIENNA[1]], "").await, "true");
    Ok(())
}

#[tokio::test]
async fn overlays_use_the_crs_of_the_first_geometry() -> TestResult {
    for lhs in VIENNA {
        for rhs in VIENNA {
            let crs = |literal: &str| {
                literal
                    .strip_prefix('<')
                    .map(|l| l.split_once('>').unwrap().0.to_owned())
            };
            let union = call_wkt("union", &[lhs, rhs], "").await;
            assert_eq!(crs(&union), crs(lhs), "{lhs} {rhs}: {union}");
            let distance =
                call_double("distance", &[&union, VIENNA[0]], ", uom:metre").await;
            assert!(distance < MAX_CRS_ERROR, "{union}: {distance}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn geometries_in_projected_crss() -> TestResult {
    let crs = "http://www.opengis.net/def/crs/EPSG/0/31256";
    // The coordinates do not change if only one geometry is involved.
    let line = format!("<{crs}> LINESTRING(341100 3000,341200 3100)");
    assert_eq!(
        call_wkt("envelope", &[&line], "").await,
        format!(
            "<{crs}> POLYGON((341100 3000,341100 3100,341200 3100,341200 3000,341100 3000))"
        )
    );

    let buffer = call_wkt("buffer", &[VIENNA[2]], ", 100, uom:metre").await;
    assert!(
        buffer.starts_with(&format!("<{crs}> POLYGON((341")),
        "{buffer}"
    );
    for (northing, expected) in [(341199, "true"), (341201, "false")] {
        let point = format!("<{crs}> POINT({northing} 3000.1767)");
        assert_eq!(call("sfWithin", &[&point, &buffer], "").await, expected);
    }
    Ok(())
}

/// Relations are evaluated in the CRS of the first geometry. In longitude/latitude, the corner in the
/// middle of an edge would be slightly next to the edge.
#[tokio::test]
async fn relations_are_exact_in_projected_crss() -> TestResult {
    for (code, x, y) in [(31256, 341000, 3000), (25833, 601000, 5340000)] {
        let polygon = |coords: [(i32, i32); 5]| {
            let coords = coords
                .map(|(dx, dy)| format!("{} {}", x + dx, y + dy))
                .join(",");
            format!("<http://www.opengis.net/def/crs/EPSG/0/{code}> POLYGON(({coords}))")
        };
        let large = polygon([(0, 0), (0, 9000), (1000, 9000), (1000, 0), (0, 0)]);
        let next = polygon([
            (1000, 1000),
            (1000, 4000),
            (2000, 4000),
            (2000, 1000),
            (1000, 1000),
        ]);
        let inside = polygon([
            (500, 1000),
            (500, 4000),
            (1000, 4000),
            (1000, 1000),
            (500, 1000),
        ]);
        for (function, args, expected) in [
            ("sfTouches", [&large, &next], "true"),
            ("sfOverlaps", [&large, &next], "false"),
            ("ehMeet", [&next, &large], "true"),
            ("rcc8ec", [&large, &next], "true"),
            ("sfWithin", [&inside, &large], "true"),
            ("ehCoveredBy", [&inside, &large], "true"),
            ("rcc8tppi", [&large, &inside], "true"),
            ("ehInside", [&inside, &large], "false"),
        ] {
            let args = args.map(String::as_str);
            assert_eq!(call(function, &args, "").await, expected, "{function}");
        }
    }
    Ok(())
}

/// Lengths are measured in the CRS of the first geometry if it is projected.
#[tokio::test]
async fn distances_in_projected_crss() -> TestResult {
    const EPSG: &str = "http://www.opengis.net/def/crs/EPSG/0";
    let point = |code: u32, x: f64, y: f64| format!("<{EPSG}/{code}> POINT({x} {y})");
    // EPSG:2263 has the unit US survey foot.
    let metres_per_foot = 1200.0 / 3937.0;
    for (code, factor) in [(31256, 1.0), (2263, metres_per_foot)] {
        let args = [
            point(code, 300_000.0, 200_000.0),
            point(code, 303_000.0, 204_000.0),
        ];
        let args = [args[0].as_str(), args[1].as_str()];
        let distance = call_double("distance", &args, ", uom:metre").await;
        assert!((distance - 5000.0 * factor).abs() < 1e-6, "{distance}");
        let distance = call_double("distance", &args, ", unit:KiloM").await;
        assert!((distance - 5.0 * factor).abs() < 1e-9, "{distance}");

        // Degrees require longitudes and latitudes.
        let distance = call_double("distance", &args, ", uom:degree").await;
        assert!((0.001..0.1).contains(&distance), "{distance}");

        let buffer = call_wkt("buffer", &[args[0]], ", 5, unit:KiloM").await;
        for (radius, expected) in [(4.99, "true"), (5.01, "false")] {
            let x = 300_000.0 + radius * 1000.0 / factor;
            let point = point(code, x, 200_000.0);
            assert_eq!(call("sfWithin", &[&point, &buffer], "").await, expected);
        }
    }

    // Web Mercator scales lengths by about 1 / cos(latitude).
    let graz = "POINT(15.4395 47.0707)";
    let geodesic = call_double("distance", &[graz, VIENNA[4]], ", uom:metre").await;
    let planar = call_double("distance", &[VIENNA[4], graz], ", uom:metre").await;
    assert!(
        (1.46..1.5).contains(&(planar / geodesic)),
        "{planar} {geodesic}"
    );
    Ok(())
}

#[tokio::test]
async fn points_outside_of_the_crs_are_expression_errors() -> TestResult {
    let point = "<http://www.opengis.net/def/crs/EPSG/0/25833> POINT(1e30 1e30)";
    for function in ["sfIntersects", "sfDisjoint", "union"] {
        let args = ["POINT(0 0)", point];
        assert_eq!(call(function, &args, "").await, "", "{function}");
    }
    assert_eq!(
        call("distance", &["POINT(0 0)", point], ", uom:metre").await,
        ""
    );
    Ok(())
}

#[tokio::test]
async fn gml_literals() -> TestResult {
    const POINT: &str = "'<Point srsName=\"http://www.opengis.net/def/crs/EPSG/0/4326\"><pos>48 16</pos></Point>'^^geo:gmlLiteral";
    const LINE: &str = "'<gml:LineString xmlns:gml=\"http://www.opengis.net/gml\"><gml:posList>0 0 4 2</gml:posList></gml:LineString>'^^geo:gmlLiteral";
    for (expression, expected) in [
        (format!("geof:getSRID({POINT}) = <{EPSG_4326}>"), ""),
        (format!("STR(geof:getSRID({POINT})) = \"{EPSG_4326}\""), "true"),
        // Both serializations can be combined.
        (
            format!("geof:sfEquals({POINT}, \"POINT(16 48)\"^^geo:wktLiteral)"),
            "true",
        ),
        (
            format!("geof:sfWithin(\"POINT(2 1)\"^^geo:wktLiteral, {LINE})"),
            "true",
        ),
        (
            format!("geof:distance({POINT}, \"POINT(16 48)\"^^geo:wktLiteral, uom:metre)"),
            "\"0\"^^<http://www.w3.org/2001/XMLSchema#double>",
        ),
        // Results have the serialization of the first geometry.
        (
            format!("geof:envelope({LINE})"),
            "\"<gml:Polygon xmlns:gml=\\\"http://www.opengis.net/gml/3.2\\\" srsName=\\\"http://www.opengis.net/def/crs/OGC/1.3/CRS84\\\"><gml:exterior><gml:LinearRing><gml:posList>0 0 0 2 4 2 4 0 0 0</gml:posList></gml:LinearRing></gml:exterior></gml:Polygon>\"^^<http://www.opengis.net/ont/geosparql#gmlLiteral>",
        ),
        (
            format!("geof:intersection({POINT}, \"POINT(16 48)\"^^geo:wktLiteral)"),
            "\"<gml:Point xmlns:gml=\\\"http://www.opengis.net/gml/3.2\\\" srsName=\\\"http://www.opengis.net/def/crs/EPSG/0/4326\\\"><gml:pos>48 16</gml:pos></gml:Point>\"^^<http://www.opengis.net/ont/geosparql#gmlLiteral>",
        ),
        (
            format!("geof:intersection(\"POINT(16 48)\"^^geo:wktLiteral, {POINT})"),
            "\"POINT(16 48)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
        ),
        // Invalid literals
        ("geof:envelope(\"<Point>\"^^geo:gmlLiteral)".to_owned(), ""),
        ("geof:envelope(\"POINT(1 2)\"^^geo:gmlLiteral)".to_owned(), ""),
        (
            "geof:sfIntersects(\"<Point><pos>1 2</pos></Point>\"^^geo:wktLiteral, \"POINT(1 2)\"^^geo:wktLiteral)".to_owned(),
            "",
        ),
        // The lexical form does not change without a function.
        (format!("STRLEN(STR({POINT}))"), "84"),
    ] {
        assert_eq!(evaluate(&expression).await, expected, "{expression}");
    }
    Ok(())
}
