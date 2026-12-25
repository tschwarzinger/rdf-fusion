//! Compares the functions with `spargeo`, Oxigraph's implementation of GeoSPARQL, on random
//! geometries.

use anyhow::{Context, Result, bail};
use futures::TryStreamExt;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rdf_fusion::common::{Literal, NamedNode, Term};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::{QueryResults, QuerySolution};
use rdf_fusion::store::Store;
use rdf_fusion_geosparql::GeoSparqlExt;
use rdf_fusion_geosparql::vocab::WKT_LITERAL;
use spargeo::GEOSPARQL_EXTENSION_FUNCTIONS;
use std::collections::BTreeMap;

const PREFIXES: &str = "
PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
PREFIX uom: <http://www.opengis.net/def/uom/OGC/1.0/>";

const SF_RELATIONS: [&str; 8] = [
    "sfEquals",
    "sfDisjoint",
    "sfIntersects",
    "sfTouches",
    "sfCrosses",
    "sfWithin",
    "sfContains",
    "sfOverlaps",
];

/// The patterns from the tables in section 10 of the GeoSPARQL 1.1 standard.
///
/// `spargeo` derives these relations from the predicates of Simple Features. This leads to different
/// results, e.g., `ehOverlap` is false for a line that crosses a polygon, and `rcc8po` is true for
/// lines. Therefore, we evaluate the patterns from the standard with the DE-9IM of `spargeo`.
const PATTERNS: [(&str, &[&str]); 16] = [
    ("ehEquals", &["TFFFTFFFT"]),
    ("ehDisjoint", &["FF*FF****"]),
    ("ehMeet", &["FT*******", "F**T*****", "F***T****"]),
    ("ehOverlap", &["T*T***T**"]),
    ("ehCovers", &["T*TFT*FF*"]),
    ("ehCoveredBy", &["TFF*TFT**"]),
    ("ehInside", &["TFF*FFT**"]),
    ("ehContains", &["T*TFF*FF*"]),
    ("rcc8eq", &["TFFFTFFFT"]),
    ("rcc8dc", &["FFTFFTTTT"]),
    ("rcc8ec", &["FFTFTTTTT"]),
    ("rcc8po", &["TTTTTTTTT"]),
    ("rcc8tppi", &["TTTFTTFFT"]),
    ("rcc8tpp", &["TFFTTFTTT"]),
    ("rcc8ntpp", &["TFFTFFTTT"]),
    ("rcc8ntppi", &["TTTFFTFFT"]),
];

#[tokio::test]
async fn relations() -> Result<()> {
    let pairs = random_pairs(2000, random_geometry);
    let names = SF_RELATIONS.iter().copied();
    let names = names.chain(PATTERNS.map(|(name, _)| name));
    let expressions = names
        .map(|name| (name, format!("geof:{name}(?a, ?b)")))
        .collect::<Vec<_>>();
    let solutions = evaluate(&pairs, &expressions).await?;

    let is_true = Some(Term::from(Literal::from(true)));
    let mut num_true = BTreeMap::<&str, usize>::new();
    for ((a, b), solution) in pairs.iter().zip(&solutions) {
        for name in SF_RELATIONS {
            let actual = solution.get(name).cloned();
            *num_true.entry(name).or_default() += usize::from(actual == is_true);
            assert_eq!(actual, spargeo(name, &[a, b]), "{name}({a}, {b})");
        }
        for (name, patterns) in PATTERNS {
            let actual = solution.get(name).cloned();
            *num_true.entry(name).or_default() += usize::from(actual == is_true);
            let expected = patterns.iter().any(|pattern| {
                let pattern = Literal::new_simple_literal(*pattern).into();
                spargeo("relate", &[a, b, &pattern]) == is_true
            });
            let expected = Some(Literal::from(expected).into());
            assert_eq!(actual, expected, "{name}({a}, {b})");
        }
    }
    for (name, count) in num_true {
        assert!(count > 0, "No example for {name}");
    }
    Ok(())
}

/// `spargeo` only supports points and computes the distance on a sphere, while we use the ellipsoid
/// of WGS 84. The results of these methods differ by at most 0.6 %.
#[tokio::test]
async fn distance_of_points() -> Result<()> {
    let pairs = random_pairs(1000, |rng| {
        let x = rng.random_range(-180.0..180.0);
        let y = rng.random_range(-90.0..90.0);
        wkt(format!("POINT({x} {y})"))
    });
    let expression = "geof:distance(?a, ?b, uom:metre)".to_owned();
    let solutions = evaluate(&pairs, &[("result", expression)]).await?;
    let metre = "http://www.opengis.net/def/uom/OGC/1.0/metre";
    let metre = NamedNode::new_unchecked(metre).into();
    for ((a, b), solution) in pairs.iter().zip(&solutions) {
        let actual = to_f64(solution.get("result").context("No result")?)?;
        let expected =
            to_f64(&spargeo("distance", &[a, b, &metre]).context("No result")?)?;
        assert!(
            (actual - expected).abs() <= 0.006 * expected,
            "{a} {b}: {actual} {expected}"
        );
    }
    Ok(())
}

/// `spargeo` only supports overlays for (multi-)polygons, and its results only contain polygons.
/// According to the standard, the intersection contains all common points. Hence, polygons that touch
/// each other have a common line or point.
#[tokio::test]
async fn geometries() -> Result<()> {
    let overlays = ["intersection", "union", "difference", "symDifference"];
    let expressions = overlays.map(|name| (name, format!("geof:{name}(?a, ?b)")));
    compare_geometries(
        random_pairs(300, random_rectangle),
        &expressions,
        |name, a, b| spargeo(name, &[a, b]),
    )
    .await?;

    let functions = ["envelope", "convexHull"];
    let expressions = functions.map(|name| (name, format!("geof:{name}(?a)")));
    // The results of `spargeo` are always polygons, even if these are degenerated.
    let geometries = random_pairs(300, random_rectangle);
    compare_geometries(geometries, &expressions, |name, a, _| spargeo(name, &[a])).await
}

/// Compares geometries independent of their representation.
async fn compare_geometries(
    pairs: Vec<(Term, Term)>,
    expressions: &[(&str, String)],
    expected: impl Fn(&str, &Term, &Term) -> Option<Term>,
) -> Result<()> {
    let solutions = evaluate(&pairs, expressions).await?;
    let mut results = Vec::new();
    for ((a, b), solution) in pairs.iter().zip(&solutions) {
        for (name, _) in expressions {
            let actual = solution.get(*name).context("No result")?.clone();
            let expected = expected(name, a, b).context("No result")?;
            if *name == "intersection" && expected.to_string().contains("EMPTY") {
                assert!(
                    !actual.to_string().contains("POLYGON(("),
                    "{a} {b}: {actual}"
                );
                continue;
            }
            results.push((actual, expected));
        }
    }
    let equals = ("equals", "geof:sfEquals(?a, ?b)".to_owned());
    let solutions = evaluate(&results, &[equals]).await?;
    for ((actual, expected), solution) in results.iter().zip(&solutions) {
        let is_equal = solution.get("equals") == Some(&Literal::from(true).into());
        assert!(is_equal, "{actual} {expected}");
    }
    Ok(())
}

fn to_f64(term: &Term) -> Result<f64> {
    match term {
        Term::Literal(literal) => Ok(literal.value().parse()?),
        _ => bail!("Not a literal: {term}"),
    }
}

fn random_pairs(
    count: usize,
    mut geometry: impl FnMut(&mut StdRng) -> Term,
) -> Vec<(Term, Term)> {
    let mut rng = StdRng::seed_from_u64(0);
    (0..count)
        .map(|_| (geometry(&mut rng), geometry(&mut rng)))
        .collect()
}

/// Evaluates the expressions for all pairs of geometries (`?a` and `?b`).
async fn evaluate(
    pairs: &[(Term, Term)],
    expressions: &[(&str, String)],
) -> Result<Vec<QuerySolution>> {
    let store: Store = RdfFusionContextBuilder::default()
        .in_memory()
        .with_geosparql()
        .try_into()?;
    let values = pairs
        .iter()
        .enumerate()
        .map(|(i, (a, b))| format!("({i} {a} {b})"))
        .collect::<Vec<_>>();
    let expressions = expressions
        .iter()
        .map(|(name, expression)| format!("({expression} AS ?{name})"))
        .collect::<Vec<_>>();
    let query = format!(
        "{PREFIXES} SELECT ?i {} {{ VALUES (?i ?a ?b) {{ {} }} }} ORDER BY ?i",
        expressions.join(" "),
        values.join(" ")
    );
    let QueryResults::Solutions(solutions) = store.query(&query).await? else {
        unreachable!("SELECT query");
    };
    let solutions = solutions.try_collect::<Vec<_>>().await?;
    assert_eq!(solutions.len(), pairs.len());
    Ok(solutions)
}

/// Evaluates a function of `spargeo`.
fn spargeo(name: &str, args: &[&Term]) -> Option<Term> {
    let iri = format!("http://www.opengis.net/def/function/geosparql/{name}");
    let (_, function) = GEOSPARQL_EXTENSION_FUNCTIONS
        .iter()
        .find(|(function, _)| function.as_str() == iri)
        .context(iri)
        .unwrap();
    function(&args.iter().map(|arg| (*arg).clone()).collect::<Vec<_>>())
}

fn wkt(value: String) -> Term {
    Literal::new_typed_literal(value, NamedNode::new_unchecked(WKT_LITERAL)).into()
}

/// Creates a valid geometry on a small grid.
fn random_geometry(rng: &mut StdRng) -> Term {
    let mut range = || {
        let start = rng.random_range(0..5);
        (start, start + rng.random_range(1..4))
    };
    let ((x1, x2), (y1, y2), (x3, x4)) = (range(), range(), range());
    let polygon =
        |x1, x2| format!("(({x1} {y1},{x2} {y1},{x2} {y2},{x1} {y2},{x1} {y1}))");
    wkt(match rng.random_range(0..9) {
        0 => format!("POINT({x1} {y1})"),
        1 => format!("LINESTRING({x1} {y1},{x2} {y2})"),
        2 => format!("LINESTRING({x1} {y1},{x2} {y1},{x2} {y2})"),
        3 => format!("MULTIPOINT(({x1} {y1}),({x2} {y2}))"),
        4 => format!(
            "MULTIPOLYGON({},{})",
            polygon(x1, x2),
            polygon(x3 + 10, x4 + 10)
        ),
        5 => format!("POLYGON(({x1} {y1},{x2} {y1},{x1} {y2},{x1} {y1}))"),
        6 => "POLYGON((0 0,8 0,8 8,0 8,0 0))".to_owned(),
        _ => format!("POLYGON{}", polygon(x1, x2)),
    })
}

fn random_rectangle(rng: &mut StdRng) -> Term {
    let (x1, y1) = (rng.random_range(0..5), rng.random_range(0..5));
    let (x2, y2) = (x1 + rng.random_range(1..4), y1 + rng.random_range(1..4));
    wkt(format!(
        "POLYGON(({x1} {y1},{x2} {y1},{x2} {y2},{x1} {y2},{x1} {y1}))"
    ))
}
