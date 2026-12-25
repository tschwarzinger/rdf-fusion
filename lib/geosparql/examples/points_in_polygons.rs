//! This example shows how to use GeoSPARQL with RDF Fusion.
//!
//! Run it with `cargo run -p rdf-fusion-geosparql --example points_in_polygons`.

use datafusion::physical_plan::displayable;
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::{QueryResults, QueryResultsFormat};
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion::store::Store;
use rdf_fusion_geosparql::GeoSparqlExt;

const PREFIXES: &str = "
    PREFIX ex: <http://example.com/>
    PREFIX geo: <http://www.opengis.net/ont/geosparql#>
    PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
    PREFIX uom: <http://www.opengis.net/def/uom/OGC/1.0/>
";

// The default CRS is CRS84, i.e., the longitude comes first.
const DATA: &str = r#"
    INSERT DATA {
        ex:vienna a ex:City ; geo:hasGeometry [ geo:asWKT "POINT(16.37 48.21)"^^geo:wktLiteral ] .
        ex:graz a ex:City ; geo:hasGeometry [ geo:asWKT "POINT(15.44 47.07)"^^geo:wktLiteral ] .
        ex:bratislava a ex:City ; geo:hasGeometry [ geo:asWKT "POINT(17.11 48.14)"^^geo:wktLiteral ] .
        ex:north a ex:Region ; geo:hasGeometry [
            geo:asWKT "POLYGON((13 47.8, 17 47.8, 17 49, 13 49, 13 47.8))"^^geo:wktLiteral
        ] .
        ex:south a ex:Region ; geo:hasGeometry [
            geo:asWKT "POLYGON((13 46, 17 46, 17 47.8, 13 47.8, 13 46))"^^geo:wktLiteral
        ] .
    }
"#;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Register the geometry literals, the functions, and the spatial joins.
    let store: Store = RdfFusionContextBuilder::default()
        .in_memory()
        .with_geosparql()
        .try_into()?;
    store.update(&format!("{PREFIXES} {DATA}")).await?;

    // Computes a single value. Units are mandatory, as distances in degrees are not metres.
    let query = "
        SELECT (geof:distance(?wktA, ?wktB, uom:metre) / 1000 AS ?km) {
            ex:vienna geo:hasGeometry/geo:asWKT ?wktA .
            ex:graz geo:hasGeometry/geo:asWKT ?wktB .
        }
    ";
    run(&store, "Distance", query, false).await?;

    // The cities and regions are only connected by the filter. Hence, a spatial join is used.
    let query = "
        SELECT ?city ?region {
            ?city a ex:City ; geo:hasGeometry/geo:asWKT ?cityWkt .
            ?region a ex:Region ; geo:hasGeometry/geo:asWKT ?regionWkt .
            FILTER(geof:sfWithin(?cityWkt, ?regionWkt))
        }
    ";
    run(&store, "Cities in regions", query, true).await?;

    let query = "
        SELECT ?a ?b {
            ?a a ex:City ; geo:hasGeometry/geo:asWKT ?wktA .
            ?b a ex:City ; geo:hasGeometry/geo:asWKT ?wktB .
            FILTER(geof:distance(?wktA, ?wktB, uom:metre) < 100000 && STR(?a) < STR(?b))
        }
    ";
    run(&store, "Cities within 100 km", query, true).await
}

async fn run(
    store: &Store,
    title: &str,
    query: &str,
    expect_join: bool,
) -> anyhow::Result<()> {
    let (results, explanation) = store
        .explain_query_opt(&format!("{PREFIXES} {query}"), QueryOptions::default())
        .await?;
    let mut csv = Vec::new();
    match results {
        QueryResults::Solutions(_) => {
            results.write(&mut csv, QueryResultsFormat::Csv).await?
        }
        _ => anyhow::bail!("Expected solutions"),
    };
    println!("# {title}\n{}", String::from_utf8(csv)?);

    let plan = displayable(explanation.execution_plan.as_ref())
        .indent(false)
        .to_string();
    let join = plan.lines().find(|line| line.contains("SpatialJoinExec"));
    anyhow::ensure!(join.is_some() == expect_join, "Unexpected plan:\n{plan}");
    if let Some(join) = join {
        println!("Plan: {}\n", join.trim());
    }
    Ok(())
}
