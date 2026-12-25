//! Runs the [GeoSPARQL Compliance Benchmark](https://github.com/OpenLinkSoftware/GeoSPARQLBenchmark)
//! and prints the score.
//!
//! The benchmark is licensed under the GPL and thus not part of this repository. The path to a
//! checkout is given as an argument:
//!
//! `cargo run -p rdf-fusion-geosparql --example compliance_benchmark -- <path> [--verbose] [--no-query-rewriting]`
//!
//! The expected results are contradictory: r04 to r06 only expect existing triples for topological
//! properties, whereas r28 to r30 expect derived ones for the same kind of queries. The option
//! `--no-query-rewriting` disables the latter.
//!
//! As in the original benchmark, all 30 requirements have the same weight, and the score of a
//! requirement is the fraction of its queries with a correct result. Geometries are correct if
//! they are equal to the expected geometry and have the same datatype, independent of the lexical form.

use anyhow::{Context, Result, bail};
use futures::TryStreamExt;
use rdf_fusion::common::{RdfFormat, Term};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::storage::rdf_files::RdfFileScanOptions;
use rdf_fusion::store::Store;
use rdf_fusion_geosparql::GeoSparqlExt;
use rdf_fusion_geosparql::options::GeoSparqlOptions;
use rdf_fusion_geosparql::vocab::{GML_LITERAL, WKT_LITERAL};
use sparesults::{QueryResultsFormat, QueryResultsParser, SliceQueryResultsParserOutput};
use std::collections::BTreeMap;
use std::io::Cursor;
use std::path::Path;

/// The sorted bindings of a solution.
type Row = Vec<(String, Term)>;

#[tokio::main]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let Some(path) = args.first() else {
        println!(
            "Usage: compliance_benchmark <path to the benchmark> [--verbose] [--no-query-rewriting]"
        );
        return Ok(());
    };
    let is_verbose = args.iter().any(|arg| arg == "--verbose");
    let mut options = GeoSparqlOptions::default();
    options.query_rewriting = !args.iter().any(|arg| arg == "--no-query-rewriting");
    let resources = Path::new(path).join("src/main/resources");

    let store: Store = RdfFusionContextBuilder::default()
        .in_memory()
        .with_config_extension(options)
        .with_geosparql()
        .try_into()?;
    let dataset = tokio::fs::read(resources.join("gsb_dataset/dataset.rdf")).await?;
    store
        .load_from_reader(
            Cursor::new(dataset),
            RdfFileScanOptions::with_format(RdfFormat::RdfXml),
        )
        .await?;

    let mut queries = std::fs::read_dir(resources.join("gsb_queries"))?
        .map(|entry| Ok(entry?.path()))
        .collect::<Result<Vec<_>>>()?;
    queries.retain(|path| {
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        name.starts_with("query-") && name.ends_with(".rq")
    });
    queries.sort();

    // The number of correct and all queries for each requirement.
    let mut requirements = BTreeMap::<String, (u32, u32)>::new();
    let mut wkt = (0, 0);
    for path in queries {
        let name = path.file_stem().context("Invalid name")?.to_string_lossy();
        let requirement = name.split('-').nth(1).context("Invalid name")?.to_owned();
        let query = tokio::fs::read_to_string(&path).await?;
        let result = check(&store, &resources, &name, &query).await;

        let is_correct = u32::from(result.is_ok());
        let score = requirements.entry(requirement).or_default();
        *score = (score.0 + is_correct, score.1 + 1);
        if !query.contains("GML") {
            wkt = (wkt.0 + is_correct, wkt.1 + 1);
        }
        if is_verbose {
            match result {
                Ok(()) => println!("ok     {name}"),
                Err(err) => println!("FAILED {name}: {err:#}"),
            }
        }
    }

    let mut score = 0.0;
    for (requirement, (correct, total)) in &requirements {
        println!("{requirement}: {correct}/{total}");
        score += f64::from(*correct) / f64::from(*total);
    }
    let correct = requirements.values().map(|r| r.0).sum::<u32>();
    let total = requirements.values().map(|r| r.1).sum::<u32>();
    println!("Correct queries: {correct}/{total}");
    println!("Correct queries without GML: {}/{}", wkt.0, wkt.1);
    println!("Score: {:.2} %", score / requirements.len() as f64 * 100.0);
    Ok(())
}

/// Fails if the result of the query does not match one of the expected results.
async fn check(store: &Store, resources: &Path, name: &str, query: &str) -> Result<()> {
    let actual = match store.query(query).await? {
        QueryResults::Solutions(solutions) => solutions
            .try_collect::<Vec<_>>()
            .await?
            .iter()
            .map(|solution| to_row(solution.iter()))
            .collect::<Vec<_>>(),
        _ => bail!("Expected solutions"),
    };

    let answers = resources.join("gsb_answers");
    let mut paths = vec![answers.join(format!("{name}.srx"))];
    paths.extend((1..).map_while(|i| {
        let path = answers.join(format!("{name}-alternative-{i}.srx"));
        path.exists().then_some(path)
    }));
    let mut expected = Vec::new();
    for path in paths {
        let rows = parse(&tokio::fs::read_to_string(&path).await?)
            .with_context(|| format!("Cannot parse {}", path.display()))?;
        if is_equal(store, &rows, &actual).await? {
            return Ok(());
        }
        expected.push(rows);
    }
    bail!("expected {expected:?}, got {actual:?}")
}

fn parse(srx: &str) -> Result<Vec<Row>> {
    // The parser does not support CDATA sections.
    let mut parts = srx.split("<![CDATA[");
    let mut srx = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let (cdata, rest) = part.split_once("]]>").context("Invalid CDATA section")?;
        srx += &cdata.replace('&', "&amp;").replace('<', "&lt;");
        srx += rest;
    }

    let parser = QueryResultsParser::from_format(QueryResultsFormat::Xml);
    match parser.for_slice(srx.as_bytes())? {
        SliceQueryResultsParserOutput::Solutions(solutions) => solutions
            .map(|solution| Ok(to_row(solution?.iter())))
            .collect(),
        SliceQueryResultsParserOutput::Boolean(_) => bail!("Expected solutions"),
    }
}

fn to_row<'a>(
    solution: impl Iterator<Item = (&'a rdf_fusion::common::Variable, &'a Term)>,
) -> Row {
    let mut row = solution
        .map(|(variable, term)| (variable.as_str().to_owned(), term.clone()))
        .collect::<Vec<_>>();
    row.sort_by(|(lhs, _), (rhs, _)| lhs.cmp(rhs));
    row
}

/// Compares two results independent of the order of the solutions.
async fn is_equal(store: &Store, lhs: &[Row], rhs: &[Row]) -> Result<bool> {
    let mut rhs = rhs.to_vec();
    'lhs: for lhs_row in lhs {
        for idx in 0..rhs.len() {
            if is_equal_row(store, lhs_row, &rhs[idx]).await? {
                rhs.swap_remove(idx);
                continue 'lhs;
            }
        }
        return Ok(false);
    }
    Ok(rhs.is_empty())
}

async fn is_equal_row(store: &Store, lhs: &Row, rhs: &Row) -> Result<bool> {
    if lhs.len() != rhs.len() {
        return Ok(false);
    }
    for ((lhs_name, lhs), (rhs_name, rhs)) in lhs.iter().zip(rhs) {
        if lhs_name != rhs_name {
            return Ok(false);
        }
        if lhs == rhs {
            continue;
        }
        let data_type = |term: &Term| match term {
            Term::Literal(literal) => Some(literal.datatype().as_str().to_owned()),
            _ => None,
        };
        let is_geometry = data_type(lhs)
            .is_some_and(|t| [WKT_LITERAL, GML_LITERAL].contains(&t.as_str()));
        if !is_geometry || data_type(lhs) != data_type(rhs) {
            return Ok(false);
        }
        let query = format!(
            "PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
             ASK {{ FILTER(geof:sfEquals({lhs}, {rhs})) }}"
        );
        if !matches!(store.query(&query).await?, QueryResults::Boolean(true)) {
            return Ok(false);
        }
    }
    Ok(true)
}
