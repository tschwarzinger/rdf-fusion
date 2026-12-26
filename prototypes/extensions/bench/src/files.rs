//! Use cases that need files: object stores, indexes in Parquet files, and query languages.

use crate::bsbm::drain;
use crate::{Mode, add, build, median};
use datafusion::common::instant::Instant;
use rdf_fusion::common::{GraphName, RdfInput};
use rdf_fusion_ext_host::{Engine, EngineBuilder};
use rdf_fusion_ext_usecases::ngram;
use rdf_fusion_storage_parquet::RdfParquetLoader;
use std::fmt::Write;
use std::path::{Path, PathBuf};
use url::Url;

const ROWS: usize = 200_000;
const SCAN: &str = "SELECT (COUNT(?n) AS ?c) { ?x <http://example.org/name> ?n }";
const SHORT: &str = "SELECT ?n { <http://example.org/s77> <http://example.org/name> ?n }";
const CONTAINS: &str = "SELECT ?x { ?x <http://example.org/name> ?n
    FILTER(CONTAINS(?n, \"needle\")) }";

fn encrypted(builder: EngineBuilder) -> EngineBuilder {
    let key = "00112233445566778899aabbccddeeff".repeat(2);
    let inner = Url::parse("file:///").expect("Is valid");
    let scheme = Url::parse("encrypted:///").expect("Is valid");
    builder.with_object_store(scheme, "encrypting", &key, inner)
}

async fn write(builder: EngineBuilder, input: &Path, url: &Url) -> anyhow::Result<()> {
    let engine = build(builder).await?;
    let context = engine.store().context();
    let loader = RdfParquetLoader::try_new(
        context.session_context().clone(),
        context.create_view(),
        "string"
            .parse()
            .map_err(|_| anyhow::anyhow!("Invalid encoding"))?,
        vec!["GSPO".parse()?],
    )?;
    let input = Url::from_file_path(input).map_err(|()| anyhow::anyhow!("Path"))?;
    let input = RdfInput::try_new(input, GraphName::DefaultGraph)?;
    loader.load(input, url.clone()).await?;
    Ok(())
}

async fn compare(
    name: &str,
    query: &str,
    setup: impl Fn(EngineBuilder, Mode) -> EngineBuilder,
) -> anyhow::Result<()> {
    let mut engines: Vec<Engine> = Vec::new();
    for mode in [Mode::Static, Mode::Dynamic] {
        let builder = add(EngineBuilder::new()?, mode, "storage");
        engines.push(build(setup(builder, mode)).await?);
    }
    let mut times = [Vec::new(), Vec::new()];
    for repetition in 0..45 {
        for offset in 0..2 {
            let idx = (offset + repetition) % 2;
            let started = Instant::now();
            let rows = drain(engines[idx].query(query).await?).await?;
            anyhow::ensure!(rows == 1, "{name}: {rows} rows");
            if repetition >= 5 {
                times[idx].push(started.elapsed().as_secs_f64() * 1000.0);
            }
        }
    }
    let [compiled, dynamic] = times.each_mut().map(|times| median(times).0);
    println!(
        "| {name} | {compiled:.2} | {dynamic:.2} | {:+.2} ms ({:+.0}%) |",
        dynamic - compiled,
        (dynamic / compiled - 1.0) * 100.0
    );
    Ok(())
}

/// Adds the index to the file and updates its size in the description of the dataset.
fn embed_index(dataset: &Path, table: &Path) -> anyhow::Result<()> {
    let files = std::fs::read_dir(table)?.collect::<Result<Vec<_>, _>>()?;
    let file: PathBuf = files[0].path();
    let new = file.with_extension("tmp");
    ngram::write_index(&file, &new)?;
    let description = dataset.join("dataset.ttl");
    let mut content = String::new();
    std::io::Read::read_to_string(&mut std::fs::File::open(&description)?, &mut content)?;
    let [old_size, new_size] = [&file, &new].map(std::fs::metadata);
    let (old_size, new_size) = (old_size?.len(), new_size?.len());
    println!(
        "Rewriting the file with the index changes its size from {old_size} to {new_size} bytes.\n"
    );
    let content = content.replace(&old_size.to_string(), &new_size.to_string());
    std::fs::write(description, content)?;
    std::fs::rename(new, file)?;
    Ok(())
}

pub async fn run() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let input = directory.path().join("input.ttl");
    let mut data = String::new();
    for row in 0..ROWS {
        let name = if row == ROWS / 2 { "needle" } else { "hay" };
        writeln!(
            data,
            "<http://example.org/s{row}> <http://example.org/name> \"{name} {row}\" ."
        )?;
    }
    std::fs::write(&input, data)?;
    let mut urls = Vec::new();
    for (name, scheme) in [("plain", "file"), ("secret", "encrypted")] {
        let path = directory.path().join(name);
        std::fs::create_dir(&path)?;
        let url = Url::parse(&format!("{scheme}://{}/", path.display()))?;
        let mut builder = encrypted(add(EngineBuilder::new()?, Mode::Static, "storage"));
        let parquet = &mut builder.config_mut().options_mut().execution.parquet;
        parquet.max_row_group_size = 8192;
        write(builder, &input, &url).await?;
        urls.push(url);
    }
    let plain = format!("{}#string", urls[0]);
    let secret = format!("{}#string", urls[1]);

    println!("| Use case | Compiled in [ms] | At runtime [ms] | Overhead |");
    println!("| --- | --: | --: | --: |");
    for (kind, query) in [("short", SHORT), ("scan", SCAN)] {
        let name = format!("own I/O of the storage ({kind})");
        compare(&name, query, |builder, _| {
            builder.with_extension_storage("parquet", &plain)
        })
        .await?;
        let name = format!("I/O via the host ({kind})");
        compare(&name, query, |builder, _| {
            builder.with_extension_storage("parquet-host-io", &plain)
        })
        .await?;
        let name = format!("encrypting object store ({kind})");
        compare(&name, query, |builder, _| {
            encrypted(builder).with_extension_storage("parquet-host-io", &secret)
        })
        .await?;
    }

    let dataset = directory.path().join("plain");
    let table = std::fs::read_dir(&dataset)?
        .filter_map(|entry| Some(entry.ok()?.path()))
        .find(|path| path.is_dir())
        .ok_or_else(|| anyhow::anyhow!("Has no quad table"))?;
    // SAFETY: No engine exists at the moment, so no other thread reads the variable.
    unsafe { std::env::set_var(ngram::DIRECTORY_VARIABLE, &table) };
    compare("CONTAINS without an index", CONTAINS, |builder, _| {
        builder.with_extension_storage("parquet", &plain)
    })
    .await?;
    println!();
    embed_index(&dataset, &table)?;
    println!("| Use case | Compiled in [ms] | At runtime [ms] | Overhead |");
    println!("| --- | --: | --: | --: |");
    compare("CONTAINS with an index", CONTAINS, |builder, _| {
        builder.with_extension_storage("parquet", &plain)
    })
    .await?;

    println!();
    for mode in [Mode::Static, Mode::Dynamic] {
        let engine = build(add(EngineBuilder::new()?, mode, "planning")).await?;
        let query =
            "MATCH (a:Person)-[:knows]->(b) WHERE b.age > 45 RETURN a.name, b.name";
        let mut times = Vec::new();
        for _ in 0..1000 {
            let started = Instant::now();
            engine.translate("cypher", query)?;
            times.push(started.elapsed().as_secs_f64() * 1e6);
        }
        println!(
            "{mode:?}: translating Cypher takes {:.1} us",
            median(&mut times).0
        );
    }
    Ok(())
}
