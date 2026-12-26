//! Each use case compiled in and loaded at runtime.

use crate::bsbm::drain;
use crate::{Mode, add, build, median};
use datafusion::common::instant::Instant;
use rdf_fusion::common::RdfFormat;
use rdf_fusion_ext_host::{Engine, EngineBuilder};
use rdf_fusion_ext_sdk::extension::ImportOptions;
use rdf_fusion_ext_sdk::rules::PhysicalRuleMode;
use rdf_fusion_storage::rdf_files::RdfFileScanOptions;
use std::fmt::Write;

type Setup = fn(EngineBuilder, Mode) -> EngineBuilder;

const PREFIX: &str = "PREFIX ex: <http://example.org/>
    PREFIX ext: <http://example.org/ext/>
    PREFIX geo: <http://www.opengis.net/ont/geosparql#> ";

/// Contains names, ages, points, and relationships of `len` persons.
fn data(len: usize) -> String {
    let mut data = String::from(
        "@prefix ex: <http://example.org/> .
        @prefix geo: <http://www.opengis.net/ont/geosparql#> .\n",
    );
    for i in 0..len {
        let _ = writeln!(
            data,
            "ex:p{i} ex:name \"Person {i} of group g{}\" ; ex:years {} ; ex:knows ex:p{} , ex:p{} ;
             ex:at \"POINT({} {})\"^^geo:wktLiteral .",
            i % 97,
            i % 80,
            (i * 7 + 1) % len,
            (i * 13 + 5) % len,
            i % 1000,
            i / 1000,
        );
    }
    data
}

struct UseCase {
    name: &'static str,
    setup: Setup,
    query: &'static str,
}

fn physical_rule(
    builder: EngineBuilder,
    physical_rules: PhysicalRuleMode,
) -> EngineBuilder {
    builder.with_import_options(ImportOptions {
        physical_rules,
        ..ImportOptions::default()
    })
}

const SHORT: &str = "SELECT ?n { ex:p1 ex:knows ?x . ?x ex:name ?n }";
const JOIN: &str = "SELECT ?x ?n { ?x ex:years 7 ; ex:knows ?y . ?y ex:name ?n }";

const USE_CASES: &[UseCase] = &[
    UseCase {
        name: "function (similarity on 20k rows)",
        setup: |builder, mode| add(builder, mode, "functions"),
        query: "SELECT ?x { ?x ex:name ?n FILTER(ext:similarity(?n, \"Person 77\") > 0.9) }",
    },
    UseCase {
        name: "aggregate (median, one group)",
        setup: |builder, mode| add(builder, mode, "functions"),
        query: "SELECT (ext:median(?y) AS ?m) { ?x ex:years ?y }",
    },
    UseCase {
        name: "aggregate (median, 20k groups)",
        setup: |builder, mode| add(builder, mode, "functions"),
        query: "SELECT ?x (ext:median(?y) AS ?m) { ?x ex:years ?y } GROUP BY ?x",
    },
    UseCase {
        name: "datatype (distance on 20k rows)",
        setup: |builder, mode| add(builder, mode, "functions"),
        query: "SELECT ?x { ?x ex:at ?p
            FILTER(ext:distance(?p, \"POINT(5 5)\"^^geo:wktLiteral) < 3.0) }",
    },
    UseCase {
        name: "geometry index",
        setup: |builder, mode| {
            add(add(builder, mode, "functions"), mode, "indexes")
                .with_index("geometry-index", "http://example.org/at")
        },
        query: "SELECT ?x { ?x ex:at ?p
            FILTER(ext:distance(?p, \"POINT(5 5)\"^^geo:wktLiteral) < 3.0) }",
    },
    UseCase {
        name: "property table (all rows)",
        setup: |builder, mode| {
            add(builder, mode, "indexes").with_index(
                "property-table",
                "http://example.org/name http://example.org/years",
            )
        },
        query: "SELECT ?x ?n ?y { ?x ex:name ?n ; ex:years ?y }",
    },
    UseCase {
        name: "property table (lookup)",
        setup: |builder, mode| {
            add(builder, mode, "indexes").with_index(
                "property-table",
                "http://example.org/name http://example.org/years",
            )
        },
        query: "SELECT ?n ?y { ex:p1 ex:knows ?x . ?x ex:name ?n ; ex:years ?y }",
    },
    UseCase {
        name: "k nearest neighbours",
        setup: |builder, mode| {
            add(builder, mode, "indexes")
                .with_index("geometry-index", "http://example.org/at")
        },
        query: "SELECT ?x { ?x ext:nearest \"5 5 10\" }",
    },
    UseCase {
        name: "full-text search",
        setup: |builder, mode| {
            add(builder, mode, "indexes")
                .with_index("text-index", "http://example.org/name")
        },
        query: "SELECT ?x { ?x ext:search \"group g42\" }",
    },
    UseCase {
        name: "view (rewrite of the BGP)",
        setup: |builder, mode| {
            add(builder, mode, "indexes").with_index(
                "path-view",
                "http://example.org/knows http://example.org/name",
            )
        },
        query: "SELECT ?x ?n { ?x ex:years 7 ; ex:knows ?y . ?y ex:name ?n }",
    },
    UseCase {
        name: "view (does not match)",
        setup: |builder, mode| {
            add(builder, mode, "indexes").with_index(
                "path-view",
                "http://example.org/knows http://example.org/name",
            )
        },
        query: "SELECT ?y { ex:p1 ex:knows ?x . ?x ex:years ?y }",
    },
    UseCase {
        name: "physical rule, protobuf (short query)",
        setup: |builder, mode| {
            add(
                physical_rule(builder, PhysicalRuleMode::Protobuf),
                mode,
                "planning",
            )
        },
        query: SHORT,
    },
    UseCase {
        name: "physical rule, opaque (short query)",
        setup: |builder, mode| {
            add(
                physical_rule(builder, PhysicalRuleMode::Opaque),
                mode,
                "planning",
            )
        },
        query: SHORT,
    },
    UseCase {
        name: "physical rule, protobuf (join)",
        setup: |builder, mode| {
            add(
                physical_rule(builder, PhysicalRuleMode::Protobuf),
                mode,
                "planning",
            )
        },
        query: JOIN,
    },
    UseCase {
        name: "physical rule, opaque (join)",
        setup: |builder, mode| {
            add(
                physical_rule(builder, PhysicalRuleMode::Opaque),
                mode,
                "planning",
            )
        },
        query: JOIN,
    },
    UseCase {
        name: "physical planner (short query)",
        setup: |builder, mode| add(builder, mode, "planner"),
        query: SHORT,
    },
    UseCase {
        name: "physical planner (fallback)",
        setup: |builder, mode| add(builder, mode, "planner"),
        query: "SELECT ?n { ex:p1 ex:knows ?x . ?x ex:name ?n FILTER(?n != \"a\") }",
    },
    UseCase {
        name: "storage (short query)",
        setup: |builder, mode| {
            add(builder, mode, "storage").with_extension_storage("memory", "")
        },
        query: SHORT,
    },
    UseCase {
        name: "storage (join)",
        setup: |builder, mode| {
            add(builder, mode, "storage").with_extension_storage("memory", "")
        },
        query: JOIN,
    },
];

async fn load(engine: &Engine, data: &str) -> anyhow::Result<()> {
    let options = RdfFileScanOptions::with_format(RdfFormat::Turtle);
    let reader = std::io::Cursor::new(data.to_owned());
    engine.store().load_from_reader(reader, options).await?;
    Ok(())
}

pub async fn run(filter: &str) -> anyhow::Result<()> {
    let data = data(20_000);
    let plain = build(EngineBuilder::new()?).await?;
    load(&plain, &data).await?;

    println!(
        "| Use case | Without [ms] | Compiled in [ms] | At runtime [ms] | Overhead |"
    );
    println!("| --- | --: | --: | --: | --: |");
    for UseCase { name, setup, query } in USE_CASES {
        if !name.contains(filter) {
            continue;
        }
        let query = format!("{PREFIX} {query}");
        let mut engines = Vec::new();
        for mode in [Mode::Static, Mode::Dynamic] {
            let engine = build(setup(EngineBuilder::new()?, mode)).await?;
            load(&engine, &data).await?;
            engines.push(engine);
        }
        let mut times = [Vec::new(), Vec::new(), Vec::new()];
        let started = Instant::now();
        for repetition in 0..45 {
            if repetition >= 11 && started.elapsed().as_secs() >= 5 {
                break;
            }
            for offset in 0..3 {
                // Each variant runs at each position.
                let idx = (offset + repetition) % 3;
                let engine = [&engines[0], &engines[1], &plain][idx];
                let started = Instant::now();
                // Without the extension, some queries are invalid or return nothing.
                let rows = match engine.query(&query).await {
                    Ok(results) => drain(results).await?,
                    Err(_) if idx == 2 => 0,
                    Err(error) => return Err(error),
                };
                if repetition >= 5 && (idx < 2 || rows > 0) {
                    times[idx].push(started.elapsed().as_secs_f64() * 1000.0);
                }
            }
        }
        let [compiled, dynamic] = [0, 1].map(|idx| median(&mut times[idx]).0);
        let without = match times[2].is_empty() {
            true => "-".to_owned(),
            false => format!("{:.2}", median(&mut times[2]).0),
        };
        println!(
            "| {name} | {without} | {compiled:.2} | {dynamic:.2} | {:+.2} ms ({:+.0}%) |",
            dynamic - compiled,
            (dynamic / compiled - 1.0) * 100.0
        );
    }
    if filter.is_empty() {
        transactions(&data).await?;
    }
    Ok(())
}

/// The cost of loading data with a storage, indexes, and validators.
async fn transactions(data: &str) -> anyhow::Result<()> {
    println!("\n| Transaction | Compiled in [ms] | At runtime [ms] |");
    println!("| --- | --: | --: |");
    let cases: [(&str, Setup); 4] = [
        ("storage", |builder, mode| {
            add(builder, mode, "storage").with_extension_storage("memory", "")
        }),
        ("property table", |builder, mode| {
            add(builder, mode, "indexes").with_index(
                "property-table",
                "http://example.org/name http://example.org/years",
            )
        }),
        ("view (rebuild)", |builder, mode| {
            add(builder, mode, "indexes").with_index(
                "path-view",
                "http://example.org/knows http://example.org/name",
            )
        }),
        ("validator", |builder, mode| add(builder, mode, "validator")),
    ];
    let insert =
        "INSERT DATA { <http://example.org/new> <http://example.org/name> \"new\" }";
    for (name, setup) in cases {
        let mut loads = Vec::new();
        let mut inserts = Vec::new();
        for mode in [Mode::Static, Mode::Dynamic] {
            let mut times = Vec::new();
            let mut engine = None;
            for _ in 0..3 {
                let new = build(setup(EngineBuilder::new()?, mode)).await?;
                let started = Instant::now();
                load(&new, data).await?;
                times.push(started.elapsed().as_secs_f64() * 1000.0);
                engine = Some(new);
            }
            loads.push(median(&mut times).0);
            let mut times = Vec::new();
            for _ in 0..15 {
                let started = Instant::now();
                engine
                    .as_ref()
                    .expect("Is set")
                    .store()
                    .update(insert)
                    .await?;
                times.push(started.elapsed().as_secs_f64() * 1000.0);
            }
            inserts.push(median(&mut times).0);
        }
        println!(
            "| {name}: load 120k quads | {:.1} | {:.1} |",
            loads[0], loads[1]
        );
        println!(
            "| {name}: insert one quad | {:.2} | {:.2} |",
            inserts[0], inserts[1]
        );
    }
    Ok(())
}
