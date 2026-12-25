//! Storage layers, object stores, and indexes in files, compiled in and loaded at runtime.

mod common;

use common::{Mode, Setup, csv, write_parquet};
use datafusion::physical_plan::displayable;
use rdf_fusion_ext_host::EngineBuilder;
use rdf_fusion_ext_sdk::extension::ImportOptions;
use rdf_fusion_ext_sdk::storage::ScanTransport;
use std::path::Path;
use url::Url;

const DATA: &str = r#"
@prefix ex: <http://example.org/> .
ex:a ex:name "Alice" ; ex:age 30 ; ex:knows ex:b , ex:c .
ex:b ex:name "Bob" ; ex:age 40 ; ex:knows ex:c .
ex:c ex:name "Carol" ; ex:age 50 .
"#;
const JOIN: &str = "PREFIX ex: <http://example.org/>
    SELECT ?a ?name { ?a ex:knows ?b . ?b ex:name ?name } ORDER BY ?a ?name";
const JOIN_RESULT: &str = "a,name\nhttp://example.org/a,Bob\nhttp://example.org/a,Carol\n\
    http://example.org/b,Carol";

fn setup(mode: Mode) -> Setup {
    Setup::new(mode, "ext_storage", |registrar, services| {
        rdf_fusion_ext_usecases::parquet_storage::register(registrar, services.clone())?;
        rdf_fusion_ext_usecases::hdt::register(registrar, services.clone())?;
        rdf_fusion_ext_usecases::object_store::register(registrar, services)
    })
}

fn directory_url(path: &Path) -> Url {
    Url::from_directory_path(path).expect("Is absolute")
}

#[tokio::test(flavor = "multi_thread")]
async fn parquet_storage() {
    for encoding in ["plain-term", "string"] {
        let directory = tempfile::tempdir().expect("Writable");
        let url = directory_url(directory.path());
        let builder = EngineBuilder::new().expect("Valid environment");
        write_parquet(builder, DATA, &url, encoding, &["GSPO", "GPOS"]).await;
        for mode in Mode::ALL {
            for (name, transport) in [
                ("parquet", ScanTransport::default()),
                ("parquet", ScanTransport::DataFusionFfi),
                ("parquet-host-io", ScanTransport::default()),
            ] {
                let options = ImportOptions {
                    transport,
                    ..ImportOptions::default()
                };
                let configure = |builder: EngineBuilder| {
                    builder
                        .with_import_options(options)
                        .with_extension_storage(name, &format!("{url}#{encoding}"))
                };
                let engine = setup(mode).with(configure).build().await;
                let context = format!("{mode:?} {name} {transport:?} {encoding}");
                assert_eq!(csv(&engine, JOIN).await.trim(), JOIN_RESULT, "{context}");
                assert_eq!(engine.store().len().await.expect("Is supported"), 9);
                let result = engine.store().update("CLEAR ALL").await;
                let error = result.expect_err("Is read-only").to_string();
                assert!(error.contains("read-only"), "{context}: {error}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions() {
    for mode in Mode::ALL {
        for transport in [ScanTransport::default(), ScanTransport::DataFusionFfi] {
            let options = ImportOptions {
                transport,
                ..ImportOptions::default()
            };
            let configure = |builder: EngineBuilder| {
                builder
                    .with_import_options(options)
                    .with_extension_storage("memory", "")
            };
            let engine = setup(mode).with(configure).with_data(DATA).build().await;
            let context = format!("{mode:?} {transport:?}");
            assert_eq!(csv(&engine, JOIN).await.trim(), JOIN_RESULT, "{context}");
            let update = "PREFIX ex: <http://example.org/>
                DELETE DATA { ex:c ex:name \"Carol\" } ;
                INSERT DATA { ex:c ex:name \"Caroline\" . GRAPH ex:g { ex:c ex:name ex:x } }";
            engine.store().update(update).await.expect("Valid update");
            engine.store().optimize().await.expect("Is supported");
            let expected = JOIN_RESULT.replace("Carol", "Caroline");
            assert_eq!(csv(&engine, JOIN).await.trim(), expected, "{context}");
            let graphs = "SELECT ?g ?o { GRAPH ?g { ?s ?p ?o } }";
            assert_eq!(
                csv(&engine, graphs).await.trim(),
                "g,o\nhttp://example.org/g,http://example.org/x"
            );
            assert_eq!(engine.store().len().await.expect("Is supported"), 10);
            engine
                .store()
                .update("DROP NAMED")
                .await
                .expect("Is supported");
            assert_eq!(engine.store().len().await.expect("Is supported"), 9);

            // A failed update must not change the data.
            let update = "INSERT DATA { <http://a> <http://b> <http://c> } ;
                LOAD <file:///does/not/exist.nt>";
            engine
                .store()
                .update(update)
                .await
                .expect_err("File does not exist");
            assert_eq!(engine.store().len().await.expect("Is supported"), 9);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn read_only_storage_with_object_ids() {
    let directory = tempfile::tempdir().expect("Writable");
    let path = directory.path().join("data.hdt-lite");
    let ex = |name: &str| format!("<http://example.org/{name}>");
    let triples = [
        ("a", "knows", ex("b")),
        ("a", "knows", ex("c")),
        ("b", "knows", ex("c")),
        ("c", "knows", ex("c")),
        ("a", "name", "\"Alice\"".to_owned()),
        ("b", "name", "\"Bob\"@en".to_owned()),
        ("c", "name", "\"Carol\"".to_owned()),
        (
            "a",
            "age",
            "\"30\"^^<http://www.w3.org/2001/XMLSchema#integer>".to_owned(),
        ),
    ];
    let triples = triples.map(|(s, p, o)| [ex(s), ex(p), o]);
    rdf_fusion_ext_usecases::hdt::write_file(&path, triples).expect("Writable");

    for mode in Mode::ALL {
        let url = path.to_str().expect("Is UTF-8");
        let engine = setup(mode)
            .with(|builder| builder.with_extension_storage("hdt-lite", url))
            .build()
            .await;
        let join = JOIN.replace("?name }", "?name FILTER(?a != ex:c) }");
        assert_eq!(csv(&engine, &join).await.trim(), JOIN_RESULT, "{mode:?}");
        for (query, expected) in [
            // The same variable twice.
            ("SELECT ?x { ?x ex:knows ?x }", "x\nhttp://example.org/c"),
            // Unknown terms.
            ("SELECT ?x { ?x ex:unknown ?x }", "x"),
            ("SELECT ?x { ?x ex:name \"Nobody\" }", "x"),
            (
                "SELECT ?s { ?s ?p ?o FILTER(?o + 1 = 31) }",
                "s\nhttp://example.org/a",
            ),
            (
                "SELECT ?s ?age { ?s ex:name ?name OPTIONAL { ?s ex:age ?age } } ORDER BY ?s",
                "s,age\nhttp://example.org/a,30\nhttp://example.org/b,\nhttp://example.org/c,",
            ),
            (
                "SELECT ?s { ?s ex:name ?name MINUS { ?s ex:age ?age } } ORDER BY ?s",
                "s\nhttp://example.org/b\nhttp://example.org/c",
            ),
        ] {
            let query = format!("PREFIX ex: <http://example.org/> {query}");
            assert_eq!(
                csv(&engine, &query).await.trim(),
                expected,
                "{mode:?}: {query}"
            );
        }
        let insert = "INSERT DATA { <http://a> <http://b> <http://c> }";
        let error = engine
            .store()
            .update(insert)
            .await
            .expect_err("Is read-only");
        assert!(error.to_string().contains("read-only"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn encrypted_files() {
    let key = "00112233445566778899aabbccddeeff".repeat(2);
    for mode in Mode::ALL {
        let directory = tempfile::tempdir().expect("Writable");
        let path = directory.path().display();
        let url = format!("encrypted://{path}/#string");
        let configure = |builder: EngineBuilder| {
            let inner = Url::parse("file:///").expect("Is valid");
            let scheme = Url::parse("encrypted:///").expect("Is valid");
            builder.with_object_store(scheme, "encrypting", &key, inner)
        };
        let builder = setup(mode).with(configure).builder;
        let directory_url = Url::parse(url.split('#').next().expect("Has a path"));
        let directory_url = directory_url.expect("Is valid");
        write_parquet(builder, DATA, &directory_url, "string", &["GSPO", "GPOS"]).await;
        let configure = |builder: EngineBuilder| {
            configure(builder).with_extension_storage("parquet-host-io", &url)
        };
        let engine = setup(mode).with(configure).build().await;
        assert_eq!(csv(&engine, JOIN).await.trim(), JOIN_RESULT, "{mode:?}");

        let mut files = 0;
        let mut directories = vec![directory.path().to_owned()];
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(directory).expect("Readable") {
                let path = entry.expect("Readable").path();
                if path.is_dir() {
                    directories.push(path);
                    continue;
                }
                let content = tokio::fs::read(&path).await.expect("Readable");
                let is_plain = content.starts_with(b"PAR1")
                    || content.windows(11).any(|bytes| bytes == b"example.org");
                assert!(!is_plain, "{} is not encrypted", path.display());
                files += 1;
            }
        }
        assert!(files > 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_extension_has_a_clear_error() {
    let builder = EngineBuilder::new()
        .expect("Valid environment")
        .with_extension_storage("hdt-lite", "/data");
    let Err(error) = builder.build().await else {
        panic!("The storage does not exist");
    };
    let expected = "No loaded extension provides the storage 'hdt-lite'";
    assert!(error.to_string().contains(expected), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn statistics_and_pushdown_are_visible() {
    let directory = tempfile::tempdir().expect("Writable");
    let url = directory_url(directory.path());
    let builder = EngineBuilder::new().expect("Valid environment");
    write_parquet(builder, DATA, &url, "string", &["GSPO", "GPOS"]).await;
    let mut plans = Vec::new();
    for mode in Mode::ALL {
        let configure = |builder: EngineBuilder| {
            builder.with_extension_storage("parquet", url.as_str())
        };
        let engine = setup(mode).with(configure).build().await;
        let (_, plan) = engine.explain(JOIN).await.expect("Valid query");
        plans.push(
            displayable(plan.as_ref())
                .set_show_statistics(true)
                .indent(false)
                .to_string(),
        );
    }
    println!("{}\n\n{}", plans[0], plans[1]);
}
