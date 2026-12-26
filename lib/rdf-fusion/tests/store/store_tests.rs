#![cfg(test)]
#![allow(clippy::panic_in_result_fn)]

use crate::common::StoreTestContext;
use crate::store::create_store_for_result;
use datafusion::prelude::SessionConfig;
use deltalake::arrow::util::pretty::pretty_format_batches;
use futures::StreamExt;
use insta::assert_snapshot;
use rdf_fusion::common::vocab::{rdf, xsd};
use rdf_fusion::common::{GraphNameRef, LiteralRef, NamedNodeRef, QuadRef};
use rdf_fusion::error::LoaderError;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::storage::delta::DeltaQuadsStorage;
use rdf_fusion::store::{RdfDumpOptions, Store};
use rdf_fusion_common::config::RdfFusionOptions;
use rdf_fusion_common::{
    BlankNode, GraphName, NamedNode, Quad, RdfDumpFormat, RdfFormat,
};
use rdf_fusion_encoding::{EncodingName, QuadStorageEncodingName};
use rdf_fusion_execution::RdfFusionContextBuilder;
use rdf_fusion_execution::sparql::{OptimizationLevel, QueryOptions};
use rdf_fusion_storage::rdf_files::RdfFileScanOptions;
use std::error::Error;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::Arc;
use tokio::fs::File;

const NUMBER_OF_TRIPLES: usize = 8;

fn quads(graph_name: impl Into<GraphNameRef<'static>>) -> Vec<QuadRef<'static>> {
    let graph_name = graph_name.into();
    let paris = NamedNodeRef::new_unchecked("http://www.wikidata.org/entity/Q90");
    let france = NamedNodeRef::new_unchecked("http://www.wikidata.org/entity/Q142");
    let city = NamedNodeRef::new_unchecked("http://schema.org/City");
    let name = NamedNodeRef::new_unchecked("http://schema.org/name");
    let country = NamedNodeRef::new_unchecked("http://schema.org/country");
    let population = NamedNodeRef::new_unchecked("http://schema.org/population");
    let start_date = NamedNodeRef::new_unchecked("http://schema.org/startDate");
    let url = NamedNodeRef::new_unchecked("http://schema.org/url");
    let postal_code = NamedNodeRef::new_unchecked("http://schema.org/postalCode");
    vec![
        QuadRef::new(paris, rdf::TYPE, city, graph_name),
        QuadRef::new(
            paris,
            name,
            LiteralRef::new_language_tagged_literal_unchecked("Paris", "fr"),
            graph_name,
        ),
        QuadRef::new(
            paris,
            name,
            LiteralRef::new_language_tagged_literal_unchecked(
                "la ville lumi\u{E8}re",
                "fr",
            ),
            graph_name,
        ),
        QuadRef::new(paris, country, france, graph_name),
        QuadRef::new(
            paris,
            population,
            LiteralRef::new_typed_literal("2000000", xsd::INTEGER),
            graph_name,
        ),
        QuadRef::new(
            paris,
            start_date,
            LiteralRef::new_typed_literal("-300", xsd::G_YEAR),
            graph_name,
        ),
        QuadRef::new(
            paris,
            url,
            LiteralRef::new_typed_literal("https://www.paris.fr/", xsd::ANY_URI),
            graph_name,
        ),
        QuadRef::new(
            paris,
            postal_code,
            LiteralRef::new_simple_literal("75001"),
            graph_name,
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_load_graph() -> Result<(), Box<dyn Error>> {
    let ctx = StoreTestContext::new_in_memory();
    ctx.load_ttl("../../examples/data/paris.ttl").await;
    for q in quads(GraphNameRef::DefaultGraph) {
        assert!(ctx.store.contains(q).await?);
    }
    ctx.store.validate().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_load_dataset() -> Result<(), Box<dyn Error>> {
    let store = Store::new_in_memory();
    store
        .load_from_reader(
            File::open("../../examples/data/paris-graph.trig")
                .await
                .unwrap(),
            RdfFileScanOptions::with_format(RdfFormat::TriG),
        )
        .await?;
    for q in quads(NamedNodeRef::new_unchecked(
        "http://www.wikidata.org/wiki/Special:EntityData/Q90",
    )) {
        assert!(store.contains(q).await?);
    }
    store.validate().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_load_graph_generates_new_blank_nodes() -> Result<(), Box<dyn Error>> {
    let store = Store::new_in_memory();
    for _ in 0..2 {
        store
            .load_from_reader(
                "_:a <http://example.com/p> <http://example.com/p> .".as_bytes(),
                RdfFileScanOptions::with_format(RdfFormat::NTriples),
            )
            .await?;
    }
    assert_eq!(store.len().await?, 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_dump_graph_and_then_query_dump() -> Result<(), Box<dyn Error>> {
    let store = Store::new_in_memory();
    for q in quads(GraphNameRef::DefaultGraph) {
        store.insert(q).await?;
    }

    store
        .dump(
            "memory:///test.parquet".to_owned(),
            RdfDumpFormat::Parquet,
            RdfDumpOptions::default(),
        )
        .await?;

    let store = create_store_for_result(
        store.context().session_context().runtime_env(),
        "memory:///test.parquet",
        QuadStorageEncodingName::PlainTerm,
    )
    .await;
    assert_eq!(store.len().await?, NUMBER_OF_TRIPLES);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_dump_named_graph() -> Result<(), Box<dyn Error>> {
    let store = Store::new_in_memory();
    for q in quads(NamedNodeRef::new_unchecked("http://example.com/g1")) {
        store.insert(q).await?;
    }

    store
        .dump(
            "memory:///test_named_dump/data.parquet".to_owned(),
            RdfDumpFormat::Parquet,
            RdfDumpOptions::default().with_graph(Some(
                NamedNode::new_unchecked("http://example.com/g1".to_string()).into(),
            )),
        )
        .await?;

    let store = create_store_for_result(
        store.context().session_context().runtime_env(),
        "memory:///test_named_dump/data.parquet",
        QuadStorageEncodingName::PlainTerm,
    )
    .await;
    assert_eq!(store.len().await?, NUMBER_OF_TRIPLES);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_dump_graph_with_no_quad_in_graph() -> Result<(), Box<dyn Error>> {
    let store = Store::new_in_memory();
    for q in quads(NamedNodeRef::new_unchecked("http://example.com/g1")) {
        store.insert(q).await?;
        store.insert(q).await?;
    }

    store
        .dump(
            "memory:///test_empty_dump/data.parquet".to_owned(),
            RdfDumpFormat::Parquet,
            RdfDumpOptions::default().with_graph(Some(GraphName::DefaultGraph)),
        )
        .await?;

    let store = create_store_for_result(
        store.context().session_context().runtime_env(),
        "memory:///test_empty_dump/data.parquet",
        QuadStorageEncodingName::PlainTerm,
    )
    .await;
    assert_eq!(store.len().await?, 0);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_query_empty_store() -> Result<(), Box<dyn Error>> {
    let ctx = StoreTestContext::new_in_memory();
    ctx.assert_solution_count("SELECT ?s WHERE { ?s ?p ?o }", 0)
        .await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_construct_with_duplicate_triples() -> Result<(), Box<dyn Error>> {
    let store = Store::new_in_memory();

    let quads = (0..5000).map(|_| {
        Quad::new(
            BlankNode::default(),
            NamedNode::new("http://example.com/iri#x").expect("IRI should be valid"),
            NamedNode::new("http://example.com/iri#y").expect("IRI should be valid"),
            GraphName::DefaultGraph,
        )
    });

    store.extend(quads).await?;
    let QueryResults::Graph(mut result) = store
        .query(
            r#"
                PREFIX : <http://example.com/iri#>
                CONSTRUCT {
                    :a :b :c
                }
                WHERE {
                    ?x ?y ?z
                }"#,
        )
        .await?
    else {
        panic!("Wrong query result failed");
    };

    let mut res = Vec::new();
    while let Some(quad) = result.next().await {
        res.push(quad);
    }
    assert_eq!(res.len(), 1);

    Ok(())
}

#[tokio::test]
async fn query_with_string_encoding_option() -> Result<(), Box<dyn Error>> {
    let ctx = StoreTestContext::new_in_memory();
    ctx.load_ttl_str("<http://example.com> <http://example.com> <http://example.com> .")
        .await;

    let options = QueryOptions {
        output_encoding_name: Some(EncodingName::String),
        ..Default::default()
    };
    let (results, _) = ctx
        .store
        .explain_query_opt("SELECT ?s WHERE { ?s ?p ?o }", options)
        .await?;

    let QueryResults::Solutions(solutions) = results else {
        panic!("Expected QueryResults::Solutions");
    };

    let mut stream = solutions.into_record_batch_stream()?;
    let batch = stream.next().await.unwrap()?;
    assert_snapshot!(
        pretty_format_batches(&[batch])?,
        @"
    +----------------------+
    | s                    |
    +----------------------+
    | <http://example.com> |
    +----------------------+
    "
    );
    Ok(())
}

/// A limit must not be pushed into the inputs of a join. Only the last subject has both
/// predicates, so limiting the inputs before joining them would produce no solution.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_limit_is_not_pushed_into_join_inputs() -> Result<(), Box<dyn Error>> {
    // Uses the Delta Lake storage so that a limit pushed into its scans is detected as well.
    let storage =
        DeltaQuadsStorage::new_in_memory(QuadStorageEncodingName::ObjectId, vec![]).await;
    let ctx = StoreTestContext::from_store(
        RdfFusionContextBuilder::new()
            .with_storage(Arc::new(storage))
            .try_into()?,
    );
    let p1 = NamedNode::new_unchecked("http://example.com/p1");
    let p2 = NamedNode::new_unchecked("http://example.com/p2");
    let o = NamedNode::new_unchecked("http://example.com/o");
    for i in 0..100 {
        let s = NamedNode::new_unchecked(format!("http://example.com/s{i:03}"));
        ctx.store
            .insert(&Quad::new(
                s.clone(),
                p1.clone(),
                o.clone(),
                GraphName::DefaultGraph,
            ))
            .await?;
        if i == 99 {
            ctx.store
                .insert(&Quad::new(
                    s,
                    p2.clone(),
                    o.clone(),
                    GraphName::DefaultGraph,
                ))
                .await?;
        }
    }

    for query in [
        "SELECT ?s WHERE { ?s <http://example.com/p1> ?a . ?s <http://example.com/p2> ?b } LIMIT 1",
        "SELECT ?s WHERE {
            ?s <http://example.com/p2> ?b .
            ?s ?p ?a
            FILTER(?p IN (<http://example.com/p1>))
        } LIMIT 1",
    ] {
        ctx.assert_solution_count(query, 1).await;
    }

    Ok(())
}

async fn store_with_sample_triples() -> Result<Store, Box<dyn Error>> {
    let store = Store::new_in_memory();
    store
        .update(
            "INSERT DATA {
                <http://example.com/s1> <http://example.com/p> <http://example.com/o1> .
                <http://example.com/s2> <http://example.com/p> <http://example.com/o2> .
            }",
        )
        .await?;
    Ok(store)
}

#[tokio::test]
async fn test_blank_nodes_do_not_clash_with_variables() -> Result<(), Box<dyn Error>> {
    let ctx = StoreTestContext::from_store(store_with_sample_triples().await?);

    // Same triple pattern: `?x` and `_:x` must stay distinct.
    ctx.assert_solution_count("SELECT ?x WHERE { ?x <http://example.com/p> _:x }", 2)
        .await;
    // Different triple patterns in the same BGP: `_:x` must not join with `?x`.
    ctx.assert_solution_count(
        "SELECT ?x WHERE { ?x <http://example.com/p> <http://example.com/o1> . _:x <http://example.com/p> <http://example.com/o2> }",
        1,
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn test_anonymous_blank_nodes_do_not_clash() -> Result<(), Box<dyn Error>> {
    let ctx = StoreTestContext::from_store(store_with_sample_triples().await?);

    ctx.assert_solution_count("SELECT ?b0 WHERE { ?b0 <http://example.com/p> [] }", 2)
        .await;
    ctx.assert_solution_count(
        "SELECT ?s WHERE { ?s <http://example.com/p> [] . _:b-0 <http://example.com/p> <http://example.com/o1> }",
        2,
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn test_ask_with_blank_node_columns() -> Result<(), Box<dyn Error>> {
    let store = store_with_sample_triples().await?;

    for query in [
        "ASK { [] <http://example.com/p> <http://example.com/o1> }",
        "ASK { _:b-0 <http://example.com/p> <http://example.com/o1> }",
        "ASK { ?x <http://example.com/p> _:x }",
    ] {
        let QueryResults::Boolean(matched) = store.query(query).await? else {
            panic!("expected boolean result for {query}");
        };
        assert!(matched, "expected true for {query}");
    }
    Ok(())
}

#[tokio::test]
async fn test_construct_with_blank_node_columns() -> Result<(), Box<dyn Error>> {
    let store = store_with_sample_triples().await?;

    for query in [
        "CONSTRUCT { ?s <http://example.com/q> 1 } WHERE { ?s <http://example.com/p> [] }",
        "CONSTRUCT { ?s <http://example.com/q> 1 } WHERE { ?s <http://example.com/p> _:s }",
        // The label in the template is independent of the label in the pattern.
        "CONSTRUCT { _:s <http://example.com/q> ?s } WHERE { ?s <http://example.com/p> _:s }",
    ] {
        let QueryResults::Graph(mut triples) = store.query(query).await? else {
            panic!("expected graph result for {query}");
        };
        assert_eq!(triples.collect_as_graph().await?.len(), 2);
    }
    Ok(())
}

#[tokio::test]
async fn test_insert_where_with_blank_node_columns() -> Result<(), Box<dyn Error>> {
    let store = store_with_sample_triples().await?;
    store
        .update("INSERT { ?s <http://example.com/q> 1 } WHERE { ?s <http://example.com/p> _:s }")
        .await?;

    let ctx = StoreTestContext::from_store(store);
    ctx.assert_solution_count("SELECT ?s WHERE { ?s <http://example.com/q> 1 }", 2)
        .await;
    Ok(())
}

/// Each execution of `INSERT DATA` creates new blank nodes (both anonymous and labeled), while
/// preserving blank node identity within a single operation.
#[tokio::test]
async fn test_insert_data_creates_new_blank_nodes() -> Result<(), Box<dyn Error>> {
    let store = Store::new_in_memory();
    let anon_update = "INSERT DATA { <http://example.com/s> <http://example.com/p> [] }";
    store.update(anon_update).await?;
    store.update(anon_update).await?;

    let labeled_update = "INSERT DATA {
        <http://example.com/s> <http://example.com/q> _:a .
        _:a <http://example.com/r> 1 .
    }";
    store.update(labeled_update).await?;
    store.update(labeled_update).await?;

    let ctx = StoreTestContext::from_store(store);

    ctx.assert_solution_count(
        "SELECT ?o WHERE { <http://example.com/s> <http://example.com/p> ?o }",
        2,
    )
    .await;
    ctx.assert_solution_count(
        "SELECT ?b WHERE { <http://example.com/s> <http://example.com/q> ?b . ?b <http://example.com/r> 1 }",
        2,
    )
    .await;
    Ok(())
}

/// Creates an empty store that uses the Delta Lake storage.
async fn delta_store(encoding: QuadStorageEncodingName) -> Result<Store, Box<dyn Error>> {
    let storage = DeltaQuadsStorage::new_in_memory(encoding, vec![]).await;
    Ok(RdfFusionContextBuilder::new()
        .with_storage(Arc::new(storage))
        .try_into()?)
}

#[tokio::test]
async fn test_load_document_with_syntax_error() -> Result<(), Box<dyn Error>> {
    for store in [
        Store::new_in_memory(),
        delta_store(QuadStorageEncodingName::ObjectId).await?,
    ] {
        let result = store
            .load_from_reader(
                "<http://example.com/s> .".as_bytes(),
                RdfFileScanOptions::with_format(RdfFormat::Turtle),
            )
            .await;
        assert!(matches!(result, Err(LoaderError::Parsing(_))));
        assert!(store.is_empty().await?);
    }
    Ok(())
}

#[tokio::test]
async fn test_clear_named_graphs_without_named_graphs() -> Result<(), Box<dyn Error>> {
    for store in [
        Store::new_in_memory(),
        delta_store(QuadStorageEncodingName::ObjectId).await?,
    ] {
        store
            .update("INSERT DATA { <http://example.com/s> <http://example.com/p> 1 }")
            .await?;
        store.update("CLEAR NAMED; DROP NAMED").await?;
        assert_eq!(store.len().await?, 1);
    }
    Ok(())
}

#[tokio::test]
async fn test_delete_where_with_graph_variable() -> Result<(), Box<dyn Error>> {
    let store = Store::new_in_memory();
    store
        .update(
            "PREFIX : <http://example.com/>
            INSERT DATA { :s :p 1 . GRAPH :g1 { :s :p 1 } GRAPH :g2 { :s :p 2 } }",
        )
        .await?;
    store
        .update("DELETE WHERE { GRAPH ?g { ?s ?p 1 } }")
        .await?;
    assert_eq!(store.len().await?, 2);
    Ok(())
}

/// Graphs that are created within an update are visible to the following operations.
#[tokio::test]
async fn test_named_graphs_of_transaction() -> Result<(), Box<dyn Error>> {
    const G1: &str = "http://example.com/g1";
    for encoding in [
        QuadStorageEncodingName::PlainTerm,
        QuadStorageEncodingName::ObjectId,
    ] {
        for (operations, expected) in [
            ("DROP NAMED", 1),
            ("DROP ALL", 0),
            ("CLEAR NAMED", 1),
            (
                "DROP NAMED; INSERT DATA { GRAPH <http://example.com/g1> { <a:b> <a:b> 1 } }",
                2,
            ),
        ] {
            let store = delta_store(encoding).await?;
            store
                .update(
                    "INSERT DATA {
                        <a:b> <a:b> 1 .
                        GRAPH <http://example.com/g0> { <a:b> <a:b> 1 }
                    }",
                )
                .await?;
            store
                .update(&format!("ADD DEFAULT TO <{G1}>; {operations}"))
                .await?;
            assert_eq!(store.len().await?, expected, "{operations}");
        }
    }
    Ok(())
}

/// A document with an error must not be loaded partially, even if the error is ignored.
#[tokio::test]
async fn test_failing_silent_load_has_no_effect() -> Result<(), Box<dyn Error>> {
    let mut document = String::new();
    for i in 0..2500 {
        document.push_str(&format!("<a:s> <a:p> \"{i}\" .\n"));
    }
    let valid = serve_n_triples(document.clone())?;
    let invalid = serve_n_triples(document + "invalid")?;

    for store in [
        Store::new_in_memory(),
        delta_store(QuadStorageEncodingName::PlainTerm).await?,
        delta_store(QuadStorageEncodingName::ObjectId).await?,
    ] {
        assert!(store.update(&format!("LOAD <{invalid}>")).await.is_err());
        assert_eq!(store.len().await?, 0);

        // The other operations are still executed.
        store
            .update(&format!(
                "LOAD SILENT <{invalid}>; INSERT DATA {{ <a:s> <a:p> <a:o> }}"
            ))
            .await?;
        assert_eq!(store.len().await?, 1);

        store.update(&format!("LOAD <{valid}>")).await?;
        assert_eq!(store.len().await?, 2501);
    }
    Ok(())
}

/// Serves `document` until the end of the test process and returns its URL.
fn serve_n_triples(document: String) -> std::io::Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("http://{}/", listener.local_addr()?);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let request = BufReader::new(&stream).lines();
            request
                .take_while(|line| !line.as_ref().unwrap().is_empty())
                .for_each(drop);
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/n-triples\r\n\
                Content-Length: {}\r\nConnection: close\r\n\r\n{document}",
                document.len()
            )
            .unwrap();
        }
    });
    Ok(url)
}

/// The quads must be inserted after the target graph has been cleared.
#[tokio::test]
async fn test_copy_keeps_the_order_of_the_operations() -> Result<(), Box<dyn Error>> {
    const G1: &str = "http://example.com/g1";
    let store = delta_store(QuadStorageEncodingName::PlainTerm).await?;
    for i in 0..20 {
        store
            .update(&format!(
                "INSERT DATA {{ GRAPH <{G1}> {{ <{G1}> <{G1}> {i} }} }}"
            ))
            .await?;
    }
    for _ in 0..5 {
        store.update(&format!("COPY <{G1}> TO DEFAULT")).await?;
        assert_eq!(store.len().await?, 40);
    }
    Ok(())
}

/// The variable occurs in two columns of the first scan, which is the union of several files.
#[tokio::test]
async fn test_join_on_repeated_variable() -> Result<(), Box<dyn Error>> {
    let store = delta_store(QuadStorageEncodingName::PlainTerm).await?;
    let prefix = "PREFIX : <http://example.com/>";
    store
        .update(&format!(
            "{prefix} INSERT DATA {{ :a :p :a . :p :p :p . :b :p :a . :c :a :p }}"
        ))
        .await?;
    store.optimize().await?;
    store
        .update(&format!(
            "{prefix} INSERT DATA {{ :b :p :b . :p :p :b . :a :a :p }}"
        ))
        .await?;

    let ctx = StoreTestContext::from_store(store);
    // There are 2 (:a) + 2 (:b) + 1 (:p) solutions for ?s and ?z, and two solutions for ?o.
    ctx.assert_solution_count(
        &format!("{prefix} SELECT * {{ ?s ?p ?s . ?z :p ?s . ?o ?o :p }}"),
        10,
    )
    .await;
    Ok(())
}

/// The conversion of the sorted solutions to the plain term encoding is evaluated in parallel for
/// many solutions, which must not change their order.
#[tokio::test]
async fn test_order_by_with_many_solutions() -> Result<(), Box<dyn Error>> {
    const LEN: usize = 200;
    for level in [
        OptimizationLevel::None,
        OptimizationLevel::Default,
        OptimizationLevel::Full,
    ] {
        let mut options = RdfFusionOptions::default();
        options.execution.optimization_level = level;
        let config = SessionConfig::new()
            .with_target_partitions(4)
            .with_batch_size(2)
            .with_option_extension(options);
        let ctx = StoreTestContext::new_in_memory_with_config(config);
        let predicate = NamedNode::new_unchecked("http://example.com/p");
        let quads = (0..LEN).map(|i| {
            Quad::new(
                NamedNode::new_unchecked(format!(
                    "http://example.com/{:03}",
                    i * 7 % LEN
                )),
                predicate.clone(),
                predicate.clone(),
                GraphName::DefaultGraph,
            )
        });
        ctx.store.extend(quads).await?;

        for order in ["?s", "?unbound ?s"] {
            let query = format!("SELECT ?s {{ ?s ?p ?o }} ORDER BY {order}");
            let QueryResults::Solutions(mut solutions) = ctx.store.query(&query).await?
            else {
                panic!("Expected solutions");
            };
            let mut subjects = Vec::new();
            while let Some(solution) = solutions.next().await {
                subjects.push(solution?.get("s").unwrap().to_string());
            }
            assert_eq!(subjects.len(), LEN);
            assert!(subjects.is_sorted(), "{level:?}, {query}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_invalid_queries_are_rejected() -> Result<(), Box<dyn Error>> {
    let store = Store::new_in_memory();
    for (query, expected) in [
        (
            "PREFIX : <p://:> SELECT * { ?s :p ?o }",
            "Invalid IRI 'p://:p'",
        ),
        (
            "SELECT ?s { ?s ?p ?o } GROUP BY ?s HAVING(?o > 1)",
            "Variable ?o in HAVING is not grouped or aggregated",
        ),
        (
            "SELECT (SUM(?o) AS ?sum) { ?s ?p ?o } HAVING(?o > 1)",
            "Variable ?o in HAVING is not grouped or aggregated",
        ),
        (
            "SELECT (COUNT(SUM(?o)) AS ?x) { ?s ?p ?o }",
            "Aggregates are not allowed",
        ),
        (
            "SELECT (?max AS ?x) (MAX(?o) AS ?max) { ?s ?p ?o }",
            "Variable ?max is projected but not grouped or aggregated",
        ),
        (
            "SELECT ?s { ?s ?p ?o FILTER(COUNT(?s) IN ()) }",
            "Aggregates are not allowed",
        ),
        (
            "SELECT ?s { ?s ?p ?o } LIMIT 1 LIMIT",
            "expected end of input, found `LIMIT`",
        ),
    ] {
        let Err(error) = store.query(query).await else {
            panic!("{query} was accepted.");
        };
        assert!(error.to_string().contains(expected), "{query}: {error}");
    }
    Ok(())
}
