use crate::common::StoreTestContext;
use datafusion::prelude::SessionConfig;
use futures::TryStreamExt;
use rdf_fusion::common::Triple;
use rdf_fusion::execution::results::QueryResults;
use std::collections::HashSet;

const DATA: &str = r#"
    @prefix : <http://example.org/> .
    :a :p :b ; :q "x" .
    :b :p :b ; :q "x" .
    _:c :p :b .
"#;

/// Runs `query` on a storage that uses object ids and on the in-memory storage. Returns the sorted
/// triples for each storage, including duplicates.
async fn construct(query: &str) -> [Vec<Triple>; 2] {
    let object_ids = StoreTestContext::new().await;
    let in_memory = StoreTestContext::new_in_memory();

    let mut results = Vec::new();
    for ctx in [object_ids, in_memory] {
        ctx.load_ttl_str(DATA).await;
        let query = format!("PREFIX : <http://example.org/> {query}");
        let QueryResults::Graph(triples) = ctx.store.query(&query).await.unwrap() else {
            panic!("Expected a graph for {query}");
        };
        let mut triples = triples.try_collect::<Vec<_>>().await.unwrap();
        triples.sort_by_key(ToString::to_string);
        results.push(triples);
    }
    results.try_into().unwrap()
}

async fn assert_triples(query: &str, expected: &[&str]) {
    for triples in construct(query).await {
        let actual = triples
            .iter()
            .map(|t| t.to_string().replace("http://example.org/", ""))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "Wrong triples for {query}");
    }
}

#[tokio::test]
async fn removes_duplicates_across_solutions_and_templates() {
    assert_triples(
        "CONSTRUCT { ?o :r ?v . ?o :r ?w } WHERE { ?s :p ?o ; :q ?v , ?w }",
        &["<b> <r> \"x\""],
    )
    .await;
}

/// The predicate is a constant in one template and a variable in the other one.
#[tokio::test]
async fn removes_duplicates_across_constants_and_variables() {
    assert_triples(
        "CONSTRUCT { ?s :p ?o . ?s ?p ?o } WHERE { ?s ?p ?o FILTER(isIRI(?s)) }",
        &[
            "<a> <p> \"x\"",
            "<a> <p> <b>",
            "<a> <q> \"x\"",
            "<b> <p> \"x\"",
            "<b> <p> <b>",
            "<b> <q> \"x\"",
        ],
    )
    .await;
}

/// The first and the last template have the same constant as predicate.
#[tokio::test]
async fn distinguishes_constants() {
    assert_triples(
        "CONSTRUCT { ?s :r ?o . ?s :t ?o . ?s :r ?o } WHERE { ?s :p ?o FILTER(?s = :a) }",
        &["<a> <r> <b>", "<a> <t> <b>"],
    )
    .await;
}

#[tokio::test]
async fn removes_duplicates_with_blank_nodes_from_the_data() {
    for triples in construct(
        "CONSTRUCT { ?s :r ?o } WHERE { ?s :p ?o . ?x :p ?o FILTER(isBlank(?s)) }",
    )
    .await
    {
        assert_eq!(triples.len(), 1);
    }
}

#[tokio::test]
async fn drops_triples_with_unbound_variables() {
    assert_triples(
        "CONSTRUCT { ?s :r ?v ; :t :b . ?s :r ?never } WHERE { ?s :p :b OPTIONAL { ?s :q ?v FILTER(?s = :a) } FILTER(isIRI(?s)) }",
        &["<a> <r> \"x\"", "<a> <t> <b>", "<b> <t> <b>"],
    )
    .await;
}

#[tokio::test]
async fn drops_invalid_triples() {
    // `?v` is a literal, which is neither a valid subject nor a valid predicate.
    assert_triples(
        "CONSTRUCT { ?v :r :a . :a ?v :a . :a :r ?v } WHERE { ?s :q ?v }",
        &["<a> <r> \"x\""],
    )
    .await;
    assert_triples("CONSTRUCT { ?v ?p ?s } WHERE { ?s :q ?v ; ?p ?v }", &[]).await;
}

#[tokio::test]
async fn supports_empty_templates() {
    assert_triples("CONSTRUCT { } WHERE { ?s ?p ?o }", &[]).await;
    assert_triples("CONSTRUCT { ?s :r ?never } WHERE { ?s ?p ?o }", &[]).await;
}

#[tokio::test]
async fn supports_constant_templates() {
    assert_triples(
        "CONSTRUCT { :a :r :b } WHERE { ?s ?p ?o }",
        &["<a> <r> <b>"],
    )
    .await;
    assert_triples("CONSTRUCT { :a :r :b } WHERE { ?s :unknown ?o }", &[]).await;
}

/// The same variable is used at a position with object ids and at a position with constants.
#[tokio::test]
async fn supports_variables_at_multiple_positions() {
    assert_triples(
        "CONSTRUCT { ?s :r ?o . ?o :r :c } WHERE { ?s :p ?o FILTER(isIRI(?s)) }",
        &["<a> <r> <b>", "<b> <r> <b>", "<b> <r> <c>"],
    )
    .await;
}

#[tokio::test]
async fn supports_computed_terms() {
    assert_triples(
        "CONSTRUCT { ?s :r ?u . ?s :r ?v } WHERE { ?s :q ?v BIND(UCASE(?v) AS ?u) }",
        &[
            "<a> <r> \"X\"",
            "<a> <r> \"x\"",
            "<b> <r> \"X\"",
            "<b> <r> \"x\"",
        ],
    )
    .await;
}

/// Each solution creates a new blank node, which is shared between the triples of the solution.
#[tokio::test]
async fn creates_blank_nodes_per_solution() {
    for triples in
        construct("CONSTRUCT { _:n :r ?v ; :t _:m } WHERE { ?s :q ?v . _:x :q ?v }").await
    {
        assert_eq!(triples.len(), 8);
        let subjects = triples.iter().map(|t| &t.subject).collect::<HashSet<_>>();
        let nodes = triples
            .iter()
            .filter(|t| t.object.is_blank_node())
            .map(|t| &t.object)
            .collect::<HashSet<_>>();
        assert_eq!(subjects.len(), 4);
        assert_eq!(nodes.len(), 4);
    }
}

/// In the short form, a blank node is a variable in the pattern and a new blank node in the template.
#[tokio::test]
async fn short_form_creates_blank_nodes() {
    for triples in construct("CONSTRUCT WHERE { ?s :q _:n }").await {
        assert_eq!(triples.len(), 2);
        assert!(triples.iter().all(|t| t.object.is_blank_node()));
        assert_ne!(triples[0].object, triples[1].object);
    }
}

#[tokio::test]
async fn describe_removes_duplicates() {
    let ctx = StoreTestContext::new().await;
    ctx.load_ttl_str("<http://e.org/a> a <http://e.org/T> ; <http://e.org/p> 1, 2 .")
        .await;
    let query = "DESCRIBE ?s WHERE { ?s <http://e.org/p> ?o }";
    let QueryResults::Graph(triples) = ctx.store.query(query).await.unwrap() else {
        panic!("Expected a graph");
    };
    assert_eq!(triples.try_collect::<Vec<_>>().await.unwrap().len(), 1);
}

#[tokio::test]
async fn removes_duplicates_across_multiple_partitions() {
    let data = (0..200)
        .map(|i| {
            format!(
                "<http://example.org/s{i}> <http://example.org/p> <http://example.org/o{}> .\n",
                i % 5
            )
        })
        .collect::<String>();
    let config = SessionConfig::new()
        .with_target_partitions(4)
        .with_batch_size(8);
    let ctx = StoreTestContext::new_in_memory_with_config(config);
    ctx.load_ttl_str(&data).await;

    let query = "CONSTRUCT { ?o <http://example.org/seen> <http://example.org/yes> } WHERE { ?s <http://example.org/p> ?o }";
    let QueryResults::Graph(triples) = ctx.store.query(query).await.unwrap() else {
        panic!("Expected a graph");
    };
    let mut triples = triples.try_collect::<Vec<_>>().await.unwrap();
    triples.sort_by_key(ToString::to_string);
    let actual = triples
        .iter()
        .map(|t| t.to_string().replace("http://example.org/", ""))
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            "<o0> <seen> <yes>",
            "<o1> <seen> <yes>",
            "<o2> <seen> <yes>",
            "<o3> <seen> <yes>",
            "<o4> <seen> <yes>",
        ]
    );
}
