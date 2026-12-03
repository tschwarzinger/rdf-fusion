use super::StoreTestContext;
use rdf_fusion::common::Term;

#[tokio::test]
async fn test_count_variable_does_not_decode() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "SELECT (COUNT(?o) AS ?c) WHERE { ?s <http://example.org/p1> ?o }";

    assert_count_query(&ctx, query, &[], &[1]).await;
}

#[tokio::test]
async fn test_count_with_group_by_decodes_only_grouped_variable() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "SELECT ?s (COUNT(?o2) AS ?c) WHERE {
        ?s <http://example.org/p1> ?o1 .
        ?o1 <http://example.org/p2> ?o2 .
    } GROUP BY ?s";

    assert_count_query(&ctx, query, &["s"], &[1]).await;
}

#[tokio::test]
async fn test_count_distinct_preserves_term_equality_and_nulls_without_decoding() {
    let ctx = StoreTestContext::setup_with_ttl_str(
        r#"
        @prefix ex: <http://example.org/> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

        ex:s1 ex:p1 "1"^^xsd:integer ; ex:p2 ex:s1 .
        ex:s2 ex:p1 "1"^^xsd:integer ; ex:p2 ex:s2 .
        ex:s3 ex:p1 "01"^^xsd:integer ; ex:p2 ex:s3 .
        ex:s4 ex:p2 ex:s4 .
        "#,
    )
    .await;

    let distinct = "SELECT (COUNT(DISTINCT ?o) AS ?c) WHERE {
        ?s <http://example.org/p2> ?x .
        OPTIONAL { ?s <http://example.org/p1> ?o }
    }";
    assert_count_query(&ctx, distinct, &[], &[2]).await;

    let non_distinct = "SELECT (COUNT(?o) AS ?c) WHERE {
        ?s <http://example.org/p2> ?x .
        OPTIONAL { ?s <http://example.org/p1> ?o }
    }";
    assert_count_query(&ctx, non_distinct, &[], &[3]).await;
}

#[tokio::test]
async fn test_count_empty_result_does_not_decode() {
    let ctx = StoreTestContext::setup_basic().await;
    let query =
        "SELECT (COUNT(?o) AS ?c) WHERE { ?s <http://example.org/nonexistent> ?o }";

    assert_count_query(&ctx, query, &[], &[0]).await;
}

#[tokio::test]
async fn test_count_empty_bgp_folds_from_stats_without_decoding() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "SELECT (COUNT(?o1) AS ?c) WHERE {
        ?s <http://example.org/p1> ?o1 .
        ?s <http://example.org/nonexistent> ?o2 .
    }";

    assert_count_query(&ctx, query, &[], &[0]).await;
    assert_folded_from_stats(&ctx, query).await;
}

#[tokio::test]
async fn test_count_expression_still_decodes() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "SELECT (COUNT(STR(?o)) AS ?c) WHERE { ?s <http://example.org/p1> ?o }";

    assert_count_query(&ctx, query, &["o"], &[1]).await;
}

#[tokio::test]
async fn test_count_with_other_aggregate_still_decodes() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "SELECT (COUNT(?o) AS ?c) (MIN(?o) AS ?m) WHERE { ?s <http://example.org/p1> ?o }";

    assert_count_query(&ctx, query, &["o"], &[1]).await;
}

#[tokio::test]
async fn test_count_bsbm_bi_q7_does_not_decode_offer() {
    let ctx = StoreTestContext::setup_with_ttl_str(
        r"
        @prefix bsbm: <http://www4.wiwiss.fu-berlin.de/bizer/bsbm/v01/vocabulary/> .
        @prefix ex: <http://example.org/> .
        @prefix country: <http://downlode.org/rdf/iso-3166/countries#> .

        ex:Product1 a ex:ProductType1 .
        ex:Product2 a ex:ProductType1 .
        ex:Offer1 bsbm:product ex:Product1 ; bsbm:vendor ex:Vendor1 .
        ex:Offer2 bsbm:product ex:Product1 ; bsbm:vendor ex:Vendor2 .
        ex:Offer3 bsbm:product ex:Product2 ; bsbm:vendor ex:Vendor2 .
        ex:Vendor1 bsbm:country country:US .
        ex:Vendor2 bsbm:country country:DE .
        ",
    )
    .await;

    let query = "
        PREFIX bsbm: <http://www4.wiwiss.fu-berlin.de/bizer/bsbm/v01/vocabulary/>
        SELECT ?product {
          {
            SELECT ?product {
              {
                SELECT ?product (COUNT(?offer) AS ?offerCount) {
                  ?product a <http://example.org/ProductType1> .
                  ?offer bsbm:product ?product .
                }
                GROUP BY ?product
              }
            }
            ORDER BY DESC(?offerCount)
            LIMIT 1000
          }
          FILTER NOT EXISTS {
            ?offer bsbm:product ?product .
            ?offer bsbm:vendor ?vendor .
            ?vendor bsbm:country ?country .
            FILTER(?country = <http://downlode.org/rdf/iso-3166/countries#US>)
          }
        }
    ";

    ctx.assert_decoded_columns(query, &["country", "product"])
        .await;
    ctx.assert_solution_count(query, 1).await;
}

/// Asserts that `query` decodes exactly `expected_decoded` columns in its physical plan and
/// returns `expected_counts` for `?c`.
async fn assert_count_query(
    ctx: &StoreTestContext,
    query: &str,
    expected_decoded: &[&str],
    expected_counts: &[i64],
) {
    ctx.assert_decoded_columns(query, expected_decoded).await;

    let counts: Vec<i64> = ctx
        .query_solutions(query)
        .await
        .into_iter()
        .map(|sol| match sol.get("c").unwrap() {
            Term::Literal(lit) => lit.value().parse::<i64>().unwrap(),
            other => panic!("Expected integer literal, got {other}"),
        })
        .collect();
    assert_eq!(counts, expected_counts, "Unexpected counts for {query}");
}

/// Asserts that DataFusion folded the aggregate using `value_from_stats` instead of executing an
/// `AggregateExec`.
async fn assert_folded_from_stats(ctx: &StoreTestContext, query: &str) {
    let (_, physical) = ctx.get_query_plans(query).await;
    assert!(
        !physical.contains("AggregateExec") && physical.contains("PlaceholderRowExec"),
        "Expected aggregate to be folded from statistics:\n{physical}"
    );
}
