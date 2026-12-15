use super::StoreTestContext;
use crate::assert_plan_snapshot;

#[tokio::test]
async fn test_bgp_planner_short_circuit() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "SELECT ?s WHERE { ?s <http://example.org/p1> <http://example.org/o1> . ?s <http://example.org/p3> ?o3 }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    BasicGraphPattern: projection=[s], columns_to_decode=[s],
      QuadPattern: triple_pattern=[?s <http://example.org/p1> <http://example.org/o1>]
      QuadPattern: triple_pattern=[?s <http://example.org/p3> ?o3], projection=[0]
    ");
    assert_plan_snapshot!(physical, @"EmptyExec");
}

#[tokio::test]
async fn test_bgp_planner_filter() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "SELECT ?s WHERE { ?s <http://example.org/p1> ?o . FILTER(STR(?o) = \"target\") }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    DecodeObjectIds: columns=[s]
      Projection: s
        Filter: EBV(EQ(ENC_TF(STR(o)), Union 3:{value:target,language:}))
          DecodeObjectIds: columns=[o]
            QuadPattern: triple_pattern=[?s <http://example.org/p1> ?o]
    ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[decode(s) as s]
      FilterExec: EBV(EQ(ENC_TF(STR(o@1)), 3:{value:target,language:})), projection=[s@0]
        DecodeObjectIdsExec: projections=[s, decode(o) as o]
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/p1> ?o], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s, object@3 as o], file_type=parquet
    ");
}

#[tokio::test]
async fn test_bgp_planner_projection_pushdown() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "SELECT ?s WHERE { ?s <http://example.org/p1> ?o1 . ?s <http://example.org/p2> ?o2 }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
        BasicGraphPattern: projection=[s], columns_to_decode=[s],
          QuadPattern: triple_pattern=[?s <http://example.org/p1> ?o1], projection=[0]
          QuadPattern: triple_pattern=[?s <http://example.org/p2> ?o2], projection=[0]
        ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[decode(s) as s]
      HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(s@0, s@0)], projection=[s@0]
        ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/p1> ?o1], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s], file_type=parquet
        ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/p2> ?o2], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
    ");
}

#[tokio::test]
async fn test_bgp_planner_late_decoding() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "SELECT ?s WHERE { ?s <http://example.org/p1> ?o1 . ?o1 <http://example.org/p2> ?o2 }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
        BasicGraphPattern: projection=[s], columns_to_decode=[s],
          QuadPattern: triple_pattern=[?s <http://example.org/p1> ?o1]
          QuadPattern: triple_pattern=[?o1 <http://example.org/p2> ?o2], projection=[0]
        ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[decode(s) as s]
      HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(o1@0, o1@1)], projection=[s@1]
        ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?o1 <http://example.org/p2> ?o2], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as o1], file_type=parquet
        ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/p1> ?o1], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s, object@3 as o1], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
    ");
}

#[tokio::test]
async fn test_bgp_planner_complex_filter() {
    let ctx = StoreTestContext::setup_with_ttl("../../examples/data/paris.ttl").await;

    let query = r#"
        PREFIX schema: <http://schema.org/>
        SELECT ?city ?name
        WHERE {
            ?city a schema:City .
            ?city schema:population ?pop .
            ?city schema:postalCode ?code .
            ?city schema:name ?name .
            FILTER(?pop > 1000000 && STR(?code) = "75001")
        }
    "#;

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    BasicGraphPattern: projection=[city, name], columns_to_decode=[city, code, name, pop], filters=[EBV(GT(ENC_TF(pop), Union 5:4:1000000)), EBV(EQ(ENC_TF(STR(code)), Union 3:{value:75001,language:}))]
      QuadPattern: triple_pattern=[?city <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://schema.org/City>]
      QuadPattern: triple_pattern=[?city <http://schema.org/population> ?pop]
      QuadPattern: triple_pattern=[?city <http://schema.org/postalCode> ?code]
      QuadPattern: triple_pattern=[?city <http://schema.org/name> ?name]
    ");
    assert_plan_snapshot!(physical, @"
    ProjectionExec: expr=[city@0 as city, name@3 as name]
      DecodeObjectIdsExec: projections=[decode(city) as city, pop, code, decode(name) as name]
        FilterExec: EBV(EQ(ENC_TF(STR(code@2)), 3:{value:75001,language:})) AND EBV(GT(ENC_TF(pop@1), 5:4:1000000))
          DecodeObjectIdsExec: projections=[city, decode(pop) as pop, decode(code) as code, name]
            HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(city@0, city@0)], projection=[city@0, pop@1, code@2, name@4]
              HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(city@0, city@0)], projection=[city@0, pop@1, code@3]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(city@0, city@0)], projection=[city@0, pop@2]
                  ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://schema.org/City>], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city], file_type=parquet
                  ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://schema.org/population> ?pop], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city, object@3 as pop], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
                ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://schema.org/postalCode> ?code], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city, object@3 as code], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
              ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://schema.org/name> ?name], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city, object@3 as name], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
    ");
}

/// Tests that when a filter is pushed down on a join column, there is no error because the data
/// types of the two columns do no longer match.
#[tokio::test]
async fn test_bgp_planner_filter_on_join_column_bsbm_explore_5() {
    let ctx = StoreTestContext::setup_with_ttl("../../examples/data/paris.ttl").await;

    let query = r#"
        PREFIX schema: <http://schema.org/>
        SELECT ?city ?name
        WHERE {
            ?city a ?type .
            ?city schema:name ?name .
            FILTER(STR(?city) = "http://www.wikidata.org/entity/Q90" && STR(?name) = "Paris" && STR(?type) = "http://schema.org/City" )
        }
    "#;

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    BasicGraphPattern: projection=[city, name], columns_to_decode=[city, name, type], filters=[EBV(EQ(ENC_TF(STR(city)), Union 3:{value:http://www.wikidata.org/entity/Q90,language:})), EBV(EQ(ENC_TF(STR(name)), Union 3:{value:Paris,language:})), EBV(EQ(ENC_TF(STR(type)), Union 3:{value:http://schema.org/City,language:}))]
      QuadPattern: triple_pattern=[?city <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?type]
      QuadPattern: triple_pattern=[?city <http://schema.org/name> ?name]
    ");
    assert_plan_snapshot!(physical, @"
    FilterExec: EBV(EQ(ENC_TF(STR(name@2)), 3:{value:Paris,language:})) AND EBV(EQ(ENC_TF(STR(type@1)), 3:{value:http://schema.org/City,language:})) AND EBV(EQ(ENC_TF(STR(city@0)), 3:{value:http://www.wikidata.org/entity/Q90,language:})), projection=[city@0, name@2]
      DecodeObjectIdsExec: projections=[decode(city) as city, decode(type) as type, decode(name) as name]
        HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(city@0, city@0)], projection=[city@0, type@1, name@3]
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?type], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city, object@3 as type], file_type=parquet
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://schema.org/name> ?name], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city, object@3 as name], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
    ");
}

/// Tests that a filter can be pushed down, but it actually operates on the object id and not the
/// decoded version. The filter should be `?city = <object-id>`. The decoding pushdown of the BGP
/// planner must be smart enough to not use the decoded column or the planner must be smart enough
/// to not push these expressions down.
#[tokio::test]
async fn test_bgp_planner_filter_pushdown_with_object_id() {
    let ctx = StoreTestContext::setup_with_ttl("../../examples/data/paris.ttl").await;

    let query = r#"
        PREFIX schema: <http://schema.org/>
        SELECT ?city
        WHERE {
            ?city a schema:City .
            ?city schema:population ?pop .
            FILTER(?city = <http://www.wikidata.org/entity/Q90>) # Will be transformed to object id equality
        }
    "#;

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    DecodeObjectIds: columns=[city]
      BasicGraphPattern: projection=[city], filters=[city = Int64(0)]
        QuadPattern: triple_pattern=[?city <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://schema.org/City>]
        QuadPattern: triple_pattern=[?city <http://schema.org/population> ?pop], projection=[0]
    ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[decode(city) as city]
      HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(city@0, city@0)], projection=[city@0]
        ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://schema.org/City>], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city], file_type=parquet, predicate=subject@1 = 0, pruning_predicate=subject_null_count@2 != row_count@3 AND subject_min@0 <= 0 AND 0 <= subject_max@1, required_guarantees=[subject in (0)]
        ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://schema.org/population> ?pop], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
    ");
}

/// Tests that there is no error if a column is unused. This triggered an error in an early version.
#[tokio::test]
async fn test_bgp_planner_not_using_one_column() {
    let ctx = StoreTestContext::setup_with_ttl("../../examples/data/paris.ttl").await;

    let query = r#"
        PREFIX schema: <http://schema.org/>
        SELECT ?city ?code
        WHERE {
            ?city a schema:City .
            ?city schema:population ?pop .
            ?city schema:postalCode ?code .
        }
        ORDER BY ?code # Decodes all columns before the sort, causing columns_to_decode to be a superset of the projection
    "#;

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    DecodeObjectIds: columns=[city]
      Sort: AS_SORTABLE_BYTES(ENC_TF(code)) ASC NULLS FIRST
        BasicGraphPattern: projection=[city, code], columns_to_decode=[code],
          QuadPattern: triple_pattern=[?city <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://schema.org/City>]
          QuadPattern: triple_pattern=[?city <http://schema.org/population> ?pop], projection=[0]
          QuadPattern: triple_pattern=[?city <http://schema.org/postalCode> ?code]
    ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[decode(city) as city, code]
      SortExec: expr=[AS_SORTABLE_BYTES(ENC_TF(code@1)) ASC], preserve_partitioning=[false]
        DecodeObjectIdsExec: projections=[city, decode(code) as code]
          HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(city@0, city@0)], projection=[city@0, code@2]
            HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(city@0, city@0)], projection=[city@0]
              ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://schema.org/City>], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city], file_type=parquet
              ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://schema.org/population> ?pop], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
            ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?city <http://schema.org/postalCode> ?code], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as city, object@3 as code], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
    ");
}

/// A cross join that is promoted to a nested loop join must not decode columns (for evaluating
/// its filter) that are joined with other patterns later on. Otherwise, the later join compares
/// decoded terms with object ids.
#[tokio::test]
async fn test_bgp_planner_cross_join_filter_does_not_decode_join_columns() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "SELECT * WHERE {
        ?a <http://example.org/p1> ?c .
        <http://example.org/s1> ?p ?c .
        <http://example.org/s1> <http://example.org/p1> ?b .
        FILTER(?c != ?b || ?a != ?b)
    }";

    assert_eq!(ctx.count_solutions(query).await, 1);
}

#[tokio::test]
async fn test_oid_comparison_absent_iri_and_optional_nulls() {
    let ctx = StoreTestContext::setup_with_ttl_str(
        r#"
        @prefix ex: <http://example.org/> .
        ex:s1 ex:p ex:o1 .
        ex:s2 ex:p ex:o2 .
        ex:s2 ex:opt ex:v2 .
        "#,
    )
    .await;

    // Equality against an IRI not in the dictionary returns 0 rows.
    ctx.assert_solution_count(
        "SELECT ?s WHERE { ?s <http://example.org/p> ?o . FILTER(?s = <http://example.org/missing>) }",
        0,
    )
    .await;

    // Inequality against an IRI not in the dictionary keeps all bound rows.
    ctx.assert_solution_count(
        "SELECT ?s WHERE { ?s <http://example.org/p> ?o . FILTER(?s != <http://example.org/missing>) }",
        2,
    )
    .await;

    // Unbound OPTIONAL variable must not match either `=` or `!=` (SPARQL 3-valued logic),
    // both for an existing IRI and for an absent IRI.
    ctx.assert_solution_count(
        "SELECT ?s WHERE { ?s <http://example.org/p> ?o . OPTIONAL { ?s <http://example.org/opt> ?v } FILTER(?v != <http://example.org/missing>) }",
        1,
    )
    .await;
    ctx.assert_solution_count(
        "SELECT ?s WHERE { ?s <http://example.org/p> ?o . OPTIONAL { ?s <http://example.org/opt> ?v } FILTER(?v = <http://example.org/missing>) }",
        0,
    )
    .await;
    ctx.assert_solution_count(
        "SELECT ?s WHERE { ?s <http://example.org/p> ?o . OPTIONAL { ?s <http://example.org/opt> ?v } FILTER(?v != <http://example.org/o1>) }",
        1,
    )
    .await;
}

#[tokio::test]
async fn test_oid_comparison_combined_with_decoded_filter_and_topk() {
    let ctx = StoreTestContext::setup_with_ttl_str(
        r#"
        @prefix ex: <http://example.org/> .
        ex:p1 ex:label "B" ; ex:score 10 .
        ex:p2 ex:label "A" ; ex:score 20 .
        ex:p3 ex:label "C" ; ex:score 30 .
        "#,
    )
    .await;

    // `?p` is compared by ID and only decoded after TopK (`LIMIT 1`), while `?label` is decoded
    // for ORDER BY.
    let topk_query = r#"
        PREFIX ex: <http://example.org/>
        SELECT DISTINCT ?p ?label
        WHERE {
            ?p ex:label ?label .
            ?p ex:score ?score .
            FILTER(?p != ex:p2 && ?score >= 10)
        }
        ORDER BY ASC(?label)
        LIMIT 1
    "#;
    let (logical, physical) = ctx.get_query_plans(topk_query).await;
    assert!(
        logical.starts_with("DecodeObjectIds: columns=[p]"),
        "Expected `p` to be decoded at the top of the plan:\n{logical}"
    );
    assert!(
        physical.starts_with("DecodeObjectIdsExec: projections=[decode(p) as p, label]"),
        "Expected `p` to be decoded after TopK:\n{physical}"
    );
    ctx.assert_solution_count(topk_query, 1).await;

    // Disjunction mixing an ObjectId comparison and a decoded filter must execute cleanly.
    ctx.assert_solution_count(
        r#"
        PREFIX ex: <http://example.org/>
        SELECT ?p WHERE {
            ?p ex:score ?score .
            FILTER(?p = ex:p1 || ?score > 25)
        }
        "#,
        2,
    )
    .await;

    // When `?p` is also used in a function requiring decoding in the same filter, both work.
    ctx.assert_solution_count(
        r#"
        PREFIX ex: <http://example.org/>
        SELECT ?p WHERE {
            ?p ex:label ?label .
            FILTER(?p != ex:p2 && STR(?p) != "http://example.org/p3")
        }
        "#,
        1,
    )
    .await;

    // Ordering by a projected-out column must keep `SortExec` even when the projected column is
    // decoded after `Projection -> Sort`.
    let solutions = ctx
        .query_solutions(
            r#"
            PREFIX ex: <http://example.org/>
            SELECT ?p WHERE { ?p ex:label ?label } ORDER BY STR(?label)
            "#,
        )
        .await;
    let ordered: Vec<String> = solutions
        .into_iter()
        .map(|s| s.get("p").unwrap().to_string())
        .collect();
    assert_eq!(
        ordered,
        vec![
            "<http://example.org/p2>",
            "<http://example.org/p1>",
            "<http://example.org/p3>",
        ]
    );
}
