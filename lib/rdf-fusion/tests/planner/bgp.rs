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
        FilterExec: EBV(GT(ENC_TF(pop@1), 5:4:1000000)) AND EBV(EQ(ENC_TF(STR(code@2)), 3:{value:75001,language:}))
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
    FilterExec: EBV(EQ(ENC_TF(STR(city@0)), 3:{value:http://www.wikidata.org/entity/Q90,language:})) AND EBV(EQ(ENC_TF(STR(name@2)), 3:{value:Paris,language:})) AND EBV(EQ(ENC_TF(STR(type@1)), 3:{value:http://schema.org/City,language:})), projection=[city@0, name@2]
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

/// Disconnected BGP components must each be joined into their own subtree before being combined
/// with a `CrossJoinExec`, avoiding feeding a Cartesian product into a `HashJoinExec` build side.
#[tokio::test]
async fn test_bgp_planner_disconnected_components_cross_join() {
    let ctx = StoreTestContext::setup_with_ttl_str(
        r#"
        @prefix ex: <http://example.org/> .
        ex:l1 a ex:Lake ; ex:hasGeometry ex:lg1 .
        ex:lg1 ex:asWKT "WKT_A" .
        ex:l2 a ex:Lake ; ex:hasGeometry ex:lg2 .
        ex:lg2 ex:asWKT "WKT_B" .
        ex:p1 a ex:Park ; ex:hasGeometry ex:pg1 .
        ex:pg1 ex:asWKT "WKT_A" .
        ex:p2 a ex:Park ; ex:hasGeometry ex:pg2 .
        ex:pg2 ex:asWKT "WKT_C" .
        "#,
    )
    .await;

    let query = r#"
        PREFIX ex: <http://example.org/>
        SELECT ?s1 ?s2 WHERE {
            ?s1 a ex:Lake ; ex:hasGeometry ?g1 .
            ?g1 ex:asWKT ?w1 .
            ?s2 a ex:Park ; ex:hasGeometry ?g2 .
            ?g2 ex:asWKT ?w2 .
        }
    "#;

    let (_logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[decode(s1) as s1, decode(s2) as s2]
      CrossJoinExec
        HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(g1@1, g1@0)], projection=[s1@0]
          HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(s1@0, s1@0)], projection=[s1@0, g1@2]
            ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s1 <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/Lake>], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s1], file_type=parquet
            ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s1 <http://example.org/hasGeometry> ?g1], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s1, object@3 as g1], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?g1 <http://example.org/asWKT> ?w1], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as g1], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
        HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(g2@1, g2@0)], projection=[s2@0]
          HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(s2@0, s2@0)], projection=[s2@0, g2@2]
            ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s2 <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/Park>], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s2], file_type=parquet
            ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s2 <http://example.org/hasGeometry> ?g2], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s2, object@3 as g2], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?g2 <http://example.org/asWKT> ?w2], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as g2], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
    ");
    ctx.assert_solution_count(query, 4).await;
}

/// Disconnected BGP components connected by a decoded filter (like GeoSPARQL `sfOverlaps`) must
/// be joined per component first so `optimize_cross_join` can decode per side and promote the
/// top-level cross join to a `NestedLoopJoinExec`.
#[tokio::test]
async fn test_bgp_planner_disconnected_components_with_filter() {
    let ctx = StoreTestContext::setup_with_ttl_str(
        r#"
        @prefix ex: <http://example.org/> .
        ex:l1 a ex:Lake ; ex:hasGeometry ex:lg1 .
        ex:lg1 ex:asWKT "WKT_A" .
        ex:l2 a ex:Lake ; ex:hasGeometry ex:lg2 .
        ex:lg2 ex:asWKT "WKT_B" .
        ex:p1 a ex:Park ; ex:hasGeometry ex:pg1 .
        ex:pg1 ex:asWKT "WKT_A" .
        ex:p2 a ex:Park ; ex:hasGeometry ex:pg2 .
        ex:pg2 ex:asWKT "WKT_C" .
        "#,
    )
    .await;

    let query = r#"
        PREFIX ex: <http://example.org/>
        SELECT ?s1 ?s2 WHERE {
            ?s1 a ex:Lake ; ex:hasGeometry ?g1 .
            ?g1 ex:asWKT ?w1 .
            ?s2 a ex:Park ; ex:hasGeometry ?g2 .
            ?g2 ex:asWKT ?w2 .
            FILTER(STR(?w1) = STR(?w2))
        }
    "#;

    let (_logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(physical, @"
    ProjectionExec: expr=[s1@0 as s1, s2@2 as s2]
      DecodeObjectIdsExec: projections=[decode(s1) as s1, w1, decode(s2) as s2, w2]
        NestedLoopJoinExec: join_type=Inner, filter=EBV(EQ(join_proj_push_down_1@0, join_proj_push_down_2@1)), projection=[s1@0, w1@1, s2@3, w2@4]
          ProjectionExec: expr=[s1@0 as s1, w1@1 as w1, ENC_TF(STR(w1@1)) as join_proj_push_down_1]
            DecodeObjectIdsExec: projections=[s1, decode(w1) as w1]
              HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(g1@1, g1@0)], projection=[s1@0, w1@3]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(s1@0, s1@0)], projection=[s1@0, g1@2]
                  ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s1 <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/Lake>], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s1], file_type=parquet
                  ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s1 <http://example.org/hasGeometry> ?g1], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s1, object@3 as g1], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
                ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?g1 <http://example.org/asWKT> ?w1], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as g1, object@3 as w1], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
          ProjectionExec: expr=[s2@0 as s2, w2@1 as w2, ENC_TF(STR(w2@1)) as join_proj_push_down_2]
            DecodeObjectIdsExec: projections=[s2, decode(w2) as w2]
              HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(g2@1, g2@0)], projection=[s2@0, w2@3]
                HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(s2@0, s2@0)], projection=[s2@0, g2@2]
                  ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s2 <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/Park>], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s2], file_type=parquet
                  ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s2 <http://example.org/hasGeometry> ?g2], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s2, object@3 as g2], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
                ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?g2 <http://example.org/asWKT> ?w2], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as g2, object@3 as w2], file_type=parquet, predicate=DynamicFilter [ empty ], dynamic_rg_pruning=eligible
    ");
    ctx.assert_solution_count(query, 1).await;
}

/// When joining three disconnected components, a component pair connected by a pending filter is
/// joined before an unrelated component.
#[tokio::test]
async fn test_bgp_planner_three_disconnected_components_prefers_filter_pair() {
    let ctx = StoreTestContext::setup_with_ttl_str(
        r#"
        @prefix ex: <http://example.org/> .
        ex:a1 ex:pA "1" .
        ex:a2 ex:pA "2" .
        ex:b1 ex:pB "x" .
        ex:b2 ex:pB "y" .
        ex:c1 ex:pC "1" .
        ex:c2 ex:pC "3" .
        "#,
    )
    .await;

    let query = r#"
        PREFIX ex: <http://example.org/>
        SELECT ?a ?b ?vb ?c WHERE {
            ?a ex:pA ?va .
            ?b ex:pB ?vb .
            ?c ex:pC ?vc .
            FILTER(STR(?va) = STR(?vc))
        }
    "#;

    let (_logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(physical, @"
    ProjectionExec: expr=[a@0 as a, b@4 as b, vb@5 as vb, c@2 as c]
      DecodeObjectIdsExec: projections=[decode(a) as a, va, decode(c) as c, vc, decode(b) as b, decode(vb) as vb]
        CrossJoinExec
          NestedLoopJoinExec: join_type=Inner, filter=EBV(EQ(join_proj_push_down_1@0, join_proj_push_down_2@1)), projection=[a@0, va@1, c@3, vc@4]
            ProjectionExec: expr=[a@0 as a, va@1 as va, ENC_TF(STR(va@1)) as join_proj_push_down_1]
              DecodeObjectIdsExec: projections=[a, decode(va) as va]
                ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?a <http://example.org/pA> ?va], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as a, object@3 as va], file_type=parquet
            ProjectionExec: expr=[c@0 as c, vc@1 as vc, ENC_TF(STR(vc@1)) as join_proj_push_down_2]
              DecodeObjectIdsExec: projections=[c, decode(vc) as vc]
                ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?c <http://example.org/pC> ?vc], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as c, object@3 as vc], file_type=parquet
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?b <http://example.org/pB> ?vb], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as b, object@3 as vb], file_type=parquet
    ");
    ctx.assert_solution_count(query, 2).await;
}

/// Bootstraps a multi-partition DeltaQuads `ObjectId` store with compacted base data and an
/// uncompacted log insert so scans merge the quad table with the Delta log via
/// `SortedDistinctExec -> SortPreservingMergeExec`.
async fn setup_delta_store_with_uncompacted_log() -> StoreTestContext {
    let ctx = StoreTestContext::new_with_config(Some(
        datafusion::prelude::SessionConfig::new().with_target_partitions(4),
    ))
    .await;
    ctx.load_ttl_str(
        r#"
        @prefix ex: <http://example.org/> .
        ex:s2 ex:name "Charlie" .
        ex:s3 ex:name "Alice" .
        "#,
    )
    .await
    .optimize()
    .await;
    ctx.store
        .update(
            r#"INSERT DATA { <http://example.org/s1> <http://example.org/name> "Bob" }"#,
        )
        .await
        .unwrap();
    ctx
}

async fn query_rows(
    ctx: &StoreTestContext,
    query: &str,
    vars: &[&str],
) -> Vec<Vec<String>> {
    ctx.query_solutions(query)
        .await
        .into_iter()
        .map(|sol| {
            vars.iter()
                .map(|v| sol.get(*v).unwrap().to_string())
                .collect()
        })
        .collect()
}

/// Regression test: `ORDER BY` on a decoded column over a DeltaQuads `ObjectId` store with
/// uncompacted log inserts must keep `SortExec` above `DecodeObjectIdsExec` rather than pushing
/// it across the decode boundary.
#[tokio::test]
async fn test_order_by_decoded_column_with_delta_log_inserts() {
    let ctx = setup_delta_store_with_uncompacted_log().await;
    let query =
        "SELECT ?name WHERE { ?s <http://example.org/name> ?name } ORDER BY ?name";

    let (_, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(physical, @"
    SortPreservingMergeExec: [AS_SORTABLE_BYTES(ENC_TF(name@0)) ASC]
      SortExec: expr=[AS_SORTABLE_BYTES(ENC_TF(name@0)) ASC], preserve_partitioning=[true]
        ProjectionExec: expr=[name@1 as name]
          DecodeObjectIdsExec: projections=[s, decode(name) as name]
            RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
              ProjectionExec: expr=[subject@1 as s, object@3 as name]
                SortedDistinctExec: [graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC]
                  SortPreservingMergeExec: [graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC]
                    UnionExec
                      SortExec: expr=[graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC], preserve_partitioning=[false]
                        ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/name> ?name], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[graph, subject, predicate, object], file_type=parquet, sort_order_for_reorder=[graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC]
                      SortExec: expr=[graph@0 ASC, object@3 ASC, subject@1 ASC], preserve_partitioning=[false]
                        FilterExec: graph@0 IS NULL AND predicate@2 = 2
                          DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    assert_eq!(
        query_rows(&ctx, query, &["name"]).await,
        vec![vec!["\"Alice\""], vec!["\"Bob\""], vec!["\"Charlie\""]]
    );
}

/// Regression test: top-level `ORDER BY` without `LIMIT` while decoding a non-sort column (`?s`)
/// above `SortExec` must preserve the sort order through `DecodeObjectIdsExec`.
#[tokio::test]
async fn test_order_by_preserves_order_across_top_level_decode() {
    let ctx = setup_delta_store_with_uncompacted_log().await;
    let query =
        "SELECT ?s ?name WHERE { ?s <http://example.org/name> ?name } ORDER BY ?name";

    let (_, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[decode(s) as s, name]
      SortPreservingMergeExec: [AS_SORTABLE_BYTES(ENC_TF(name@1)) ASC]
        SortExec: expr=[AS_SORTABLE_BYTES(ENC_TF(name@1)) ASC], preserve_partitioning=[true]
          DecodeObjectIdsExec: projections=[s, decode(name) as name]
            RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
              ProjectionExec: expr=[subject@1 as s, object@3 as name]
                SortedDistinctExec: [graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC]
                  SortPreservingMergeExec: [graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC]
                    UnionExec
                      SortExec: expr=[graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC], preserve_partitioning=[false]
                        ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/name> ?name], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[graph, subject, predicate, object], file_type=parquet, sort_order_for_reorder=[graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC]
                      SortExec: expr=[graph@0 ASC, object@3 ASC, subject@1 ASC], preserve_partitioning=[false]
                        FilterExec: graph@0 IS NULL AND predicate@2 = 2
                          DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    assert_eq!(
        query_rows(&ctx, query, &["s", "name"]).await,
        vec![
            vec!["<http://example.org/s3>", "\"Alice\""],
            vec!["<http://example.org/s1>", "\"Bob\""],
            vec!["<http://example.org/s2>", "\"Charlie\""],
        ]
    );
}

/// Regression test: a nested subquery `ORDER BY ?name LIMIT 2` under an outer `ORDER BY ?s`
/// (decoded between the two sorts) must not push the outer `SortExec` below `DecodeObjectIdsExec`.
#[tokio::test]
async fn test_nested_subquery_order_by_with_outer_order_by_decoded_column() {
    let ctx = setup_delta_store_with_uncompacted_log().await;
    let query = "SELECT ?s ?name WHERE {
        { SELECT ?s ?name WHERE { ?s <http://example.org/name> ?name } ORDER BY ?name LIMIT 2 }
    } ORDER BY ?s";

    let (_, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(physical, @"
    SortPreservingMergeExec: [AS_SORTABLE_BYTES(ENC_TF(s@0)) ASC]
      SortExec: expr=[AS_SORTABLE_BYTES(ENC_TF(s@0)) ASC], preserve_partitioning=[true]
        DecodeObjectIdsExec: projections=[decode(s) as s, name]
          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1, maintains_sort_order=true
            SortPreservingMergeExec: [AS_SORTABLE_BYTES(ENC_TF(name@1)) ASC], fetch=2
              SortExec: TopK(fetch=2), expr=[AS_SORTABLE_BYTES(ENC_TF(name@1)) ASC], preserve_partitioning=[true]
                DecodeObjectIdsExec: projections=[s, decode(name) as name]
                  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
                    ProjectionExec: expr=[subject@1 as s, object@3 as name]
                      SortedDistinctExec: [graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC]
                        SortPreservingMergeExec: [graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC]
                          UnionExec
                            SortExec: expr=[graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC], preserve_partitioning=[false]
                              ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/name> ?name], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[graph, subject, predicate, object], file_type=parquet, sort_order_for_reorder=[graph@0 ASC, predicate@2 ASC, object@3 ASC, subject@1 ASC]
                            SortExec: expr=[graph@0 ASC, object@3 ASC, subject@1 ASC], preserve_partitioning=[false]
                              FilterExec: graph@0 IS NULL AND predicate@2 = 2
                                DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    assert_eq!(
        query_rows(&ctx, query, &["s", "name"]).await,
        vec![
            vec!["<http://example.org/s1>", "\"Bob\""],
            vec!["<http://example.org/s3>", "\"Alice\""],
        ]
    );
}
