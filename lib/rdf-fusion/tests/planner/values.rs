use super::StoreTestContext;
use crate::assert_plan_snapshot;

/// When a `VALUES` clause has no `UNDEF` entries, its columns are non-nullable and joining it with
/// a triple pattern uses a regular equi-join (`HashJoinExec`) instead of an `is_compatible`
/// nested-loop join.
#[tokio::test]
async fn test_values_non_nullable_uses_equi_join() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = r"SELECT ?s ?o WHERE {
        ?s <http://example.org/p1> ?o .
        VALUES ?s { <http://example.org/s1> <http://example.org/s2> }
    }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    DecodeObjectIds: columns=[o]
      Projection: lhs.s AS s, lhs.o AS o
        Inner Join: lhs.s = rhs.s
          SubqueryAlias: lhs
            DecodeObjectIds: columns=[s]
              QuadPattern: triple_pattern=[?s <http://example.org/p1> ?o]
          SubqueryAlias: rhs
            Values: (Struct({term_type:0,value:http://example.org/s1,data_type:,language_tag:})), (Struct({term_type:0,value:http://example.org/s2,data_type:,language_tag:}))
    ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[s, decode(o) as o]
      HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(s@0, s@0)], projection=[s@0, o@1]
        DecodeObjectIdsExec: projections=[decode(s) as s, o]
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/p1> ?o], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s, object@3 as o], file_type=parquet
        DataSourceExec: partitions=1, partition_sizes=[1]
    ");
}

/// When a `VALUES` clause contains `UNDEF` for the join variable, that column remains nullable and
/// the join must still check SPARQL compatibility.
#[tokio::test]
async fn test_values_with_undef_uses_compatibility_join() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = r"SELECT ?s ?o WHERE {
        ?s <http://example.org/p1> ?o .
        VALUES ?s { <http://example.org/s1> UNDEF }
    }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    DecodeObjectIds: columns=[o]
      Projection: lhs.s AS s, lhs.o AS o
        Inner Join:  Filter: IS_COMPATIBLE(lhs.s, rhs.s)
          SubqueryAlias: lhs
            DecodeObjectIds: columns=[s]
              QuadPattern: triple_pattern=[?s <http://example.org/p1> ?o]
          SubqueryAlias: rhs
            Values: (Struct({term_type:0,value:http://example.org/s1,data_type:,language_tag:})), (Struct({term_type:,value:,data_type:,language_tag:}))
    ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[s, decode(o) as o]
      NestedLoopJoinExec: join_type=Inner, filter=IS_COMPATIBLE(s@0, s@1), projection=[s@0, o@1]
        DecodeObjectIdsExec: projections=[decode(s) as s, o]
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/p1> ?o], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s, object@3 as o], file_type=parquet
        DataSourceExec: partitions=1, partition_sizes=[1]
    ");
}

/// When a multi-column `VALUES` clause has `UNDEF` only in some columns, only those columns are
/// nullable: non-nullable join columns simplify to equality predicates.
#[tokio::test]
async fn test_values_mixed_nullability_simplifies_non_nullable_join_column() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = r"SELECT ?s ?o WHERE {
        ?s <http://example.org/p1> ?o .
        VALUES (?s ?o) {
            (<http://example.org/s1> <http://example.org/o1>)
            (<http://example.org/s2> UNDEF)
        }
    }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    Projection: lhs.s AS s, lhs.o AS o
      Inner Join: lhs.s = rhs.s Filter: IS_COMPATIBLE(lhs.o, rhs.o)
        SubqueryAlias: lhs
          DecodeObjectIds: columns=[o, s]
            QuadPattern: triple_pattern=[?s <http://example.org/p1> ?o]
        SubqueryAlias: rhs
          Values: (Struct({term_type:0,value:http://example.org/s1,data_type:,language_tag:}), Struct({term_type:0,value:http://example.org/o1,data_type:,language_tag:})), (Struct({term_type:0,value:http://example.org/s2,data_type:,language_tag:}), Struct({term_type:,value:,data_type:,language_tag:}))
    ");
    assert_plan_snapshot!(physical, @"
    HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(s@0, s@0)], filter=IS_COMPATIBLE(o@0, o@1), projection=[s@0, o@1]
      DecodeObjectIdsExec: projections=[decode(s) as s, decode(o) as o]
        ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/p1> ?o], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s, object@3 as o], file_type=parquet
      DataSourceExec: partitions=1, partition_sizes=[1]
    ");
}
