use super::StoreTestContext;
use crate::assert_plan_snapshot;
use datafusion::prelude::SessionConfig;

/// Duplicates are removed based on object ids. The terms are decoded afterward.
#[tokio::test]
async fn test_construct_distinct_on_object_ids() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "CONSTRUCT { ?o ?p ?s } WHERE { ?s ?p ?o }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    DecodeObjectIds: columns=[object, predicate, subject]
      Aggregate: groupBy=[[subject, predicate, object]], aggr=[[]]
        SubstituteTripleTemplate: templates=[(o, p, s)]
          QuadPattern: triple_pattern=[?s ?p ?o]
    ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[decode(subject) as subject, decode(predicate) as predicate, decode(object) as object]
      AggregateExec: mode=Single, gby=[subject@0 as subject, predicate@1 as predicate, object@2 as object], aggr=[]
        SubstituteTripleTemplateExec: templates=[(o@2, p@1, s@0)]
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s ?p ?o], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s, predicate@2 as p, object@3 as o], file_type=parquet
    ");
}

/// The object id of the constant predicate is not known, but the other columns are not decoded.
/// Unused variables are not part of the scan.
#[tokio::test]
async fn test_construct_with_constant() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "CONSTRUCT { ?s <http://example.org/new> ?s } WHERE { ?s <http://example.org/p1> ?o }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    DecodeObjectIds: columns=[object, subject]
      Aggregate: groupBy=[[subject, predicate, object]], aggr=[[]]
        SubstituteTripleTemplate: templates=[(s, <http://example.org/new>, s)]
          QuadPattern: triple_pattern=[?s <http://example.org/p1> ?o], projection=[0]
    ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[decode(subject) as subject, predicate, decode(object) as object]
      AggregateExec: mode=Single, gby=[subject@0 as subject, predicate@1 as predicate, object@2 as object], aggr=[]
        SubstituteTripleTemplateExec: templates=[(s@0, <http://example.org/new>, s@0)]
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s <http://example.org/p1> ?o], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s], file_type=parquet
    ");
}

/// Template blank nodes are generated directly by `SubstituteTripleTemplateExec` without an
/// intermediate projection.
#[tokio::test]
async fn test_construct_with_blank_nodes() {
    let ctx = StoreTestContext::setup_basic().await;
    let query = "CONSTRUCT { _:n <http://example.org/r> ?s ; <http://example.org/t> ?o } WHERE { ?s ?p ?o }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    DecodeObjectIds: columns=[object]
      Aggregate: groupBy=[[subject, predicate, object]], aggr=[[]]
        SubstituteTripleTemplate: templates=[(_:n, <http://example.org/r>, s), (_:n, <http://example.org/t>, o)]
          QuadPattern: triple_pattern=[?s ?p ?o], projection=[0, 2]
    ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[subject, predicate, decode(object) as object]
      AggregateExec: mode=Single, gby=[subject@0 as subject, predicate@1 as predicate, object@2 as object], aggr=[]
        SubstituteTripleTemplateExec: templates=[(_:n, <http://example.org/r>, s@0), (_:n, <http://example.org/t>, o@1)]
          ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s ?p ?o], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s, object@3 as o], file_type=parquet
    ");
}

/// With multiple partitions, duplicates are removed in parallel on object ids before decoding.
#[tokio::test]
async fn test_construct_with_multiple_partitions() {
    let config = SessionConfig::new().with_target_partitions(4);
    let ctx = StoreTestContext::setup_basic_with_config(Some(config)).await;
    let query = "CONSTRUCT { ?o ?p ?s } WHERE { ?s ?p ?o }";

    let (logical, physical) = ctx.get_query_plans(query).await;
    assert_plan_snapshot!(logical, @"
    DecodeObjectIds: columns=[object, predicate, subject]
      Aggregate: groupBy=[[subject, predicate, object]], aggr=[[]]
        SubstituteTripleTemplate: templates=[(o, p, s)]
          QuadPattern: triple_pattern=[?s ?p ?o]
    ");
    assert_plan_snapshot!(physical, @"
    DecodeObjectIdsExec: projections=[decode(subject) as subject, decode(predicate) as predicate, decode(object) as object]
      AggregateExec: mode=FinalPartitioned, gby=[subject@0 as subject, predicate@1 as predicate, object@2 as object], aggr=[]
        RepartitionExec: partitioning=Hash([subject@0, predicate@1, object@2], 4), input_partitions=4
          AggregateExec: mode=Partial, gby=[subject@0 as subject, predicate@1 as predicate, object@2 as object], aggr=[]
            RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
              SubstituteTripleTemplateExec: templates=[(o@2, p@1, s@0)]
                ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?s ?p ?o], blank_node_mode=Variable, file_groups={1 group: [[quad-tables/GPOS/<file>.parquet]]}, projection=[subject@1 as s, predicate@2 as p, object@3 as o], file_type=parquet
    ");
}
