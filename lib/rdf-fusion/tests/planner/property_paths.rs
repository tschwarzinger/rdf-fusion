use super::StoreTestContext;
use crate::assert_plan_snapshot;

#[tokio::test]
async fn test_zero_or_more_fixed_start_plan() {
    let ctx = StoreTestContext::new_in_memory();
    let (logical, _) = ctx
        .get_query_plans("PREFIX : <http://example/> SELECT ?o WHERE { :s :p* ?o }")
        .await;
    assert_plan_snapshot!(logical, @"
    Projection: _target AS o
      Aggregate: groupBy=[[_graph, _source, _target]], aggr=[[]]
        Union
          Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, Struct({term_type:0,value:http://example/s,data_type:,language_tag:}) AS _source, Struct({term_type:0,value:http://example/s,data_type:,language_tag:}) AS _target
            EmptyRelation: rows=1
          Filter: _source = Struct({term_type:0,value:http://example/s,data_type:,language_tag:})
            KleenePlusPath:
              Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _target
                QuadPattern: triple_pattern=[?subject <http://example/p> ?object]
    ");
}

#[tokio::test]
async fn test_zero_or_one_both_endpoints_fixed_different_plan() {
    let ctx = StoreTestContext::new_in_memory();
    let (logical, _) = ctx
        .get_query_plans("PREFIX : <http://example/> ASK { :a :p? :b }")
        .await;
    assert_plan_snapshot!(logical, @"
    Projection:
      Aggregate: groupBy=[[_graph, _source, _target]], aggr=[[]]
        Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, Struct({term_type:0,value:http://example/a,data_type:,language_tag:}) AS _source, Struct({term_type:0,value:http://example/b,data_type:,language_tag:}) AS _target
          QuadPattern: triple_pattern=[<http://example/a> <http://example/p> <http://example/b>]
    ");
}

#[tokio::test]
async fn test_zero_or_one_both_endpoints_fixed_same_plan() {
    let ctx = StoreTestContext::new_in_memory();
    let (logical, _) = ctx
        .get_query_plans("PREFIX : <http://example/> ASK { :a :p? :a }")
        .await;
    assert_plan_snapshot!(logical, @"
    Projection:
      Aggregate: groupBy=[[_graph, _source, _target]], aggr=[[]]
        Union
          Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, Struct({term_type:0,value:http://example/a,data_type:,language_tag:}) AS _source, Struct({term_type:0,value:http://example/a,data_type:,language_tag:}) AS _target
            EmptyRelation: rows=1
          Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, Struct({term_type:0,value:http://example/a,data_type:,language_tag:}) AS _source, Struct({term_type:0,value:http://example/a,data_type:,language_tag:}) AS _target
            QuadPattern: triple_pattern=[<http://example/a> <http://example/p> <http://example/a>]
    ");
}

#[tokio::test]
async fn test_one_or_more_over_nullable_inner_path_plan() {
    let ctx = StoreTestContext::new_in_memory();
    let (logical, _) = ctx
        .get_query_plans("PREFIX : <http://example/> SELECT ?x WHERE { :a (:p?)+ ?x }")
        .await;
    assert_plan_snapshot!(logical, @"
    Projection: _target AS x
      Aggregate: groupBy=[[_graph, _source, _target]], aggr=[[]]
        Union
          Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, Struct({term_type:0,value:http://example/a,data_type:,language_tag:}) AS _source, Struct({term_type:0,value:http://example/a,data_type:,language_tag:}) AS _target
            EmptyRelation: rows=1
          Filter: _source = Struct({term_type:0,value:http://example/a,data_type:,language_tag:})
            KleenePlusPath:
              Aggregate: groupBy=[[_graph, _source, _target]], aggr=[[]]
                Union
                  Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, subject AS _target
                    QuadPattern: triple_pattern=[?subject ?predicate ?object], projection=[0]
                  Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, object AS _source, object AS _target
                    QuadPattern: triple_pattern=[?subject ?predicate ?object], projection=[2]
                  Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _target
                    QuadPattern: triple_pattern=[?subject <http://example/p> ?object]
    ");
}

#[tokio::test]
async fn test_zero_or_more_in_named_graph_var_plan() {
    let ctx = StoreTestContext::new_in_memory();
    let (logical, _) = ctx
        .get_query_plans(
            "PREFIX : <http://example/> SELECT ?g ?o WHERE { GRAPH ?g { :s :p* ?o } }",
        )
        .await;
    assert_plan_snapshot!(logical, @"
    Projection: _graph AS g, _target AS o
      Aggregate: groupBy=[[_graph, _source, _target]], aggr=[[]]
        Union
          Projection: _graph, Struct({term_type:0,value:http://example/s,data_type:,language_tag:}) AS _source, Struct({term_type:0,value:http://example/s,data_type:,language_tag:}) AS _target
            Aggregate: groupBy=[[_graph]], aggr=[[]]
              Projection: graph AS _graph
                QuadPattern: graph_variable=?graph triple_pattern=[?subject ?predicate ?object], active_graph: Any Named Graph , projection=[0]
          Filter: _source = Struct({term_type:0,value:http://example/s,data_type:,language_tag:})
            KleenePlusPath:
              Projection: graph AS _graph, subject AS _source, object AS _target
                QuadPattern: graph_variable=?graph triple_pattern=[?subject <http://example/p> ?object], active_graph: Any Named Graph
    ");
}

/// The zero-length path of a zero-or-one path with a constant start is the constant itself.
#[tokio::test]
async fn test_zero_or_one_with_bound_start_does_not_scan_all_nodes() {
    let ctx = StoreTestContext::new_in_memory();
    let (plan, _) = ctx
        .get_query_plans(
            "PREFIX : <http://example.com/>
             SELECT ?y WHERE { :a :q? ?y }",
        )
        .await;

    assert_plan_snapshot!(plan, @"
    Projection: _target AS y
      Aggregate: groupBy=[[_graph, _source, _target]], aggr=[[]]
        Union
          Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, Struct({term_type:0,value:http://example.com/a,data_type:,language_tag:}) AS _source, Struct({term_type:0,value:http://example.com/a,data_type:,language_tag:}) AS _target
            EmptyRelation: rows=1
          Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, Struct({term_type:0,value:http://example.com/a,data_type:,language_tag:}) AS _source, object AS _target
            QuadPattern: triple_pattern=[<http://example.com/a> <http://example.com/q> ?object]
    ");
}

/// Paths without closures are evaluated on object ids and only the result is decoded.
#[tokio::test]
async fn test_sequence_is_evaluated_on_object_ids() {
    let ctx = StoreTestContext::new().await;
    let (plan, _) = ctx
        .get_query_plans(
            "PREFIX : <http://example.com/>
             SELECT ?x ?y WHERE { ?x :p/(:q|:r) ?y }",
        )
        .await;

    assert_plan_snapshot!(plan, @"
    DecodeObjectIds: columns=[x, y]
      Projection: lhs._source AS x, rhs._target AS y
        Inner Join: lhs._target = rhs._source
          SubqueryAlias: lhs
            Projection: subject AS _source, object AS _target
              QuadPattern: triple_pattern=[?subject <http://example.com/p> ?object]
          SubqueryAlias: rhs
            Union
              Projection: subject AS _source, object AS _target
                QuadPattern: triple_pattern=[?subject <http://example.com/q> ?object]
              Projection: subject AS _source, object AS _target
                QuadPattern: triple_pattern=[?subject <http://example.com/r> ?object]
    ");
}

/// Closures without constants are evaluated on object ids and only the result is decoded.
#[tokio::test]
async fn test_closure_is_evaluated_on_object_ids() {
    let ctx = StoreTestContext::new().await;
    let (plan, _) = ctx
        .get_query_plans(
            "PREFIX : <http://example.com/>
             SELECT ?x ?y WHERE { ?x :q+ ?y }",
        )
        .await;

    assert_plan_snapshot!(plan, @"
    DecodeObjectIds: columns=[x, y]
      Projection: _source AS x, _target AS y
        KleenePlusPath:
          Projection: Int64(NULL) AS _graph, subject AS _source, object AS _target
            QuadPattern: triple_pattern=[?subject <http://example.com/q> ?object]
    ");
}

/// Constants cannot be encoded as object ids during planning. Hence, paths with a constant end
/// are evaluated in the plain term encoding.
#[tokio::test]
async fn test_path_with_constant_is_evaluated_on_plain_terms_for_object_ids() {
    let ctx = StoreTestContext::new().await;
    let (plan, _) = ctx
        .get_query_plans(
            "PREFIX : <http://example.com/>
             SELECT ?y WHERE { :a :p/:q? ?y }",
        )
        .await;

    assert_plan_snapshot!(plan, @"
    Projection: _target AS y
      Aggregate: groupBy=[[_graph, _source, _mid, _target]], aggr=[[]]
        Union
          Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, Struct({term_type:0,value:http://example.com/a,data_type:,language_tag:}) AS _source, object AS _mid, object AS _target
            DecodeObjectIds: columns=[object]
              QuadPattern: triple_pattern=[<http://example.com/a> <http://example.com/p> ?object]
          Projection: lhs._graph AS _graph, lhs._source AS _source, lhs._target AS _mid, rhs._target AS _target
            Inner Join: lhs._target = rhs._source
              SubqueryAlias: lhs
                Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, Struct({term_type:0,value:http://example.com/a,data_type:,language_tag:}) AS _source, object AS _target
                  DecodeObjectIds: columns=[object]
                    QuadPattern: triple_pattern=[<http://example.com/a> <http://example.com/p> ?object]
              SubqueryAlias: rhs
                Projection: subject AS _source, object AS _target
                  DecodeObjectIds: columns=[object, subject]
                    QuadPattern: triple_pattern=[?subject <http://example.com/q> ?object]
    ");
}

/// A zero-or-one path after a duplicate-free element is seeded with this element. Hence, there is
/// no need to scan all subjects and objects for the zero-length paths.
#[tokio::test]
async fn test_zero_or_one_in_sequence_is_seeded() {
    let ctx = StoreTestContext::new_in_memory();
    let (plan, _) = ctx
        .get_query_plans(
            "PREFIX : <http://example.com/>
             SELECT ?x ?y WHERE { ?x :p/:q? ?y }",
        )
        .await;

    assert_plan_snapshot!(plan, @"
    Projection: _source AS x, _target AS y
      Aggregate: groupBy=[[_graph, _source, _mid, _target]], aggr=[[]]
        Union
          Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _mid, object AS _target
            QuadPattern: triple_pattern=[?subject <http://example.com/p> ?object]
          Projection: lhs._graph AS _graph, lhs._source AS _source, lhs._target AS _mid, rhs._target AS _target
            Inner Join: lhs._target = rhs._source
              SubqueryAlias: lhs
                Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _target
                  QuadPattern: triple_pattern=[?subject <http://example.com/p> ?object]
              SubqueryAlias: rhs
                Projection: subject AS _source, object AS _target
                  QuadPattern: triple_pattern=[?subject <http://example.com/q> ?object]
    ");
}

/// A zero-or-more path after a duplicate-free element is seeded with this element, avoiding a
/// full-graph `zero_length_paths` scan.
#[tokio::test]
async fn test_zero_or_more_in_sequence_is_seeded() {
    let ctx = StoreTestContext::new_in_memory();
    let (plan, _) = ctx
        .get_query_plans(
            "PREFIX : <http://example.com/>
             SELECT ?x ?y WHERE { ?x :p/:q* ?y }",
        )
        .await;

    assert_plan_snapshot!(plan, @"
    Projection: _source AS x, _target AS y
      Aggregate: groupBy=[[_graph, _source, _mid, _target]], aggr=[[]]
        Union
          Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _mid, object AS _target
            QuadPattern: triple_pattern=[?subject <http://example.com/p> ?object]
          Projection: lhs._graph AS _graph, lhs._source AS _source, lhs._target AS _mid, rhs._target AS _target
            Inner Join: lhs._target = rhs._source
              SubqueryAlias: lhs
                Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _target
                  QuadPattern: triple_pattern=[?subject <http://example.com/p> ?object]
              SubqueryAlias: rhs
                Projection: _source, _target
                  KleenePlusPath:
                    Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _target
                      QuadPattern: triple_pattern=[?subject <http://example.com/q> ?object]
    ");
}
