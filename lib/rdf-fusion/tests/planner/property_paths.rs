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
          Filter: _source = Struct({term_type:0,value:http://example/s,data_type:,language_tag:})
            Values: (Struct({term_type:,value:,data_type:,language_tag:}), Struct({term_type:0,value:http://example/s,data_type:,language_tag:}), Struct({term_type:0,value:http://example/s,data_type:,language_tag:}))
          Filter: _source = Struct({term_type:0,value:http://example/s,data_type:,language_tag:})
            KleenePlusPath:
              Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _target
                Filter: predicate = Struct({term_type:0,value:http://example/p,data_type:,language_tag:})
                  QuadPattern: triple_pattern=[?subject ?predicate ?object]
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
        Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _target
          Filter: predicate = Struct({term_type:0,value:http://example/p,data_type:,language_tag:}) AND subject = Struct({term_type:0,value:http://example/a,data_type:,language_tag:}) AND object = Struct({term_type:0,value:http://example/b,data_type:,language_tag:})
            QuadPattern: triple_pattern=[?subject ?predicate ?object]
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
          Filter: _source = Struct({term_type:0,value:http://example/a,data_type:,language_tag:}) AND _target = Struct({term_type:0,value:http://example/a,data_type:,language_tag:})
            Values: (Struct({term_type:,value:,data_type:,language_tag:}), Struct({term_type:0,value:http://example/a,data_type:,language_tag:}), Struct({term_type:0,value:http://example/a,data_type:,language_tag:}))
          Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _target
            Filter: predicate = Struct({term_type:0,value:http://example/p,data_type:,language_tag:}) AND subject = Struct({term_type:0,value:http://example/a,data_type:,language_tag:}) AND object = Struct({term_type:0,value:http://example/a,data_type:,language_tag:})
              QuadPattern: triple_pattern=[?subject ?predicate ?object]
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
          Filter: _source = Struct({term_type:0,value:http://example/a,data_type:,language_tag:})
            Values: (Struct({term_type:,value:,data_type:,language_tag:}), Struct({term_type:0,value:http://example/a,data_type:,language_tag:}), Struct({term_type:0,value:http://example/a,data_type:,language_tag:}))
          Filter: _source = Struct({term_type:0,value:http://example/a,data_type:,language_tag:})
            KleenePlusPath:
              Aggregate: groupBy=[[_graph, _source, _target]], aggr=[[]]
                Union
                  Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, subject AS _target
                    QuadPattern: triple_pattern=[?subject ?predicate ?object], projection=[0]
                  Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, object AS _source, object AS _target
                    QuadPattern: triple_pattern=[?subject ?predicate ?object], projection=[2]
                  Projection: Struct({term_type:,value:,data_type:,language_tag:}) AS _graph, subject AS _source, object AS _target
                    Filter: predicate = Struct({term_type:0,value:http://example/p,data_type:,language_tag:})
                      QuadPattern: triple_pattern=[?subject ?predicate ?object]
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
                Filter: predicate = Struct({term_type:0,value:http://example/p,data_type:,language_tag:})
                  QuadPattern: graph_variable=?graph triple_pattern=[?subject ?predicate ?object], active_graph: Any Named Graph
    ");
}
