use crate::common::StoreTestContext;
use rdf_fusion::common::config::{OptimizationLevel, RdfFusionOptions};
use rdf_fusion::common::{GraphName, NamedNode, Quad};
use rdf_fusion::execution::session_config_from_env_for_rdf_fusion;
use std::time::Duration;

/// A partitioned join does not read its right side for partitions with an empty left side. This must
/// not block a nested join that waits for all partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_joins_do_not_wait_for_skipped_partitions() {
    for level in [
        OptimizationLevel::None,
        OptimizationLevel::Default,
        OptimizationLevel::Full,
    ] {
        let mut options = RdfFusionOptions::default();
        options.execution.optimization_level = level;
        options.execution.small_scan_threshold = 0;
        let config = session_config_from_env_for_rdf_fusion()
            .unwrap()
            .with_target_partitions(3)
            .with_option_extension(options);
        let ctx = StoreTestContext::new_in_memory_with_config(config);
        let node = |name| NamedNode::new(format!("http://example.org/{name}")).unwrap();
        let quad = Quad::new(node("a"), node("p"), node("b"), GraphName::DefaultGraph);
        ctx.store.insert(quad.as_ref()).await.unwrap();

        let query = "PREFIX : <http://example.org/>
            SELECT * {
                ?o :p ?s
                OPTIONAL {
                    ?p ?z 7 . ?y :q ?z .
                    {
                        ?s ^(:r|:t) ?o . ?z :p ?s . ?s ?z ?x
                        FILTER(sameTerm(COALESCE(?o, STRAFTER(?z, ?s)), ?z))
                    }
                }
            }";
        let count =
            tokio::time::timeout(Duration::from_secs(60), ctx.count_solutions(query))
                .await
                .expect("The query must terminate");
        assert_eq!(count, 1);
    }
}
