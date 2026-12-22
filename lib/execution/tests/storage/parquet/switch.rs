//! Tests for switching a quad pattern scan of a Parquet storage to another quad table at
//! execution time.

use crate::storage::switch::{SwitchTest, rdf_fusion_context, test_ntriples};
use insta::assert_snapshot;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt, PutPayload};
use rdf_fusion_common::{GraphName, RdfInput, RdfSortOrder};
use rdf_fusion_encoding::QuadStorageEncodingName;
use rdf_fusion_storage::memory::MemoryQuadStorage;
use rdf_fusion_storage_parquet::{ParquetQuadStorage, RdfParquetLoader};
use std::sync::Arc;
use url::Url;

#[tokio::test]
async fn test_switch_selective_join_switches_probe_scan() {
    let env = create_switch_test().await;
    // Three authors. In GPOS (chosen for the pattern with only the predicate bound), the subjects
    // within the predicate are ordered by the name. Hence, GPOS cannot prune the authors.
    let run = env
        .query("SELECT ?author ?name WHERE { ex:pub3 ex:authoredBy ?author . ?author ex:name ?name }")
        .compare_with_baseline()
        .run()
        .await;

    assert_snapshot!(run.transcript(), @"
    solutions: 3 (matches baseline)
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:pub3 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: subject IN) -> [switched to Native(GSPO) for 3 values of subject, reading 3 instead of 199 pages]
    ");

    // By default, only the quad table and the estimated rows are shown.
    assert!(
        run.result
            .plan_default
            .contains("quad_table_switch=[Native(GSPO)]"),
        "{}",
        run.result.plan_default
    );
    // The alternative scan only reads the pages of the three authors. Planning it loads the
    // metadata of the GSPO file, which is reported in `switch_bytes_scanned_planning`.
    run.assert_scanned_less_by(4);
    let baseline = run.baseline.as_ref().unwrap();
    assert_eq!(
        run.result.bytes_scanned_planning,
        baseline.bytes_scanned_planning
    );
    assert!(run.result.switch_bytes_scanned_planning > 0);
    assert_eq!(baseline.switch_bytes_scanned_planning, 0);

    // Once the page index of the alternative table is cached, planning the alternative scan must
    // not read any data pages (key refinement is skipped during switching).
    let warmup = env
        .query("SELECT ?author ?name WHERE { ex:pub3 ex:authoredBy ?author . ?author ex:name ?name }")
        .reuse_metadata_cache()
        .run()
        .await;
    assert!(warmup.result.switch_bytes_scanned_planning > 0);
    let cached_run = env
        .query("SELECT ?author ?name WHERE { ex:pub3 ex:authoredBy ?author . ?author ex:name ?name }")
        .reuse_metadata_cache()
        .run()
        .await;
    assert_eq!(cached_run.result.solutions, run.result.solutions);
    assert_eq!(cached_run.result.switch_bytes_scanned_planning, 0);
    insta::with_settings!({filters => vec![(r"/[A-Za-z0-9]{16}_", "/[WRITE_ID]_")]}, {
        assert_snapshot!(run.result.plan_without_metrics, @"
        ProjectionExec: expr=[ENC_PT(author@0) as author, ENC_PT(name@1) as name]
          HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(author@0, author@0)], projection=[author@0, name@2]
            ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[<http://example.org/pub3> <http://example.org/authoredBy> ?author], blank_node_mode=Variable, file_groups={1 group: [[dataset/gspo/[WRITE_ID]_3.parquet]]}, projection=[object@3 as author], file_type=parquet
            ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?author <http://example.org/name> ?name], blank_node_mode=Variable, file_groups={1 group: [[dataset/gpos/[WRITE_ID]_0.parquet, dataset/gpos/[WRITE_ID]_1.parquet, dataset/gpos/[WRITE_ID]_2.parquet, dataset/gpos/[WRITE_ID]_3.parquet]]}, projection=[subject@1 as author, object@3 as name], file_type=parquet, predicate=DynamicFilter [ subject@1 >= <http://example.org/author00003> AND subject@1 <= <http://example.org/author05002> AND subject@1 IN (SET) ([<http://example.org/author00003>, <http://example.org/author01003>, <http://example.org/author05002>]) ], dynamic_rg_pruning=eligible, pruning_predicate=subject_null_count@1 != row_count@2 AND subject_max@0 >= <http://example.org/author00003> AND subject_null_count@1 != row_count@2 AND subject_min@3 <= <http://example.org/author05002> AND (subject_null_count@1 != row_count@2 AND subject_min@3 <= <http://example.org/author00003> AND <http://example.org/author00003> <= subject_max@0 OR subject_null_count@1 != row_count@2 AND subject_min@3 <= <http://example.org/author01003> AND <http://example.org/author01003> <= subject_max@0 OR subject_null_count@1 != row_count@2 AND subject_min@3 <= <http://example.org/author05002> AND <http://example.org/author05002> <= subject_max@0), required_guarantees=[subject in (<http://example.org/author00003>, <http://example.org/author01003>, <http://example.org/author05002>)], quad_table_switch=[switched to Native(GSPO) for 3 values of subject, reading 3 instead of 199 pages]
        ");
    });
}

#[tokio::test]
async fn test_switch_probe_scan_with_swapped_projection() {
    let env = create_switch_test().await;
    // The subquery of `FILTER EXISTS` renames its columns (e.g., `__inner__author`). The renaming
    // projection is swapped into the probe scan. The alternative scan must have the same columns.
    let run = env
        .query(
            "SELECT ?author WHERE { ex:pub3 ex:authoredBy ?author . \
             FILTER EXISTS { ?author ex:name ?name } }",
        )
        .compare_with_baseline()
        .run()
        .await;

    assert_snapshot!(run.transcript(), @"
    solutions: 3 (matches baseline)
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:pub3 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: subject IN) -> [switched to Native(GSPO) for 3 values of subject, reading 3 instead of 199 pages]
    ");
    assert!(
        run.result
            .plan_without_metrics
            .contains("projection=[subject@1 as __inner__author]"),
        "{}",
        run.result.plan_without_metrics
    );
    run.assert_scanned_less_by(4);
}

#[tokio::test]
async fn test_switch_looks_up_many_values_in_planned_table() {
    let env = create_switch_test().await;
    // The planned quad table of the probe side (GPOS) already sorts by the name. Still, the
    // planned scan cannot use the IN list of the authors' names: DataFusion's pruning ignores IN lists with
    // more than 20 values and only prunes with the minimum and the maximum. Hence, the scan looks
    // up the names in the planned quad table itself.
    let run = env
        .query(
            "SELECT ?other ?name WHERE { \
             ?pub ex:authoredBy ?author . ?author ex:name ?name . ?other ex:name ?name }",
        )
        .compare_with_baseline()
        .run()
        .await;

    assert_snapshot!(run.transcript(), @"
    solutions: 3060 (matches baseline)
    joins:
      HashJoinExec (CollectLeft, on=[name])
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [?pub ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: no IN list) -> [kept: the dynamic filter has no IN list]
      [?other ex:name ?name] (filter: object IN) -> [switched to Native(GPOS) for 153 values of object, reading 42 instead of 199 pages]
    ");
    // The bytes include the other scans, which do not change.
    run.assert_scanned_less_by(1);
}

#[tokio::test]
async fn test_switch_keeps_planned_scan_for_non_selective_join() {
    let env = create_switch_test().await;
    // 100 authors: the IN list is pushed down, but the authors are spread across the subjects.
    // Looking them up in GSPO reads a page for each author, which are not clearly fewer than the
    // pages of the planned scan.
    let run = env
        .query("SELECT ?author ?name WHERE { ex:pub100 ex:authoredBy ?author . ?author ex:name ?name }")
        .run()
        .await;

    assert_snapshot!(run.transcript(), @"
    solutions: 100
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:pub100 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: subject IN) -> [kept: Native(GSPO) reads 100 pages for 100 values, which are not clearly fewer than 199 pages]
    ");
    // By default, a kept quad table is not shown.
    assert!(
        !run.result.plan_default.contains("quad_table_switch"),
        "{}",
        run.result.plan_default
    );
}

#[tokio::test]
async fn test_switch_keeps_planned_scan_for_min_max_filter() {
    let env = create_switch_test().await;
    // With too many distinct values, the hash join only pushes down the minimum and the maximum
    // (and a hash table lookup). This never switches.
    let run = env
        .query("SELECT ?author ?name WHERE { ex:pub3 ex:authoredBy ?author . ?author ex:name ?name }")
        .option(
            "datafusion.optimizer.hash_join_inlist_pushdown_max_distinct_values",
            "1",
        )
        .run()
        .await;

    assert_snapshot!(run.transcript(), @"
    options: hash_join_inlist_pushdown_max_distinct_values=1
    solutions: 3
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:pub3 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: no IN list) -> [kept: the dynamic filter has no IN list]
    ");
}

#[tokio::test]
async fn test_switch_scan_without_dynamic_filter_is_unchanged() {
    let env = create_switch_test().await;

    let limit_run = env
        .query("SELECT ?author ?name WHERE { ?author ex:name ?name } LIMIT 5")
        .run()
        .await;
    assert_snapshot!(limit_run.transcript(), @"
    solutions: 5
    scans:
      [?author ex:name ?name] (no dynamic filter) -> none
    ");

    let disabled_run = env
        .query("SELECT ?author ?name WHERE { ex:pub3 ex:authoredBy ?author . ?author ex:name ?name }")
        .option("datafusion.optimizer.enable_dynamic_filter_pushdown", "false")
        .run()
        .await;
    assert_snapshot!(disabled_run.transcript(), @"
    options: enable_dynamic_filter_pushdown=false
    solutions: 3
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:pub3 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (no dynamic filter) -> none
    ");
}

#[tokio::test]
async fn test_switch_with_multiple_partitions() {
    let env = create_switch_test().await;
    // With multiple partitions, the hash join is partitioned. Its dynamic filter routes each row
    // to the IN list of its partition (CASE hash(author) % 4 WHEN 0 THEN .. END). The scan looks up
    // the union of the IN lists.
    let run = env
        .query("SELECT ?author ?name WHERE { ex:pub10 ex:authoredBy ?author . ?author ex:name ?name }")
        .option("datafusion.execution.target_partitions", "4")
        .compare_with_baseline()
        .run()
        .await;

    assert_snapshot!(run.transcript(), @"
    options: target_partitions=4
    solutions: 10 (matches baseline)
    joins:
      HashJoinExec (Partitioned, on=[author])
    scans:
      [ex:pub10 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: partitioned subject IN) -> [switched to Native(GSPO) for 10 values of subject, reading 8 instead of 199 pages]
    ");
    // The ten authors are spread across all four GSPO files.
    run.assert_scanned_less_by(2);
}

#[tokio::test]
async fn test_switch_multi_column_join_switches_probe_scan() {
    let env = create_switch_test().await;
    // The outer join matches on both `?author` and `?name`, so HashJoinExec pushes down a struct
    // IN list: `struct(subject, object) IN (SET) ([{c0:..., c1:...}, ...])`.
    let run = env
        .query(
            "SELECT ?author ?name WHERE { \
             { ex:pub3 ex:authoredBy ?author . ?author ex:name ?name } \
             ?author ex:name ?name }",
        )
        .compare_with_baseline()
        .run()
        .await;

    assert_snapshot!(run.transcript(), @"
    solutions: 3 (matches baseline)
    joins:
      HashJoinExec (CollectLeft, on=[author, name])
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:pub3 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: subject IN) -> [switched to Native(GSPO) for 3 values of subject, reading 3 instead of 199 pages]
      [?author ex:name ?name] (filter: struct(subject, object) IN) -> [switched to Native(GPOS) for 2 values of object, reading 2 instead of 199 pages]
    ");
    run.assert_scanned_less_by(4);
}

#[tokio::test]
async fn test_switch_multi_column_join_with_multiple_partitions() {
    let env = create_switch_test().await;
    let run = env
        .query(
            "SELECT ?author ?name WHERE { \
             { ex:pub10 ex:authoredBy ?author . ?author ex:name ?name } \
             ?author ex:name ?name }",
        )
        .option("datafusion.execution.target_partitions", "4")
        .option(
            "datafusion.optimizer.hash_join_single_partition_threshold",
            "0",
        )
        .option(
            "datafusion.optimizer.hash_join_single_partition_threshold_rows",
            "0",
        )
        .compare_with_baseline()
        .run()
        .await;

    assert_snapshot!(run.transcript(), @"
    options: target_partitions=4, hash_join_single_partition_threshold=0, hash_join_single_partition_threshold_rows=0
    solutions: 10 (matches baseline)
    joins:
      HashJoinExec (Partitioned, on=[author, name])
      HashJoinExec (Partitioned, on=[author])
    scans:
      [ex:pub10 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: partitioned subject IN) -> [switched to Native(GSPO) for 10 values of subject, reading 8 instead of 199 pages]
      [?author ex:name ?name] (filter: partitioned struct(subject, object) IN) -> [switched to Native(GPOS) for 5 values of object, reading 7 instead of 199 pages]
    ");
}

#[tokio::test]
async fn test_switch_preserves_pushed_down_filters() {
    let env = create_switch_test().await;

    // Both queries have a FILTER that simplifies to a non-UDF expression, so DataFusion pushes it
    // into the probe ParquetQuadScanExec and eliminates the FilterExec. Switching the probe scan
    // to Native(GSPO) must preserve those pushed-down filters.
    let run = env
        .query(
            "SELECT ?author ?name WHERE { \
             ex:pub3 ex:authoredBy ?author . \
             ?author ex:name ?name . \
             FILTER(?name = ex:not-a-name) }",
        )
        .compare_with_baseline()
        .run()
        .await;
    assert!(!run.result.plan_without_metrics.contains("FilterExec"));
    assert_snapshot!(run.transcript(), @"
    solutions: 0 (matches baseline)
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:pub3 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: subject IN) -> [switched to Native(GSPO) for 3 values of subject, reading 3 instead of 199 pages]
    ");

    let run = env
        .query(
            "SELECT ?author ?name WHERE { \
             ex:pub3 ex:authoredBy ?author . \
             ?author ex:name ?name . \
             FILTER(?author = ex:author05002 || ?name = ex:not-a-name) }",
        )
        .compare_with_baseline()
        .run()
        .await;
    assert!(!run.result.plan_without_metrics.contains("FilterExec"));
    assert_snapshot!(run.transcript(), @"
    solutions: 1 (matches baseline)
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:pub3 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: subject IN) -> [switched to Native(GSPO) for 3 values of subject, reading 3 instead of 199 pages]
    ");
}

#[tokio::test]
async fn test_switch_multi_partition_counts_pages_once() {
    let env = create_switch_test().await;
    // The planned GPOS scan has 4 files and is repartitioned to 8 partitions. Splitting by
    // remaining row groups must not duplicate the access plan across partitions, so the switch
    // still counts the exact same 199 planned pages as with 1 partition.
    let run = env
        .query("SELECT ?author ?name WHERE { ex:pub3 ex:authoredBy ?author . ?author ex:name ?name }")
        .option("datafusion.execution.target_partitions", "8")
        .option("datafusion.optimizer.repartition_file_min_size", "1")
        .compare_with_baseline()
        .run()
        .await;

    assert!(
        run.result
            .plan_without_metrics
            .contains("file_groups={8 groups:"),
        "{}",
        run.result.plan_without_metrics
    );
    assert_snapshot!(run.transcript(), @"
    options: target_partitions=8, repartition_file_min_size=1
    solutions: 3 (matches baseline)
    joins:
      HashJoinExec (Partitioned, on=[author])
    scans:
      [ex:pub3 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: subject IN) -> [switched to Native(GSPO) for 3 values of subject, reading 3 instead of 199 pages]
    ");
}

/// Creates a Parquet dataset with the quad tables GPOS, GSPO, and GOSP in an in-memory object
/// store.
async fn create_switch_test() -> SwitchTest {
    create_switch_test_with(
        test_ntriples(),
        &["NATIVE(GPOS)", "NATIVE(GSPO)", "NATIVE(GOSP)"],
    )
    .await
}

async fn create_switch_test_with(ntriples: String, orders: &[&str]) -> SwitchTest {
    let context = SwitchTest::session_context();
    let store = Arc::new(InMemory::new());
    context
        .runtime_env()
        .object_store_registry
        .register_store(&Url::parse("memory:///").unwrap(), Arc::clone(&store) as _);
    store
        .put(&Path::from("input.nt"), PutPayload::from(ntriples))
        .await
        .unwrap();

    let dummy_storage = Arc::new(MemoryQuadStorage::new());
    let loading_context = rdf_fusion_context(&context, dummy_storage, &[]);
    let output_url = Url::parse("memory:///dataset/").unwrap();
    let loader = RdfParquetLoader::try_new(
        loading_context.session_context().clone(),
        loading_context.create_view(),
        QuadStorageEncodingName::String,
        orders
            .iter()
            .map(|order| order.parse::<RdfSortOrder>().unwrap())
            .collect(),
    )
    .unwrap();
    let input = RdfInput::try_new(
        Url::parse("memory:///input.nt").unwrap(),
        GraphName::DefaultGraph,
    )
    .unwrap();
    loader.load(input, output_url.clone()).await.unwrap();

    let storage = Arc::new(
        ParquetQuadStorage::builder(output_url)
            .with_encoding(QuadStorageEncodingName::String)
            .build(&context.state())
            .await
            .unwrap(),
    );
    SwitchTest::new(context, storage)
}

#[tokio::test]
async fn test_switch_single_table_prunes_medium_in_list_without_switching() {
    // 30 distinct names at the two ends of the 1,000 names in `test_ntriples()` (between
    // DataFusion's default `max_in_list_size` of 20 and RDF Fusion's default of 150). Spanning
    // both ends prevents min/max range pruning from skipping the middle row groups.
    let mut ntriples = test_ntriples();
    for name in (0..15).chain(985..1000) {
        ntriples.push_str(&format!(
            "<http://example.org/group30> <http://example.org/hasName> \"Name {name:04}\" .\n"
        ));
    }
    let sparql = "SELECT ?author ?name WHERE { ex:group30 ex:hasName ?name . ?author ex:name ?name }";

    // On a single-table store (`QuadTableSwitch` is not attached), raising `max_in_list_size` to
    // 150 lets DataFusion's Parquet pruning use the 30-value IN list directly on open.
    let single_table = create_switch_test_with(ntriples.clone(), &["NATIVE(GPOS)"]).await;
    let pruned = single_table
        .query(sparql)
        .option("datafusion.execution.parquet.max_in_list_size", "150")
        .run()
        .await;
    let unpruned = single_table
        .query(sparql)
        .option("datafusion.execution.parquet.max_in_list_size", "20")
        .run()
        .await;
    assert_eq!(pruned.result.solutions.len(), 600);
    assert_eq!(pruned.result.solutions, unpruned.result.solutions);
    assert!(
        pruned.result.bytes_scanned * 3 < unpruned.result.bytes_scanned,
        "expected pruning on open with 30 keys: pruned={} bytes, unpruned={} bytes",
        pruned.result.bytes_scanned,
        unpruned.result.bytes_scanned
    );

    // On a multi-table store, `QuadTableSwitch` reads `max_in_list_size` so it skips the needless
    // second planning step at 150, while still switching when the user lowers it to 20.
    let multi_table = create_switch_test_with(
        ntriples,
        &["NATIVE(GPOS)", "NATIVE(GSPO)", "NATIVE(GOSP)"],
    )
    .await;
    let kept = multi_table
        .query(sparql)
        .option("datafusion.execution.parquet.max_in_list_size", "150")
        .compare_with_baseline()
        .run()
        .await;
    assert_eq!(kept.result.solutions, pruned.result.solutions);
    assert_eq!(kept.result.switch_bytes_scanned_planning, 0);
    assert!(
        kept.result
            .plan
            .contains("no quad table supports lookups of the IN list"),
        "{}",
        kept.result.plan
    );

    let lowered = multi_table
        .query(sparql)
        .option("datafusion.execution.parquet.max_in_list_size", "20")
        .run()
        .await;
    assert_eq!(lowered.result.solutions, pruned.result.solutions);
    assert!(
        lowered
            .result
            .plan_default
            .contains("quad_table_switch=[Native(GPOS)]"),
        "{}",
        lowered.result.plan_default
    );
}
