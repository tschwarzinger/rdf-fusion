//! Tests for switching a quad pattern scan of a Parquet storage to another quad table at
//! execution time.

use crate::storage::switch::{SwitchTest, rdf_fusion_context, test_ntriples};
use datafusion::prelude::{SessionConfig, SessionContext};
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
            ParquetQuadScanExec: active_graph=Default Graph, triple_pattern=[?author <http://example.org/name> ?name], blank_node_mode=Variable, file_groups={1 group: [[dataset/gpos/[WRITE_ID]_0.parquet, dataset/gpos/[WRITE_ID]_1.parquet, dataset/gpos/[WRITE_ID]_2.parquet, dataset/gpos/[WRITE_ID]_3.parquet]]}, projection=[subject@1 as author, object@3 as name], file_type=parquet, predicate=DynamicFilter [ subject@1 >= <http://example.org/author00003> AND subject@1 <= <http://example.org/author05002> AND subject@1 IN (SET) ([<http://example.org/author00003>, <http://example.org/author01003>, <http://example.org/author05002>]) ], dynamic_rg_pruning=eligible, pruning_predicate=subject_null_count@1 != row_count@2 AND subject_max@0 >= <http://example.org/author00003> AND subject_null_count@1 != row_count@2 AND subject_min@3 <= <http://example.org/author05002> AND (subject_null_count@1 != row_count@2 AND subject_min@3 <= <http://example.org/author00003> AND <http://example.org/author00003> <= subject_max@0 OR subject_null_count@1 != row_count@2 AND subject_min@3 <= <http://example.org/author01003> AND <http://example.org/author01003> <= subject_max@0 OR subject_null_count@1 != row_count@2 AND subject_min@3 <= <http://example.org/author05002> AND <http://example.org/author05002> <= subject_max@0), required_guarantees=[subject in (<http://example.org/author00003>, <http://example.org/author01003>, <http://example.org/author05002>)], join_keys=[3 values of subject, scanning 20000 rows in 12 row groups], quad_table_switch=[switched to Native(GSPO) for 3 values of subject, reading 3 instead of 199 pages]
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
async fn test_join_keys_look_up_values_in_planned_table() {
    let env = create_switch_test().await;
    // The planned quad table of the probe side (GPOS) already sorts by the name. Hence, the scan
    // looks up the names in the planned quad table. The IN list contains the names of all 153
    // authors, but multiple authors share a name.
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
      [?other ex:name ?name] (filter: object IN) -> [kept: no other quad table supports lookups of the IN list]
    ");
    assert!(
        run.result
            .plan
            .contains("join_keys=[32 values of object, scanning 4191 rows"),
        "{}",
        run.result.plan
    );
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
      [?author ex:name ?name] (filter: subject IN) -> [kept: the planned scan reads only 199 pages for 100 values]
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
      [?author ex:name ?name] (filter: struct(subject, object) IN) -> [kept: the planned scan reads only 3 pages]
    ");
    // Without switching, the second scan of the names is still pruned with the join keys. Hence,
    // only the first scan reads fewer pages.
    run.assert_scanned_less_by(3);
    assert!(
        run.result.rows_decoded <= 1_000,
        "decoded {} rows",
        run.result.rows_decoded
    );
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
      [?author ex:name ?name] (filter: partitioned struct(subject, object) IN) -> [kept: the planned scan reads only 8 pages]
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

pub(super) async fn create_switch_test_with(
    ntriples: String,
    orders: &[&str],
) -> SwitchTest {
    create_test_in(SwitchTest::session_context(), ntriples, orders).await
}

async fn create_test_in(
    context: SessionContext,
    ntriples: String,
    orders: &[&str],
) -> SwitchTest {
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
async fn test_join_keys_prune_pages_of_planned_scan() {
    // 30 distinct names at the two ends of the 1,000 names in `test_ntriples()`. DataFusion only
    // prunes pages with up to 20 keys. Spanning both ends prevents pruning the pages in between
    // with the minimum and the maximum.
    let mut ntriples = test_ntriples();
    for name in (0..15).chain(985..1000) {
        ntriples.push_str(&format!(
            "<http://example.org/group30> <http://example.org/hasName> \"Name {name:04}\" .\n"
        ));
    }
    let sparql = "SELECT ?author ?name WHERE { ex:group30 ex:hasName ?name . ?author ex:name ?name }";

    // Without and with other quad tables to switch to. The planned quad table already sorts by the
    // name. Hence, no other scan is planned.
    for orders in [
        &["NATIVE(GPOS)"][..],
        &["NATIVE(GPOS)", "NATIVE(GSPO)", "NATIVE(GOSP)"],
    ] {
        let env = create_switch_test_with(ntriples.clone(), orders).await;
        let mut bytes_with_keys = 0;
        for max_in_list_size in ["20", "150"] {
            let run = env
                .query(sparql)
                .option(
                    "datafusion.execution.parquet.max_in_list_size",
                    max_in_list_size,
                )
                .run()
                .await;
            assert_eq!(run.result.solutions.len(), 600);
            assert_eq!(run.result.switch_bytes_scanned_planning, 0);
            // The 600 authors with these names, and the other rows of the pages at the edges.
            assert!(
                run.result.rows_decoded <= 1_000,
                "{orders:?}: decoded {} rows",
                run.result.rows_decoded
            );
            bytes_with_keys = run.result.bytes_scanned;
        }

        // Without the keys, almost all authors are scanned.
        let without_keys = env
            .query(sparql)
            .option(
                "datafusion.optimizer.hash_join_inlist_pushdown_max_distinct_values",
                "0",
            )
            .run()
            .await;
        assert_eq!(without_keys.result.solutions.len(), 600);
        assert!(bytes_with_keys * 5 < without_keys.result.bytes_scanned);
    }
}

#[tokio::test]
async fn test_join_keys_check_bloom_filters_only_for_few_keys() {
    // 70,000 authors in a single row group. The odd authors do not have a name. The names are not
    // ordered like the authors, so the statistics of GPOS cannot prune the authors.
    let mut ntriples = String::new();
    for i in 0..70_000 {
        let author = i * 2;
        let name = (i * 7919) % 70_000;
        ntriples.push_str(&format!(
            "<http://example.org/author{author:06}> <http://example.org/name> \"Name {name:05}\" .\n"
        ));
    }
    for num_authors in [2, 20] {
        for i in 0..num_authors {
            let author = 60_001 + i * 1_000;
            ntriples.push_str(&format!(
                "<http://example.org/pub{num_authors}> <http://example.org/authoredBy> <http://example.org/author{author:06}> .\n"
            ));
        }
    }
    let context = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(1)
            .set_bool("datafusion.execution.parquet.bloom_filter_on_write", true),
    );
    let env = create_test_in(context, ntriples, &["NATIVE(GPOS)"]).await;

    let run = async |publication: &str, bloom_filter_on_read: &'static str| {
        let run = env
            .query(&format!(
                "SELECT ?author ?name WHERE {{ \
                 ex:{publication} ex:authoredBy ?author . ?author ex:name ?name }}"
            ))
            .option(
                "datafusion.execution.parquet.bloom_filter_on_read",
                bloom_filter_on_read,
            )
            .run()
            .await;
        assert_eq!(run.result.solutions.len(), 0);
        run.result
    };

    // Checking two keys saves scanning the row group.
    let few_keys = run("pub2", "true").await;
    assert!(few_keys.rows_decoded < 100, "{}", few_keys.plan);
    let few_keys_disabled = run("pub2", "false").await;
    assert!(few_keys_disabled.rows_decoded >= 70_000);

    // With more keys, it is likely that the row group contains one of them. Hence, the Bloom
    // filters are not even read.
    let many_keys = run("pub20", "true").await;
    let many_keys_disabled = run("pub20", "false").await;
    assert_eq!(many_keys.bytes_scanned, many_keys_disabled.bytes_scanned);
}

#[tokio::test]
async fn test_switch_is_not_considered_for_small_scans() {
    // Only 20 pages of names.
    let ntriples = test_ntriples()
        .lines()
        .filter(|line| !line.contains("/name>") || line.contains("/author0"))
        .take(2_000)
        .chain(
            ["<http://example.org/pub1> <http://example.org/authoredBy> \
             <http://example.org/author00500> ."],
        )
        .map(|line| format!("{line}\n"))
        .collect::<String>();
    let env = create_switch_test_with(ntriples, &["NATIVE(GPOS)", "NATIVE(GSPO)"]).await;
    let run = env
        .query("SELECT ?author ?name WHERE { ex:pub1 ex:authoredBy ?author . ?author ex:name ?name }")
        .run()
        .await;
    assert_eq!(run.result.switch_bytes_scanned_planning, 0);
    assert_snapshot!(run.transcript(), @"
    solutions: 1
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:pub1 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: subject IN) -> [kept: the planned scan reads only 20 pages]
    ");
}

#[tokio::test]
async fn test_switch_is_not_considered_for_too_many_values() {
    // The authors are spread over all 20,000 authors, i.e., they do not share pages. The planned
    // scan reads the 200 pages of all names.
    let mut ntriples = test_ntriples();
    for num_authors in [40, 120] {
        for i in 0..num_authors {
            let author = i * (20_000 / num_authors);
            ntriples.push_str(&format!(
                "<http://example.org/group{num_authors}> <http://example.org/hasMember> <http://example.org/author{author:05}> .\n"
            ));
        }
    }
    let env = create_switch_test_with(ntriples, &["NATIVE(GPOS)", "NATIVE(GSPO)"]).await;
    let run = async |group: &str| {
        env.query(&format!(
            "SELECT ?author ?name WHERE {{ ex:{group} ex:hasMember ?author . ?author ex:name ?name }}"
        ))
        .run()
        .await
    };

    let few = run("group40").await;
    assert_snapshot!(few.transcript(), @"
    solutions: 40
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:group40 ex:hasMember ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: subject IN) -> [switched to Native(GSPO) for 40 values of subject, reading 40 instead of 199 pages]
    ");

    let many = run("group120").await;
    assert_eq!(many.result.switch_bytes_scanned_planning, 0);
    assert_snapshot!(many.transcript(), @"
    solutions: 120
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:group120 ex:hasMember ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (filter: subject IN) -> [kept: the planned scan reads only 199 pages for 120 values]
    ");
}
