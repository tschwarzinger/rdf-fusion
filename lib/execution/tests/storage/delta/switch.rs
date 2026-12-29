//! Tests for switching a quad pattern scan of a Delta storage to another quad table at execution
//! time.

use crate::storage::delta::create_test_log_store;
use crate::storage::switch::{SwitchTest, quad, test_quads};
use insta::assert_snapshot;
use rdf_fusion_common::{GraphName, Literal, NamedNode, Quad};
use rdf_fusion_encoding::{QuadStorageEncodingName, quads_to_plain_term_dataframe};
use rdf_fusion_extensions::storage::{OptimizeMode, QuadStorage};
use rdf_fusion_storage_deltalake::{DeltaQuadsStorage, DeltaQuadsStorageBuilder};
use std::sync::Arc;
use url::Url;

#[tokio::test]
async fn test_switch_selective_join_switches_probe_scan() {
    let (env, _) = create_switch_test().await;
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
      [?author ex:name ?name] (filter: subject IN) -> [switched to Native(GSPO) for 3 values of subject, reading 3 instead of 197 pages]
    ");
    // The scanned bytes are not compared, as the Delta storage caches the data across queries.
    run.assert_decoded_fewer_rows_by(4);

    // Once the page index of the alternative table is cached, planning the alternative scan must
    // not read any data pages (key refinement is skipped during switching).
    let warmup = env
        .query("SELECT ?author ?name WHERE { ex:pub3 ex:authoredBy ?author . ?author ex:name ?name }")
        .reuse_metadata_cache()
        .run()
        .await;
    assert_eq!(warmup.result.solutions, run.result.solutions);
    let cached_run = env
        .query("SELECT ?author ?name WHERE { ex:pub3 ex:authoredBy ?author . ?author ex:name ?name }")
        .reuse_metadata_cache()
        .run()
        .await;
    assert_eq!(cached_run.result.solutions, run.result.solutions);
    assert_eq!(cached_run.result.switch_bytes_scanned_planning, 0);
}

#[tokio::test]
async fn test_switch_with_changeset_returns_same_solutions() {
    let (env, storage) = create_switch_test().await;
    // The quad tables are not updated with these changes. Hence, the changeset is applied on top
    // of the scan of the quad table.
    let author = "http://example.org/author99999";
    insert(
        &env,
        &storage,
        &[
            quad(
                "http://example.org/pub3",
                "http://example.org/authoredBy",
                author,
            ),
            Quad::new(
                NamedNode::new_unchecked(author),
                NamedNode::new_unchecked("http://example.org/name"),
                Literal::new_simple_literal("New Author"),
                GraphName::DefaultGraph,
            ),
        ],
    )
    .await;

    let run = env
        .query("SELECT ?author ?name WHERE { ex:pub3 ex:authoredBy ?author . ?author ex:name ?name }")
        .compare_with_baseline()
        .run()
        .await;

    assert_snapshot!(run.transcript(), @"
    solutions: 4 (matches baseline)
    joins:
      HashJoinExec (CollectLeft, on=[author])
    scans:
      [ex:pub3 ex:authoredBy ?author] (no dynamic filter) -> none
      [?author ex:name ?name] (no dynamic filter) -> none
    ");
    assert!(
        run.result
            .solutions
            .iter()
            .any(|solution| solution.contains("New Author")),
        "{:?}",
        run.result.solutions
    );
}

/// Creates a Delta storage with the quad tables GPOS, GSPO, and GOSP. The quad tables are up to
/// date with the log.
async fn create_switch_test() -> (SwitchTest, Arc<DeltaQuadsStorage>) {
    let context = SwitchTest::session_context();
    let log_store = create_test_log_store();
    context.runtime_env().register_object_store(
        &Url::parse("memory://").unwrap(),
        log_store.root_object_store(None),
    );
    let storage = Arc::new(
        DeltaQuadsStorageBuilder::new()
            .with_log_store(log_store)
            .with_encoding(QuadStorageEncodingName::String)
            .build()
            .await
            .unwrap(),
    );
    let test = SwitchTest::new(context, Arc::clone(&storage) as _);
    insert(&test, &storage, &test_quads()).await;
    storage
        .optimize(&test.writing_session().state(), OptimizeMode::Auto)
        .await
        .unwrap();
    (test, storage)
}

/// Inserts the `quads` into the Delta `storage`, without updating the quad tables.
async fn insert(test: &SwitchTest, storage: &DeltaQuadsStorage, quads: &[Quad]) {
    let session = test.writing_session();
    let df = quads_to_plain_term_dataframe(&session, quads);
    let transaction = storage.begin_transaction(&session.state()).await.unwrap();
    transaction.insert(df).await.unwrap();
    transaction.commit().await.unwrap();
}
