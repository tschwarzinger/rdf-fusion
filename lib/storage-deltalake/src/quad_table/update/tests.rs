use super::DeltaStorageQuadTableUpdater;
use crate::compaction::CompactionMode;
use crate::log::DeltaStorageLogVersionRange;
use crate::{DeltaQuadsStorage, DeltaQuadsStorageBuilder, LoadMode};
use datafusion::prelude::{SessionConfig, SessionContext};
use deltalake::DeltaTable;
use deltalake::logstore::{IORuntime, StorageConfig, logstore_with};
use object_store::local::LocalFileSystem;
use rdf_fusion_common::config::{DeltaStorageOptions, RdfFusionOptions};
use rdf_fusion_common::quads::COL_GRAPH;
use rdf_fusion_common::{GraphName, NamedNode, Quad};
use rdf_fusion_encoding::{QuadStorageEncodingName, quads_to_plain_term_dataframe};
use rdf_fusion_extensions::storage::{OptimizeMode, QuadStorage};
use rdf_fusion_storage::quad_tables::QuadTableName;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::runtime::Handle;
use url::Url;

struct TestStorage {
    _dir: TempDir,
    url: Url,
    ctx: SessionContext,
    storage: DeltaQuadsStorage,
}

impl TestStorage {
    async fn new(quad_tables: Vec<QuadTableName>) -> Self {
        Self::with_options(quad_tables, |_| {}).await
    }

    async fn with_options(
        quad_tables: Vec<QuadTableName>,
        customize_delta: impl FnOnce(&mut DeltaStorageOptions),
    ) -> Self {
        Self::with_config(
            SessionConfig::default().with_target_partitions(2),
            quad_tables,
            customize_delta,
        )
        .await
    }

    async fn with_config(
        mut config: SessionConfig,
        quad_tables: Vec<QuadTableName>,
        customize_delta: impl FnOnce(&mut DeltaStorageOptions),
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let url = Url::from_directory_path(dir.path()).unwrap();
        let store = Arc::new(LocalFileSystem::new());
        let log_store = logstore_with(
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
            &url,
            StorageConfig::default().with_io_runtime(IORuntime::RT(Handle::current())),
        )
        .unwrap();

        let mut rdf_options = RdfFusionOptions::default();
        customize_delta(&mut rdf_options.storage.delta);
        config.options_mut().extensions.insert(rdf_options);

        let ctx = SessionContext::new_with_config(config);
        ctx.runtime_env().register_object_store(&url, store);

        let storage = DeltaQuadsStorageBuilder::new()
            .with_log_store(log_store)
            .with_load_mode(LoadMode::Load(Box::new(ctx.state())))
            .with_encoding(QuadStorageEncodingName::PlainTerm)
            .with_quad_tables(quad_tables)
            .build()
            .await
            .unwrap();

        Self {
            _dir: dir,
            url,
            ctx,
            storage,
        }
    }

    async fn reload(&self) -> DeltaQuadsStorage {
        let log_store = logstore_with(
            Arc::new(LocalFileSystem::new()) as Arc<dyn object_store::ObjectStore>,
            &self.url,
            StorageConfig::default().with_io_runtime(IORuntime::RT(Handle::current())),
        )
        .unwrap();
        DeltaQuadsStorageBuilder::new()
            .with_log_store(log_store)
            .with_load_mode(LoadMode::Load(Box::new(self.ctx.state())))
            .build()
            .await
            .unwrap()
    }

    async fn insert(&self, quads: &[Quad]) {
        let tx = self
            .storage
            .begin_transaction(&self.ctx.state())
            .await
            .unwrap();
        tx.insert(quads_to_plain_term_dataframe(&self.ctx, quads))
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    async fn optimize(&self, mode: OptimizeMode) {
        self.storage
            .optimize(&self.ctx.state(), mode)
            .await
            .unwrap();
    }

    async fn compact(&self, quad_table_idx: usize, mode: CompactionMode) {
        self.storage.quad_tables()[quad_table_idx]
            .compact(&self.ctx.state(), mode)
            .await
            .unwrap();
    }

    async fn insert_and_optimize(&self, quads: &[Quad]) {
        self.insert(quads).await;
        self.optimize(OptimizeMode::Auto).await;
    }

    async fn remove_and_optimize(&self, quads: &[Quad]) {
        let tx = self
            .storage
            .begin_transaction(&self.ctx.state())
            .await
            .unwrap();
        tx.remove(quads_to_plain_term_dataframe(&self.ctx, quads))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        self.optimize(OptimizeMode::Auto).await;
    }

    async fn clear_graphs_and_optimize(&self, graphs: &[Option<&str>]) {
        let dummy_quads: Vec<Quad> = graphs
            .iter()
            .map(|g| quad(*g, "http://ex/s", "http://ex/p", "http://ex/o"))
            .collect();
        let df = quads_to_plain_term_dataframe(&self.ctx, &dummy_quads)
            .select_columns(&[COL_GRAPH])
            .unwrap();
        let tx = self
            .storage
            .begin_transaction(&self.ctx.state())
            .await
            .unwrap();
        tx.clear_graph(df).await.unwrap();
        tx.commit().await.unwrap();
        self.optimize(OptimizeMode::Auto).await;
    }

    async fn active_file_paths(&self, quad_table_idx: usize) -> Vec<String> {
        self.storage.quad_tables()[quad_table_idx]
            .snapshot()
            .await
            .unwrap()
            .active_files()
            .iter()
            .map(|f| f.path.clone())
            .collect()
    }

    async fn dv_cardinality(&self, quad_table_idx: usize, path: &str) -> Option<i64> {
        self.storage.quad_tables()[quad_table_idx]
            .snapshot()
            .await
            .unwrap()
            .active_files()
            .iter()
            .find(|f| f.path == path)
            .and_then(|f| f.deletion_vector.as_ref())
            .map(|dv| dv.cardinality)
    }

    async fn has_any_dv(&self, quad_table_idx: usize) -> bool {
        self.storage.quad_tables()[quad_table_idx]
            .snapshot()
            .await
            .unwrap()
            .active_files()
            .iter()
            .any(|f| f.deletion_vector.is_some())
    }

    async fn log_transaction_version(&self, quad_table_idx: usize) -> u64 {
        self.storage.quad_tables()[quad_table_idx]
            .snapshot()
            .await
            .unwrap()
            .log_transaction_version()
    }

    async fn assert_valid_quad_count(&self, expected: usize) {
        self.assert_storage_valid_quad_count(&self.storage, expected)
            .await;
    }

    async fn assert_storage_valid_quad_count(
        &self,
        storage: &DeltaQuadsStorage,
        expected: usize,
    ) {
        storage.validate(&self.ctx.state()).await.unwrap();
        let count = storage
            .snapshot()
            .await
            .unwrap()
            .len(&self.ctx.state())
            .await
            .unwrap();
        assert_eq!(count, expected);
    }

    /// Applies pending log changes to quad table 0 using an explicit `max_chunk_bytes` limit
    /// and returns a freshly reloaded [`DeltaQuadsStorage`] reflecting the commit.
    async fn apply_update_with_max_chunk_bytes(
        &self,
        max_chunk_bytes: usize,
    ) -> DeltaQuadsStorage {
        let qt = &self.storage.quad_tables()[0];
        let snap = qt.snapshot().await.unwrap();
        let mut delta_table = DeltaTable::new(Arc::clone(snap.log_store()));
        delta_table.load().await.unwrap();

        let range = DeltaStorageLogVersionRange::new_unchecked(
            snap.log_transaction_version(),
            self.storage.log().version().await,
        );
        let changeset = self
            .storage
            .log()
            .compute_changeset(&self.ctx.state(), range)
            .await
            .unwrap();

        Box::pin(
            DeltaStorageQuadTableUpdater::new(
                snap,
                delta_table,
                changeset,
                self.ctx.state(),
            )
            .with_max_chunk_bytes(max_chunk_bytes)
            .apply_update(),
        )
        .await
        .unwrap();

        self.reload().await
    }
}

fn quad(g: Option<&str>, s: &str, p: &str, o: &str) -> Quad {
    let graph = match g {
        None => GraphName::DefaultGraph,
        Some(iri) => GraphName::NamedNode(NamedNode::new_unchecked(iri)),
    };
    Quad::new(
        NamedNode::new_unchecked(s),
        NamedNode::new_unchecked(p),
        NamedNode::new_unchecked(o),
        graph,
    )
}

fn seq_quads(graph: Option<&str>, indices: impl IntoIterator<Item = usize>) -> Vec<Quad> {
    indices
        .into_iter()
        .map(|i| {
            quad(
                graph,
                &format!("http://ex/s{i:02}"),
                "http://ex/p",
                &format!("http://ex/o{i:02}"),
            )
        })
        .collect()
}

#[tokio::test]
async fn incremental_add_appends_without_rewriting_base_file() {
    let env = TestStorage::new(vec![QuadTableName::GSPO, QuadTableName::GPOS]).await;

    env.insert_and_optimize(&seq_quads(None, [1, 5])).await;
    let base_files = env.active_file_paths(0).await;
    assert_eq!(base_files.len(), 1);

    // Overlapping addition must append a new file without rewriting the base file.
    env.insert_and_optimize(&seq_quads(None, [3])).await;

    let files_after = env.active_file_paths(0).await;
    assert_eq!(files_after.len(), 2);
    assert!(files_after.contains(&base_files[0]));
    env.assert_valid_quad_count(3).await;
}

#[tokio::test]
async fn incremental_add_drops_existing_and_intra_batch_duplicates() {
    let env = TestStorage::new(vec![QuadTableName::GSPO, QuadTableName::GPOS]).await;

    let q1 = quad(None, "http://ex/s1", "http://ex/p", "http://ex/o1");
    let q2 = quad(
        Some("http://ex/g1"),
        "http://ex/s2",
        "http://ex/p",
        "http://ex/o2",
    );
    let q3 = quad(None, "http://ex/s3", "http://ex/p", "http://ex/o3");
    let q4 = quad(
        Some("http://ex/g1"),
        "http://ex/s4",
        "http://ex/p",
        "http://ex/o4",
    );

    env.insert_and_optimize(&[q1.clone(), q2.clone()]).await;

    // Contains: duplicate default-graph quad (NULL graph), duplicate named-graph quad,
    // intra-batch duplicate, and 2 genuinely new quads.
    env.insert_and_optimize(&[q1, q2, q3.clone(), q3, q4]).await;

    env.assert_valid_quad_count(4).await;
}

#[tokio::test]
async fn incremental_add_writes_no_files_when_all_quads_already_exist() {
    let env = TestStorage::new(vec![QuadTableName::GSPO]).await;

    let initial = [
        quad(None, "http://ex/s1", "http://ex/p", "http://ex/o1"),
        quad(
            Some("http://ex/g1"),
            "http://ex/s2",
            "http://ex/p",
            "http://ex/o2",
        ),
    ];
    env.insert_and_optimize(&initial).await;
    let files_before = env.active_file_paths(0).await;

    // Re-inserting only already-present quads writes 0 new files and advances log version.
    env.insert_and_optimize(&initial).await;
    assert_eq!(env.active_file_paths(0).await, files_before);
    assert_eq!(env.log_transaction_version(0).await, 2);
    env.assert_valid_quad_count(2).await;
}

#[tokio::test]
async fn incremental_add_triggers_minor_compaction_at_tier_threshold() {
    let env = TestStorage::new(vec![QuadTableName::GSPO, QuadTableName::GPOS]).await;

    for i in 1..=3 {
        env.insert_and_optimize(&seq_quads(None, [i])).await;
        assert_eq!(env.active_file_paths(0).await.len(), i);
    }

    // 4th small file hits DEFAULT_MIN_FILES_PER_TIER (= 4) and compacts down to 1 file.
    env.insert_and_optimize(&seq_quads(None, [4])).await;
    assert_eq!(env.active_file_paths(0).await.len(), 1);
    assert_eq!(env.active_file_paths(1).await.len(), 1);
    env.assert_valid_quad_count(4).await;
}

#[tokio::test]
async fn optimize_full_compacts_when_quad_tables_are_up_to_date() {
    let env = TestStorage::new(vec![QuadTableName::GSPO, QuadTableName::GPOS]).await;

    // Two small writes with Auto leave 2 active files per quad table (below minor threshold),
    // and quad tables are already at the latest log version.
    for i in 1..=2 {
        env.insert_and_optimize(&seq_quads(None, [i])).await;
    }
    assert_eq!(env.active_file_paths(0).await.len(), 2);
    assert_eq!(env.active_file_paths(1).await.len(), 2);

    // Auto optimize again while up-to-date is a no-op because file count is below threshold.
    env.optimize(OptimizeMode::Auto).await;
    assert_eq!(env.active_file_paths(0).await.len(), 2);
    assert_eq!(env.active_file_paths(1).await.len(), 2);

    // Full optimize compacts all files into 1 file per quad table even with no new log writes.
    env.optimize(OptimizeMode::Full).await;
    assert_eq!(env.active_file_paths(0).await.len(), 1);
    assert_eq!(env.active_file_paths(1).await.len(), 1);
    env.assert_valid_quad_count(2).await;
}

#[tokio::test]
async fn incremental_add_streams_across_multiple_memory_bounded_chunks() {
    // `batch_size(2)` emits 2 rows per batch, and `max_chunk_bytes = 1` flushes every batch
    // as its own chunk -> the 10 incoming quads are processed in 5 separate chunks.
    let env = TestStorage::with_config(
        SessionConfig::default()
            .with_target_partitions(2)
            .with_batch_size(2),
        vec![QuadTableName::GSPO],
        |_| {},
    )
    .await;

    // Base table has 5 even subjects: s00, s02, s04, s06, s08 (1 file).
    env.insert_and_optimize(&seq_quads(None, [0, 2, 4, 6, 8]))
        .await;

    // Insert s00..s09 (5 duplicates of base + 5 new odd subjects) and apply with 1-byte chunks.
    env.insert(&seq_quads(None, 0..10)).await;
    let reloaded = env.apply_update_with_max_chunk_bytes(1).await;

    // All 5 chunks share one DeltaWriter -> 1 base file + 1 net-new file, 10 unique quads.
    let active_files = reloaded.quad_tables()[0]
        .snapshot()
        .await
        .unwrap()
        .active_files()
        .len();
    assert_eq!(active_files, 2);
    env.assert_storage_valid_quad_count(&reloaded, 10).await;
}

#[tokio::test]
async fn incremental_remove_writes_deletion_vector_without_rewriting_parquet() {
    let env = TestStorage::new(vec![QuadTableName::GSPO, QuadTableName::GPOS]).await;

    let quads = seq_quads(None, 1..=10);
    env.insert_and_optimize(&quads).await;
    let files_before = env.active_file_paths(0).await;
    assert_eq!(files_before.len(), 1);

    // Removing 1 of 10 quads (10% < default 20%) attaches a DV without rewriting Parquet.
    env.remove_and_optimize(&quads[3..4]).await;

    assert_eq!(env.active_file_paths(0).await, files_before);
    assert_eq!(env.dv_cardinality(0, &files_before[0]).await, Some(1));
    env.assert_valid_quad_count(9).await;
}

#[tokio::test]
async fn incremental_remove_then_reinsert_same_quad() {
    let env = TestStorage::new(vec![QuadTableName::GSPO]).await;

    let quads = seq_quads(None, 1..=10);
    env.insert_and_optimize(&quads).await;
    let base_file = env.active_file_paths(0).await[0].clone();

    // Remove 1 of 10 (10% < 20%) via DV, then re-insert it: anti-join must respect the DV
    // and append a new file while the base file keeps its DV.
    env.remove_and_optimize(&quads[..1]).await;
    assert_eq!(env.dv_cardinality(0, &base_file).await, Some(1));
    env.assert_valid_quad_count(9).await;

    env.insert_and_optimize(&quads[..1]).await;
    let files_after = env.active_file_paths(0).await;
    assert_eq!(files_after.len(), 2);
    assert_eq!(env.dv_cardinality(0, &base_file).await, Some(1));
    env.assert_valid_quad_count(10).await;
}

#[tokio::test]
async fn incremental_remove_drops_file_when_all_rows_deleted() {
    let env = TestStorage::new(vec![QuadTableName::GSPO]).await;

    let quads = seq_quads(None, 1..=2);
    env.insert_and_optimize(&quads).await;
    assert_eq!(env.active_file_paths(0).await.len(), 1);

    env.remove_and_optimize(&quads).await;
    assert!(env.active_file_paths(0).await.is_empty());
    env.assert_valid_quad_count(0).await;
}

#[tokio::test]
async fn incremental_remove_rewrites_file_at_write_rewrite_threshold() {
    let env = TestStorage::new(vec![QuadTableName::GSPO]).await;

    let quads = seq_quads(None, 1..=10);
    env.insert_and_optimize(&quads).await;
    let files_before = env.active_file_paths(0).await;
    assert_eq!(files_before.len(), 1);

    // Deleting 2 of 10 rows (20% == default write rewrite threshold) rewrites cleanly.
    env.remove_and_optimize(&quads[..2]).await;
    let files_after = env.active_file_paths(0).await;
    assert_eq!(files_after.len(), 1);
    assert_ne!(files_after[0], files_before[0]);
    assert!(!env.has_any_dv(0).await);
    env.assert_valid_quad_count(8).await;
}

#[tokio::test]
async fn disabled_deletion_vectors_rewrites_affected_files_and_preserves_legacy_protocol()
{
    let env = TestStorage::with_options(vec![QuadTableName::GSPO], |opts| {
        opts.enable_deletion_vectors = false;
    })
    .await;

    let qt = &env.storage.quad_tables()[0];
    assert!(!qt.deletion_vectors_enabled().await.unwrap());

    // Legacy protocol versions should be preserved (no reader/writer deletionVectors feature).
    let snap = qt.snapshot().await.unwrap();
    let protocol = snap.eager_snapshot().protocol();
    assert!(protocol.reader_features().is_none_or(|f| {
        !f.iter()
            .any(|feat| format!("{feat:?}").contains("DeletionVectors"))
    }));

    // File 1: g1 (10 quads); File 2: g2 (10 quads).
    let g1_quads = seq_quads(Some("http://ex/g1"), 1..=10);
    let g2_quads = seq_quads(Some("http://ex/g2"), 1..=10);
    env.insert_and_optimize(&g1_quads).await;
    let g1_file = env.active_file_paths(0).await[0].clone();
    env.insert_and_optimize(&g2_quads).await;
    let g2_file = env
        .active_file_paths(0)
        .await
        .into_iter()
        .find(|p| p != &g1_file)
        .unwrap();

    // Reload and verify setting persisted in Delta metadata.
    let reloaded = env.reload().await;
    assert!(
        !reloaded.quad_tables()[0]
            .deletion_vectors_enabled()
            .await
            .unwrap()
    );

    // Remove 1 of 10 quads from g1 (10%): with DVs disabled, g1_file is rewritten cleanly
    // without a DV, while untouched g2_file stays intact.
    env.remove_and_optimize(&g1_quads[..1]).await;

    let files_after = env.active_file_paths(0).await;
    assert_eq!(files_after.len(), 2);
    assert!(files_after.contains(&g2_file));
    assert!(!files_after.contains(&g1_file));
    assert!(!env.has_any_dv(0).await);
    env.assert_valid_quad_count(19).await;
}

#[tokio::test]
async fn major_compaction_purges_disjoint_file_above_compaction_dv_threshold() {
    // Write threshold 50%, compaction threshold 10%.
    let env = TestStorage::with_options(vec![QuadTableName::GSPO], |opts| {
        opts.deletion_vector_write_rewrite_threshold = 0.5;
        opts.compaction_max_deleted_rows_ratio = 0.1;
    })
    .await;

    // Single disjoint file with 20 quads.
    let quads = seq_quads(None, 1..=20);
    env.insert_and_optimize(&quads).await;
    let orig_file = env.active_file_paths(0).await[0].clone();

    // Delete 1 of 20 (5% < 10%): DV written; Major compaction leaves it untouched.
    env.remove_and_optimize(&quads[0..1]).await;
    env.compact(0, CompactionMode::Major).await;
    assert_eq!(env.active_file_paths(0).await, vec![orig_file.clone()]);

    // Delete 1 more (now 2/20 = 10% >= compaction threshold 10%, still < write threshold 50%).
    env.remove_and_optimize(&quads[1..2]).await;
    assert_eq!(env.active_file_paths(0).await, vec![orig_file.clone()]);

    // Reload to ensure thresholds persisted in Delta metadata, then run Major compaction.
    let reloaded = env.reload().await;
    reloaded.quad_tables()[0]
        .compact(&env.ctx.state(), CompactionMode::Major)
        .await
        .unwrap();
    let snap = reloaded.quad_tables()[0].snapshot().await.unwrap();
    assert_eq!(snap.active_files().len(), 1);
    assert_ne!(snap.active_files()[0].path, orig_file);
    assert!(snap.active_files()[0].deletion_vector.is_none());
    env.assert_storage_valid_quad_count(&reloaded, 18).await;
}

#[tokio::test]
async fn incremental_clear_graph_drops_and_filters_only_matching_files() {
    let env = TestStorage::new(vec![QuadTableName::GSPO, QuadTableName::GPOS]).await;

    // File 1: exclusively in named graph g1.
    env.insert_and_optimize(&seq_quads(Some("http://ex/g1"), 1..=2))
        .await;
    let g1_file = env.active_file_paths(0).await[0].clone();

    // File 2: mixed default graph (1 quad) + named graph g2 (9 quads) -> 1/10 = 10% < 20%.
    let mut mixed_quads = vec![quad(None, "http://ex/sd", "http://ex/p", "http://ex/od")];
    mixed_quads.extend(seq_quads(Some("http://ex/g2"), 1..=9));
    env.insert_and_optimize(&mixed_quads).await;
    let mixed_file = env
        .active_file_paths(0)
        .await
        .into_iter()
        .find(|p| p != &g1_file)
        .unwrap();

    // Clear g1 and default graph: g1_file is dropped completely; mixed_file gets a 1-row DV.
    env.clear_graphs_and_optimize(&[Some("http://ex/g1"), None])
        .await;

    assert_eq!(env.active_file_paths(0).await, vec![mixed_file.clone()]);
    assert_eq!(env.dv_cardinality(0, &mixed_file).await, Some(1));
    env.assert_valid_quad_count(9).await;
}
