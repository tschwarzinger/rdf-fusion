#![allow(dead_code)]

use datafusion::arrow::array::{ArrayRef, StringBuilder};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use deltalake::logstore::{IORuntime, StorageConfig, logstore_with};
use object_store::local::LocalFileSystem;
use rdf_fusion_common::config::RdfFusionOptions;
use rdf_fusion_encoding::{QuadStorageEncoding, QuadStorageEncodingName};
use rdf_fusion_extensions::storage::{OptimizeMode, QuadStorage};
use rdf_fusion_storage::quad_tables::QuadTableName;
use rdf_fusion_storage_deltalake::{
    DeltaQuadsStorage, DeltaQuadsStorageBuilder, LoadMode,
};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::runtime::{Builder, Handle, Runtime};
use url::Url;

const BATCH_SIZE: usize = 65_536;

#[derive(Clone, Copy, Debug)]
pub enum UpdateOp {
    Add,
    Remove,
}

impl UpdateOp {
    pub fn label(self) -> &'static str {
        match self {
            Self::Add => "add",
            Self::Remove => "remove",
        }
    }
}

pub struct LoadedStore {
    pub _dir: TempDir,
    pub session_ctx: SessionContext,
    pub storage: Arc<DeltaQuadsStorage>,
}

/// Builds and optimizes a synthetic base DeltaQuads dataset on disk.
pub async fn create_base_dataset(
    base_size: u64,
    encoding: QuadStorageEncodingName,
    target_partitions: usize,
    quad_tables: &[QuadTableName],
) -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let (session_ctx, storage) =
        open_storage(dir.path(), encoding, target_partitions, quad_tables, false).await;

    let base_batches =
        generate_batches(0..base_size, base_size as usize, false, base_size);
    apply_delta_and_optimize(&session_ctx, &storage, UpdateOp::Add, base_batches).await;

    for qt in storage.quad_tables() {
        let snap = qt.snapshot().await.unwrap();
        eprintln!(
            "  QuadTable {}: {} active file(s)",
            qt.components(),
            snap.active_files().len()
        );
    }

    dir
}

/// Loads an existing DeltaQuads dataset from `dir` (warming Parquet footers).
pub async fn load_store(
    dir: TempDir,
    encoding: QuadStorageEncodingName,
    target_partitions: usize,
    quad_tables: &[QuadTableName],
) -> LoadedStore {
    let (session_ctx, storage) =
        open_storage(dir.path(), encoding, target_partitions, quad_tables, true).await;
    LoadedStore {
        _dir: dir,
        session_ctx,
        storage,
    }
}

/// Opens or creates a [`DeltaQuadsStorage`] at `dir`.
pub async fn open_storage(
    dir: &Path,
    encoding: QuadStorageEncodingName,
    target_partitions: usize,
    quad_tables: &[QuadTableName],
    load_existing: bool,
) -> (SessionContext, Arc<DeltaQuadsStorage>) {
    let mut session_config = SessionConfig::from_env()
        .unwrap()
        .with_target_partitions(target_partitions);
    session_config
        .options_mut()
        .execution
        .parquet
        .pushdown_filters = true;

    let mut rdf_options = RdfFusionOptions::from_env().unwrap();
    rdf_options.storage.delta.assume_single_node = true;
    session_config.options_mut().extensions.insert(rdf_options);

    let runtime_env = RuntimeEnvBuilder::new().build_arc().unwrap();
    runtime_env.register_object_store(
        &Url::parse("file://").unwrap(),
        Arc::new(LocalFileSystem::new()),
    );

    let session_state = SessionStateBuilder::new()
        .with_default_features()
        .with_runtime_env(Arc::clone(&runtime_env))
        .with_config(session_config)
        .build();

    let url = Url::from_directory_path(dir).unwrap();
    let object_store_url = ObjectStoreUrl::parse("file://").unwrap();
    let registered_store = runtime_env.object_store(&object_store_url).unwrap();
    let log_store = logstore_with(
        registered_store,
        &url,
        StorageConfig::default().with_io_runtime(IORuntime::RT(Handle::current())),
    )
    .unwrap();

    let load_mode = if load_existing {
        LoadMode::Load(Box::new(session_state.clone()))
    } else {
        LoadMode::NoLoading
    };

    let storage = Arc::new(
        DeltaQuadsStorageBuilder::new()
            .with_log_store(log_store)
            .with_load_mode(load_mode)
            .with_encoding(encoding)
            .with_quad_tables(quad_tables.to_vec())
            .build()
            .await
            .unwrap(),
    );

    let session_ctx = SessionContext::new_with_state(session_state);
    (session_ctx, storage)
}

/// Commits an insert or remove transaction for `batches` and optimizes the quad tables.
pub async fn apply_delta_and_optimize(
    session_ctx: &SessionContext,
    storage: &DeltaQuadsStorage,
    op: UpdateOp,
    batches: Vec<RecordBatch>,
) {
    let state = session_ctx.state();
    let df = session_ctx.read_batches(batches).unwrap();
    let tx = storage.begin_transaction(&state).await.unwrap();
    match op {
        UpdateOp::Add => {
            tx.insert(df).await.unwrap();
        }
        UpdateOp::Remove => {
            tx.remove(df).await.unwrap();
        }
    }
    tx.commit().await.unwrap();
    storage.optimize(&state, OptimizeMode::Auto).await.unwrap();
}

/// Generates delta batches for either an addition (interleaved with the base keyspace and
/// disjoint from it) or a removal (existing triples spread across the base keyspace).
pub fn build_delta_batches(
    op: UpdateOp,
    base_size: u64,
    delta_size: u64,
) -> Vec<RecordBatch> {
    let is_new = matches!(op, UpdateOp::Add);
    let total = delta_size as usize;
    if delta_size == 1 {
        let mid = base_size / 2;
        generate_batches(std::iter::once(mid), total, is_new, base_size)
    } else if delta_size <= base_size {
        let step = (base_size / delta_size).max(1);
        generate_batches((0..delta_size).map(|k| k * step), total, is_new, base_size)
    } else {
        generate_batches(0..delta_size, total, is_new, base_size)
    }
}

/// Generates synthetic RDF triples in [`QuadStorageEncoding::String`] format.
///
/// Base triples (`is_new = false`) use even entity IDs (`(idx / 10) * 2`) while added triples
/// (`is_new = true`) use odd entity IDs (`(idx / 10) * 2 + 1`). This guarantees that additions
/// are disjoint from the base dataset while interleaving across the entire keyspace rather than
/// appending only at the tail.
pub fn generate_batches(
    mut iter: impl Iterator<Item = u64>,
    total: usize,
    is_new: bool,
    base_size: u64,
) -> Vec<RecordBatch> {
    let schema = Arc::clone(QuadStorageEncoding::String.quad_schema().inner());
    let mut batches = Vec::with_capacity(total.div_ceil(BATCH_SIZE));

    let mod_base = base_size.max(1);
    let mut s_buf = String::with_capacity(64);
    let mut p_buf = String::with_capacity(64);
    let mut o_buf = String::with_capacity(64);

    let mut remaining = total;
    while remaining > 0 {
        let chunk = remaining.min(BATCH_SIZE);
        let mut g_builder = StringBuilder::with_capacity(chunk, 0);
        let mut s_builder = StringBuilder::with_capacity(chunk, chunk * 44);
        let mut p_builder = StringBuilder::with_capacity(chunk, chunk * 40);
        let mut o_builder = StringBuilder::with_capacity(chunk, chunk * 44);

        for _ in 0..chunk {
            let idx = iter.next().unwrap();
            let entity_id = (idx / 10) * 2 + u64::from(is_new);
            let pred_id = idx % 10;
            let obj_id = idx.wrapping_mul(2_654_435_761) % mod_base;

            g_builder.append_null();

            s_buf.clear();
            let _ = write!(s_buf, "<http://example.org/entity/{entity_id:010}>");
            s_builder.append_value(&s_buf);

            p_buf.clear();
            let _ = write!(p_buf, "<http://example.org/ontology/prop_{pred_id:02}>");
            p_builder.append_value(&p_buf);

            o_buf.clear();
            let _ = write!(o_buf, "<http://example.org/value/{obj_id:010}>");
            o_builder.append_value(&o_buf);
        }

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(g_builder.finish()) as ArrayRef,
                Arc::new(s_builder.finish()) as ArrayRef,
                Arc::new(p_builder.finish()) as ArrayRef,
                Arc::new(o_builder.finish()) as ArrayRef,
            ],
        )
        .unwrap();
        batches.push(batch);
        remaining -= chunk;
    }

    batches
}

/// Clones a local DeltaQuads directory into `dst` for fast benchmark iteration setup.
///
/// Immutable Parquet and Delta log files are hard-linked, while mutable files (such as redb
/// dictionaries) are copied.
pub fn clone_delta_dir(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if file_type.is_dir() {
            clone_delta_dir(&src_path, &dst_path)?;
        } else {
            let is_immutable = src_path
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| matches!(ext, "parquet" | "json" | "crc"));
            if is_immutable {
                if std::fs::hard_link(&src_path, &dst_path).is_err() {
                    std::fs::copy(&src_path, &dst_path)?;
                }
            } else {
                std::fs::copy(&src_path, &dst_path)?;
            }
        }
    }
    Ok(())
}

pub fn create_runtime(target_partitions: usize) -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(target_partitions)
        .enable_all()
        .build()
        .unwrap()
}

pub fn env_list(name: &str, default: &str) -> Vec<String> {
    std::env::var(name)
        .unwrap_or_else(|_| default.to_owned())
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect()
}

pub fn env_size(name: &str, default: u64) -> u64 {
    match std::env::var(name) {
        Ok(val) if !val.trim().is_empty() => parse_size(val.trim()),
        _ => default,
    }
}

pub fn parse_size(s: &str) -> u64 {
    let s = s.trim().to_ascii_lowercase().replace('_', "");
    if let Some(num) = s.strip_suffix('m') {
        num.parse::<u64>().expect("Invalid size") * 1_000_000
    } else if let Some(num) = s.strip_suffix('k') {
        num.parse::<u64>().expect("Invalid size") * 1_000
    } else {
        s.parse::<u64>().expect("Invalid size")
    }
}

pub fn format_size(n: u64) -> String {
    if n >= 1_000_000 && n.is_multiple_of(1_000_000) {
        format!("{}m", n / 1_000_000)
    } else if n >= 1_000 && n.is_multiple_of(1_000) {
        format!("{}k", n / 1_000)
    } else {
        n.to_string()
    }
}

pub fn parse_encoding(s: &str) -> QuadStorageEncodingName {
    match s
        .trim()
        .to_ascii_lowercase()
        .replace(['_', '-'], "")
        .as_str()
    {
        "string" | "str" => QuadStorageEncodingName::String,
        "objectid" | "oid" => QuadStorageEncodingName::ObjectId,
        "plainterm" | "pt" => QuadStorageEncodingName::PlainTerm,
        other => panic!(
            "Unsupported encoding '{other}'. Expected string, object_id, or plain_term."
        ),
    }
}

pub fn parse_quad_table(s: &str) -> QuadTableName {
    let trimmed = s.trim();
    *QuadTableName::list_all()
        .iter()
        .find(|qt| qt.to_string().eq_ignore_ascii_case(trimmed))
        .unwrap_or_else(|| panic!("Unknown quad table '{trimmed}'"))
}
