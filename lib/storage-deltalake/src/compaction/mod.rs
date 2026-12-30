//! Schema-agnostic compaction planning for fully sorted Delta Lake Parquet tables.

mod compactor;
mod config;
mod key_range;
mod planner;
mod snapshot;

pub use compactor::{CompactionResult, SortedTableCompactor};
pub use config::{
    DEFAULT_MIN_FILES_PER_TIER, DEFAULT_TIER_RATIO, MIN_AUTO_TIER_SIZE,
    PROP_COMPACTION_MAX_DELETED_ROWS_RATIO, SortedCompactionConfig,
};
pub use key_range::{KeyRange, KeyTuple};
pub use planner::{CompactionMode, CompactionPlan, CompactionTask, plan_compaction};
pub use snapshot::{CompactionFile, extract_compaction_files};

#[cfg(test)]
pub(crate) mod test_utils {
    use super::*;
    use datafusion::arrow::array::{Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::parquet::arrow::AsyncArrowWriter;
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::scalar::ScalarValue;
    use deltalake::DeltaTable;
    use deltalake::kernel::engine::arrow_conversion::TryFromArrow;
    use deltalake::kernel::transaction::CommitBuilder;
    use deltalake::kernel::{Action, Add, StructField};
    use deltalake::operations::create::CreateBuilder;
    use deltalake::protocol::{DeltaOperation, SaveMode};
    use deltalake::table::config::TableProperty;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStoreExt, PutPayload};
    use std::sync::Arc;

    pub const KIB: u64 = 1024;
    pub const MIB: u64 = 1024 * KIB;
    pub const GIB: u64 = 1024 * MIB;

    /// A row in the shared test table schema: `(id: Int64 nullable, label: Utf8, seq: Int64)`.
    pub type TestRow = (Option<i64>, String, i64);

    /// Default sort columns for [`TestTable`].
    pub const TEST_TABLE_SORT_COLS: [&str; 3] = ["id", "label", "seq"];

    /// Default planner test config: target = 256 MiB (auto-derived tiers: 1 MiB, 16 MiB, 256 MiB),
    /// fan-in k = 4.
    pub fn default_config() -> SortedCompactionConfig {
        SortedCompactionConfig::new(["k"], 256 * MIB).unwrap()
    }

    pub fn file(path: &str, size: u64, min: i64, max: i64) -> CompactionFile {
        CompactionFile::new(
            path,
            size,
            KeyRange::new(
                KeyTuple::new(vec![ScalarValue::from(min)]),
                KeyTuple::new(vec![ScalarValue::from(max)]),
            ),
        )
    }

    pub fn composite_file(
        path: &str,
        size: u64,
        min: Vec<ScalarValue>,
        max: Vec<ScalarValue>,
    ) -> CompactionFile {
        CompactionFile::new(
            path,
            size,
            KeyRange::new(KeyTuple::new(min), KeyTuple::new(max)),
        )
    }

    /// Builder and reader for a shared `(id: Int64 nullable, label: Utf8, seq: Int64)` Delta
    /// test table, usable on `memory://` or any `file://` URL.
    pub struct TestTable {
        location: String,
        target_file_size: Option<u64>,
        files: Vec<(RecordBatch, Vec<u64>)>,
    }

    impl TestTable {
        /// Starts building a test table in memory (`memory://`).
        pub fn in_memory() -> Self {
            Self::at("memory://")
        }

        /// Starts building a test table at `location`.
        pub fn at(location: impl Into<String>) -> Self {
            Self {
                location: location.into(),
                target_file_size: None,
                files: Vec::new(),
            }
        }

        /// Sets `delta.targetFileSize` on the created Delta table.
        pub fn with_target_file_size(mut self, target_file_size: u64) -> Self {
            self.target_file_size = Some(target_file_size);
            self
        }

        /// Returns the shared schema `(id: Int64 nullable, label: Utf8, seq: Int64)`.
        pub fn schema() -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("label", DataType::Utf8, false),
                Field::new("seq", DataType::Int64, false),
            ]))
        }

        /// Converts borrowed rows into a [`RecordBatch`] with [`Self::schema()`].
        pub fn batch(rows: &[(Option<i64>, &str, i64)]) -> RecordBatch {
            RecordBatch::try_new(
                Self::schema(),
                vec![
                    Arc::new(Int64Array::from(
                        rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from_iter_values(
                        rows.iter().map(|(_, label, _)| *label),
                    )),
                    Arc::new(Int64Array::from_iter_values(
                        rows.iter().map(|(_, _, seq)| *seq),
                    )),
                ],
            )
            .unwrap()
        }

        /// Converts owned [`TestRow`]s into a [`RecordBatch`] with [`Self::schema()`].
        pub fn owned_batch(rows: &[TestRow]) -> RecordBatch {
            RecordBatch::try_new(
                Self::schema(),
                vec![
                    Arc::new(Int64Array::from(
                        rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from_iter_values(
                        rows.iter().map(|(_, label, _)| label.as_str()),
                    )),
                    Arc::new(Int64Array::from_iter_values(
                        rows.iter().map(|(_, _, seq)| *seq),
                    )),
                ],
            )
            .unwrap()
        }

        /// Appends a file containing `rows`.
        pub fn with_file(mut self, rows: &[(Option<i64>, &str, i64)]) -> Self {
            self.files.push((Self::batch(rows), Vec::new()));
            self
        }

        /// Appends a file containing `rows` and attaches a Delta Lake Deletion Vector marking
        /// `deleted_rows` (0-based row indices) as deleted.
        pub fn with_file_and_deletions(
            mut self,
            rows: &[(Option<i64>, &str, i64)],
            deleted_rows: &[u64],
        ) -> Self {
            self.files.push((Self::batch(rows), deleted_rows.to_vec()));
            self
        }

        /// Appends a file containing owned `rows`.
        pub fn with_owned_file(mut self, rows: &[TestRow]) -> Self {
            self.files.push((Self::owned_batch(rows), Vec::new()));
            self
        }

        /// Appends one file per slice in `files`.
        pub fn with_owned_files(mut self, files: &[Vec<TestRow>]) -> Self {
            for rows in files {
                self.files.push((Self::owned_batch(rows), Vec::new()));
            }
            self
        }

        /// Generates `num_files` sorted, overlapping files sharing `id` with `rows_per_file`
        /// interleaved rows each (with non-trivial string labels so Parquet files exceed small
        /// rollover thresholds).
        pub fn interleaved_files(
            id: i64,
            num_files: usize,
            rows_per_file: usize,
        ) -> Vec<Vec<TestRow>> {
            (0..num_files)
                .map(|offset| {
                    (0..rows_per_file)
                        .map(|i| {
                            let seq = (i * num_files + offset) as i64;
                            let label =
                                format!("item_{seq:04}_{:08x}", seq * 2_654_435_761);
                            (Some(id), label, seq)
                        })
                        .collect()
                })
                .collect()
        }

        /// Creates the Delta table and writes each configured file in a separate commit.
        pub async fn build(self) -> DeltaTable {
            let fields: Vec<StructField> = Self::schema()
                .fields()
                .iter()
                .map(|f| StructField::try_from_arrow(f.as_ref()).unwrap())
                .collect();

            let has_deletions = self.files.iter().any(|(_, d)| !d.is_empty());
            let mut builder = CreateBuilder::new()
                .with_location(self.location)
                .with_columns(fields);
            if let Some(target_file_size) = self.target_file_size {
                builder = builder.with_configuration_property(
                    TableProperty::TargetFileSize,
                    Some(target_file_size.to_string()),
                );
            }
            if has_deletions {
                builder = builder.with_configuration_property(
                    TableProperty::EnableDeletionVectors,
                    Some("true"),
                );
            }
            let mut table = builder.await.unwrap();
            for (batch, deleted_rows) in self.files {
                let before_paths: std::collections::HashSet<String> = table
                    .snapshot()
                    .unwrap()
                    .log_data()
                    .into_iter()
                    .map(|f| f.path().into_owned())
                    .collect();
                table = table.write(vec![batch]).await.unwrap();

                if !deleted_rows.is_empty() {
                    let snapshot = table.snapshot().unwrap();
                    let new_add = snapshot
                        .log_data()
                        .into_iter()
                        .map(|f| {
                            #[allow(deprecated)]
                            f.add_action().clone()
                        })
                        .find(|a| !before_paths.contains(&a.path))
                        .expect("newly written file");
                    let treemap: roaring::RoaringTreemap =
                        deleted_rows.into_iter().collect();
                    let dv_desc = crate::deletion_vector::write_deletion_vector(
                        table.object_store().as_ref(),
                        &treemap,
                    )
                    .await
                    .unwrap();
                    let mut updated_add = new_add.clone();
                    updated_add.deletion_vector = dv_desc;
                    let remove = deltalake::kernel::Remove {
                        path: new_add.path,
                        deletion_timestamp: Some(0),
                        data_change: true,
                        extended_file_metadata: Some(true),
                        partition_values: Some(new_add.partition_values),
                        size: Some(new_add.size),
                        tags: new_add.tags,
                        deletion_vector: new_add.deletion_vector,
                        base_row_id: new_add.base_row_id,
                        default_row_commit_version: new_add.default_row_commit_version,
                    };
                    CommitBuilder::default()
                        .with_actions(vec![
                            Action::Remove(remove),
                            Action::Add(updated_add),
                        ])
                        .build(
                            Some(snapshot),
                            table.log_store(),
                            DeltaOperation::Delete { predicate: None },
                        )
                        .await
                        .unwrap();
                    table.load().await.unwrap();
                }
            }
            table
        }

        /// Reads all active files in `table` (ordered by `key_range.min()`) and formats them as
        /// an ASCII table for `assert_snapshot!`.
        pub async fn read_pretty(
            table: &DeltaTable,
            config: &SortedCompactionConfig,
        ) -> String {
            let mut files = extract_compaction_files(table, config).await.unwrap();
            files.sort_by(|a, b| a.key_range.min().cmp(b.key_range.min()));
            let batches = Self::read_batches(table, &files).await;
            pretty_format_batches(&batches).unwrap().to_string()
        }

        /// Reads all [`TestRow`]s from `files` in the exact order given.
        pub async fn read_rows(
            table: &DeltaTable,
            files: &[CompactionFile],
        ) -> Vec<TestRow> {
            Self::read_batches(table, files)
                .await
                .into_iter()
                .flat_map(|batch| {
                    let ids = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let labels = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    let seqs = batch
                        .column(2)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    (0..batch.num_rows())
                        .map(|r| {
                            let id = if ids.is_null(r) {
                                None
                            } else {
                                Some(ids.value(r))
                            };
                            (id, labels.value(r).to_string(), seqs.value(r))
                        })
                        .collect::<Vec<_>>()
                })
                .collect()
        }

        async fn read_batches(
            table: &DeltaTable,
            files: &[CompactionFile],
        ) -> Vec<RecordBatch> {
            let store = table.object_store();
            let mut batches = Vec::new();
            for file in files {
                let bytes = store
                    .get(&ObjectPath::from(file.path.as_str()))
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap();
                let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                    .unwrap()
                    .build()
                    .unwrap();
                for batch in reader {
                    batches.push(batch.unwrap());
                }
            }
            batches
        }
    }

    /// Creates a Delta table at `location`, writes `batch` directly as a Parquet file using
    /// `props`, and commits an `Add` action with `stats: None`.
    pub async fn create_delta_table_without_stats(
        location: &str,
        file_path: &str,
        batch: &RecordBatch,
        props: WriterProperties,
    ) -> (DeltaTable, u64) {
        let schema = batch.schema();
        let fields: Vec<StructField> = schema
            .fields()
            .iter()
            .map(|f| StructField::try_from_arrow(f.as_ref()).unwrap())
            .collect();

        let table = CreateBuilder::new()
            .with_location(location)
            .with_columns(fields)
            .await
            .unwrap();

        let mut buf = Vec::new();
        let mut writer =
            AsyncArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
        writer.write(batch).await.unwrap();
        writer.close().await.unwrap();

        let file_size = buf.len() as u64;
        table
            .object_store()
            .put(&ObjectPath::from(file_path), PutPayload::from(buf))
            .await
            .unwrap();

        let add = Add {
            path: file_path.to_string(),
            size: file_size as i64,
            modification_time: 1_700_000_000_000,
            data_change: true,
            stats: None,
            ..Add::default()
        };
        let snapshot = table.snapshot().unwrap();
        CommitBuilder::default()
            .with_actions(vec![Action::Add(add)])
            .build(
                Some(snapshot),
                table.log_store(),
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                },
            )
            .await
            .unwrap();

        let mut reloaded = table.clone();
        reloaded.load().await.unwrap();
        (reloaded, file_size)
    }

    /// Asserts that commit `version` contains at least one `Add` and one `Remove`, all with
    /// `dataChange: false`.
    pub async fn assert_commit_has_no_data_change(table: &DeltaTable, version: u64) {
        let commit_bytes = table
            .log_store()
            .read_commit_entry(version)
            .await
            .unwrap()
            .expect("commit entry should exist");
        let commit_text = std::str::from_utf8(&commit_bytes).unwrap();

        let mut saw_add = false;
        let mut saw_remove = false;
        for line in commit_text.lines() {
            let json: serde_json::Value = serde_json::from_str(line).unwrap();
            if let Some(add) = json.get("add") {
                saw_add = true;
                assert_eq!(add["dataChange"], serde_json::Value::Bool(false));
            }
            if let Some(remove) = json.get("remove") {
                saw_remove = true;
                assert_eq!(remove["dataChange"], serde_json::Value::Bool(false));
            }
        }
        assert!(saw_add, "expected at least one Add action in commit");
        assert!(saw_remove, "expected at least one Remove action in commit");
    }
}
