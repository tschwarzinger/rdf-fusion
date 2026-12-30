use crate::compaction::config::SortedCompactionConfig;
use crate::compaction::planner::{
    CompactionMode, CompactionPlan, CompactionTask, plan_compaction,
};
use crate::compaction::snapshot::{CompactionFile, extract_compaction_files};
use crate::deletion_vector::DeletionVectorFetcher;
use crate::error::DeltaQuadsStorageError;
use crate::quad_table::fetch_parquet_footer;
use crate::writer::create_delta_writer;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    DefaultParquetFileReaderFactory, ParquetAccessPlan,
};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use deltalake::DeltaTable;
use deltalake::delta_datafusion::engine::AsObjectStoreUrl;
use deltalake::kernel::transaction::CommitBuilder;
use deltalake::kernel::{Action, Add, Remove};
use deltalake::protocol::DeltaOperation;
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Outcome of executing a sorted compaction against a [`DeltaTable`].
#[derive(Debug)]
pub struct CompactionResult {
    /// Reloaded [`DeltaTable`] reflecting the compaction commit (or the unchanged table if the
    /// plan had no tasks).
    pub table: DeltaTable,
    /// The [`CompactionPlan`] that was executed.
    pub plan: CompactionPlan,
    /// Number of input files replaced.
    pub files_removed: usize,
    /// Number of newly written sorted Parquet files added.
    pub files_added: usize,
}

/// Executes schema-agnostic sorted-table compaction over any `object_store`-backed [`DeltaTable`].
///
/// Reads each input file as an already-sorted partition via DataFusion's `ParquetSource` /
/// `DataSourceExec`, merges partitions in streaming $O(N \log k)$ time with
/// `SortPreservingMergeExec`, writes sorted Parquet output via `DeltaWriter` (with min/max stats
/// and rollover at `target_file_size`), and commits all `Add`/`Remove` actions atomically with
/// `data_change: false`.
pub struct SortedTableCompactor {
    state: SessionState,
    config: SortedCompactionConfig,
}

impl SortedTableCompactor {
    /// Creates a new [`SortedTableCompactor`] with the given DataFusion [`SessionState`] and
    /// [`SortedCompactionConfig`].
    pub fn new(state: SessionState, config: SortedCompactionConfig) -> Self {
        Self { state, config }
    }

    /// Returns a reference to the compaction configuration.
    pub fn config(&self) -> &SortedCompactionConfig {
        &self.config
    }

    /// Inspects `table`'s active snapshot and computes a [`CompactionPlan`] for `mode` without
    /// modifying the table.
    pub async fn plan(
        &self,
        table: &DeltaTable,
        mode: CompactionMode,
    ) -> Result<CompactionPlan, DeltaQuadsStorageError> {
        let files = extract_compaction_files(table, &self.config).await?;
        Ok(plan_compaction(&files, &self.config, mode))
    }

    /// Plans and executes compaction on `table` for `mode`.
    ///
    /// If the resulting plan is empty, no files are written and no Delta transaction is committed.
    pub async fn compact(
        &self,
        table: &DeltaTable,
        mode: CompactionMode,
    ) -> Result<CompactionResult, DeltaQuadsStorageError> {
        let plan = self.plan(table, mode).await?;
        self.execute_plan(table, plan).await
    }

    /// Executes a previously computed [`CompactionPlan`] against `table` and commits all file
    /// replacements in a single `data_change: false` transaction.
    pub async fn execute_plan(
        &self,
        table: &DeltaTable,
        plan: CompactionPlan,
    ) -> Result<CompactionResult, DeltaQuadsStorageError> {
        if plan.is_empty() {
            return Ok(CompactionResult {
                table: table.clone(),
                plan,
                files_removed: 0,
                files_added: 0,
            });
        }

        let snapshot = table.snapshot()?;
        let schema = snapshot.snapshot().arrow_schema();
        let ordering = self.build_lex_ordering(&schema)?;

        let active_adds: HashMap<String, Add> = snapshot
            .log_data()
            .into_iter()
            .map(|file| {
                #[allow(deprecated)]
                let add = file.add_action().clone();
                (add.path.clone(), add)
            })
            .collect();

        let deletion_timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| DeltaQuadsStorageError::Other(e.to_string()))?
            .as_millis() as i64;

        let mut actions = Vec::new();
        let mut files_added = 0;
        let mut files_removed = 0;

        for task in plan.tasks() {
            let new_adds = Box::pin(self.execute_task(
                table,
                Arc::clone(&schema),
                ordering.clone(),
                task,
                &active_adds,
            ))
            .await?;

            files_added += new_adds.len();
            for mut add in new_adds {
                add.data_change = false;
                actions.push(Action::Add(add));
            }

            for file in task.files() {
                let old_add = active_adds.get(&file.path).ok_or_else(|| {
                    DeltaQuadsStorageError::Corruption(format!(
                        "Planned compaction input file '{}' not found in active snapshot",
                        file.path
                    ))
                })?;
                files_removed += 1;
                actions.push(Action::Remove(build_compaction_remove(
                    old_add,
                    deletion_timestamp,
                )));
            }
        }

        let operation = DeltaOperation::Optimize {
            predicate: None,
            target_size: self.config.target_file_size() as i64,
        };

        CommitBuilder::default()
            .with_actions(actions)
            .build(Some(snapshot), table.log_store(), operation)
            .await?;

        let mut updated_table = table.clone();
        updated_table.load().await?;

        Ok(CompactionResult {
            table: updated_table,
            plan,
            files_removed,
            files_added,
        })
    }

    async fn execute_task(
        &self,
        table: &DeltaTable,
        schema: SchemaRef,
        ordering: LexOrdering,
        task: &CompactionTask,
        active_adds: &HashMap<String, Add>,
    ) -> Result<Vec<Add>, DeltaQuadsStorageError> {
        let Some(merge_plan) = self
            .build_merge_plan(
                table,
                Arc::clone(&schema),
                ordering,
                task.files(),
                active_adds,
            )
            .await?
        else {
            return Ok(Vec::new());
        };

        let sort_col_refs: Vec<&str> = self
            .config
            .sort_columns()
            .iter()
            .map(String::as_str)
            .collect();

        let mut writer = create_delta_writer(
            table,
            Arc::clone(&schema),
            &self.state.default_table_options().parquet,
            &sort_col_refs,
        )?;

        let object_store_url =
            table.log_store().config().location().as_object_store_url();
        if self
            .state
            .runtime_env()
            .object_store(&object_store_url)
            .is_err()
        {
            self.state.runtime_env().register_object_store(
                table.log_store().config().location(),
                table.object_store(),
            );
        }

        let mut stream = merge_plan.execute(0, self.state.task_ctx())?;
        while let Some(batch_result) = stream.next().await {
            let batch = batch_result?;
            if batch.num_rows() == 0 {
                continue;
            }
            let aligned =
                RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec())?;
            writer.write(&aligned).await?;
        }

        let adds = writer.close().await?;
        Ok(adds)
    }

    /// Builds a streaming $k$-way merge plan (`DataSourceExec` -> `SortPreservingMergeExec`)
    /// with one `FileGroup` per input file, declaring `output_ordering` so DataFusion does not
    /// re-sort the already-sorted input files.
    ///
    /// Materializes any Delta Lake Deletion Vectors attached to input files into each file's
    /// [`ParquetAccessPlan`]. Returns `Ok(None)` if all input rows were deleted by DVs.
    async fn build_merge_plan(
        &self,
        table: &DeltaTable,
        schema: SchemaRef,
        ordering: LexOrdering,
        files: &[CompactionFile],
        active_adds: &HashMap<String, Add>,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>, DeltaQuadsStorageError> {
        let log_store = table.log_store();
        let table_store = table.object_store();
        let dv_fetcher = DeletionVectorFetcher::new(&self.state, log_store.as_ref());
        let mut file_groups: Vec<FileGroup> = Vec::with_capacity(files.len());
        for file in files {
            let mut partitioned_file = PartitionedFile::new(file.path.clone(), file.size);
            if let Some(old_add) = active_adds.get(&file.path)
                && let Some(dv_desc) = old_add.deletion_vector.as_ref()
            {
                let dv = dv_fetcher.fetch(dv_desc).await?;
                if !dv.is_empty() {
                    let footer =
                        fetch_parquet_footer(&self.state, log_store.as_ref(), old_add)
                            .await?;
                    let mut access_plan =
                        ParquetAccessPlan::new_all(footer.num_row_groups());
                    dv.apply_to_access_plan(&footer, &mut access_plan);
                    if access_plan.row_group_indexes().is_empty() {
                        continue;
                    }
                    partitioned_file = partitioned_file.with_extension(access_plan);
                }
            }
            file_groups.push(FileGroup::new(vec![partitioned_file]));
        }

        if file_groups.is_empty() {
            return Ok(None);
        }

        let table_schema = TableSchema::builder(schema).build();
        let file_factory = DefaultParquetFileReaderFactory::new(table_store);
        let source = Arc::new(
            ParquetSource::new(table_schema)
                .with_parquet_file_reader_factory(Arc::new(file_factory)),
        );

        let object_store_url =
            table.log_store().config().location().as_object_store_url();

        let num_groups = file_groups.len();
        let file_scan_config = FileScanConfigBuilder::new(object_store_url, source)
            .with_file_groups(file_groups)
            .with_output_ordering(vec![ordering.clone()])
            .build();

        let datasource = Arc::new(DataSourceExec::new(Arc::new(file_scan_config)))
            as Arc<dyn ExecutionPlan>;

        let merged = if num_groups > 1 {
            Arc::new(SortPreservingMergeExec::new(ordering, datasource))
                as Arc<dyn ExecutionPlan>
        } else {
            datasource
        };

        Ok(Some(merged))
    }

    fn build_lex_ordering(
        &self,
        schema: &SchemaRef,
    ) -> Result<LexOrdering, DeltaQuadsStorageError> {
        let options = self.config.sort_options();
        let mut exprs = Vec::with_capacity(self.config.sort_columns().len());

        for col_name in self.config.sort_columns() {
            let idx = schema.index_of(col_name).map_err(|e| {
                DeltaQuadsStorageError::InvalidArguments(format!(
                    "Sort column '{col_name}' not found in table schema: {e}"
                ))
            })?;
            exprs.push(PhysicalSortExpr {
                expr: Arc::new(Column::new(col_name, idx)),
                options,
            });
        }

        LexOrdering::new(exprs).ok_or_else(|| {
            DeltaQuadsStorageError::InvalidArguments(
                "SortedCompactionConfig requires at least one sort column".to_string(),
            )
        })
    }
}

fn build_compaction_remove(add: &Add, deletion_timestamp: i64) -> Remove {
    Remove {
        path: add.path.clone(),
        deletion_timestamp: Some(deletion_timestamp),
        data_change: false,
        extended_file_metadata: Some(true),
        partition_values: Some(add.partition_values.clone()),
        size: Some(add.size),
        tags: add.tags.clone(),
        deletion_vector: add.deletion_vector.clone(),
        base_row_id: add.base_row_id,
        default_row_commit_version: add.default_row_commit_version,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compaction::test_utils::{
        KIB, TEST_TABLE_SORT_COLS, TestTable, assert_commit_has_no_data_change,
    };
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion::scalar::ScalarValue;
    use insta::assert_snapshot;

    #[tokio::test]
    async fn compactor_minor_merges_memory_table_preserving_order_and_duplicates() {
        // 4 overlapping sorted files, including NULLs (nulls_first) and duplicate rows.
        let table = TestTable::in_memory()
            .with_file(&[(None, "a", 1), (Some(10), "b", 2), (Some(30), "c", 3)])
            .with_file(&[(Some(5), "x", 4), (Some(10), "b", 2), (Some(40), "y", 5)])
            .with_file(&[(None, "a", 1), (Some(20), "m", 6)])
            .with_file(&[(Some(1), "k", 7), (Some(25), "z", 8)])
            .build()
            .await;
        let version_before = table.version().unwrap();

        let config =
            SortedCompactionConfig::for_table(&table, TEST_TABLE_SORT_COLS).unwrap();
        let compactor =
            SortedTableCompactor::new(SessionContext::new().state(), config.clone());
        let result = compactor
            .compact(&table, CompactionMode::Minor)
            .await
            .unwrap();

        assert_eq!(result.files_removed, 4);
        assert_eq!(result.files_added, 1);
        assert_eq!(result.table.version().unwrap(), version_before + 1);
        assert_commit_has_no_data_change(&result.table, version_before + 1).await;

        assert_snapshot!(TestTable::read_pretty(&result.table, &config).await, @r"
        +----+-------+-----+
        | id | label | seq |
        +----+-------+-----+
        |    | a     | 1   |
        |    | a     | 1   |
        | 1  | k     | 7   |
        | 5  | x     | 4   |
        | 10 | b     | 2   |
        | 10 | b     | 2   |
        | 20 | m     | 6   |
        | 25 | z     | 8   |
        | 30 | c     | 3   |
        | 40 | y     | 5   |
        +----+-------+-----+
        ");

        // Running minor compaction again is a no-op and does not advance table version.
        let second = compactor
            .compact(&result.table, CompactionMode::Minor)
            .await
            .unwrap();
        assert!(second.plan.is_empty());
        assert_eq!(second.table.version(), result.table.version());
    }

    #[tokio::test]
    async fn compactor_major_rolls_over_into_disjoint_files_and_skips_untouched() {
        // 3 overlapping files under id = 1 (1,500 rows total -> forces rollover at 2 KiB),
        // plus 1 disjoint file under id = 2 that must remain untouched.
        let overlapping = TestTable::interleaved_files(1, 3, 500);
        let disjoint = vec![
            (Some(2), "solo_1".to_string(), 1),
            (Some(2), "solo_2".to_string(), 2),
        ];

        let mut expected_rows: Vec<_> = overlapping
            .iter()
            .flatten()
            .chain(&disjoint)
            .cloned()
            .collect();
        expected_rows.sort();

        let table = TestTable::in_memory()
            .with_target_file_size(2 * KIB)
            .with_owned_files(&overlapping)
            .with_owned_file(&disjoint)
            .build()
            .await;

        let config =
            SortedCompactionConfig::for_table(&table, TEST_TABLE_SORT_COLS).unwrap();
        let disjoint_path = extract_compaction_files(&table, &config)
            .await
            .unwrap()
            .into_iter()
            .find(|f| f.key_range.min().values()[0] == ScalarValue::from(2i64))
            .unwrap()
            .path;

        // Small batch size ensures multiple batches reach DeltaWriter to trigger rollover.
        let state =
            SessionContext::new_with_config(SessionConfig::new().with_batch_size(100))
                .state();
        let compactor = SortedTableCompactor::new(state, config.clone());
        let result = compactor
            .compact(&table, CompactionMode::Major)
            .await
            .unwrap();

        assert_eq!(result.files_removed, 3);
        assert!(result.files_added >= 2, "expected rollover into >= 2 files");
        assert_commit_has_no_data_change(&result.table, result.table.version().unwrap())
            .await;

        // Disjoint file stayed untouched, and every active file now has a disjoint key range.
        let mut files_after = extract_compaction_files(&result.table, &config)
            .await
            .unwrap();
        assert!(files_after.iter().any(|f| f.path == disjoint_path));
        files_after.sort_by(|a, b| a.key_range.min().cmp(b.key_range.min()));
        for pair in files_after.windows(2) {
            assert!(!pair[0].key_range.overlaps(&pair[1].key_range));
        }
        assert!(
            compactor
                .plan(&result.table, CompactionMode::Major)
                .await
                .unwrap()
                .is_empty()
        );

        let actual_rows = TestTable::read_rows(&result.table, &files_after).await;
        assert_eq!(actual_rows, expected_rows);
    }

    #[tokio::test]
    async fn compactor_full_works_on_local_filesystem() {
        let temp_dir = tempfile::tempdir().unwrap();
        let table_url = url::Url::from_directory_path(temp_dir.path()).unwrap();

        let table = TestTable::at(table_url.as_str())
            .with_file(&[(Some(10), "b", 1), (Some(30), "d", 2)])
            .with_file(&[(Some(5), "a", 3), (Some(20), "c", 4)])
            .build()
            .await;

        let config =
            SortedCompactionConfig::for_table(&table, TEST_TABLE_SORT_COLS).unwrap();
        let compactor =
            SortedTableCompactor::new(SessionContext::new().state(), config.clone());
        let result = compactor
            .compact(&table, CompactionMode::Full)
            .await
            .unwrap();

        assert_eq!(result.files_removed, 2);
        assert_eq!(result.files_added, 1);
        assert_commit_has_no_data_change(&result.table, result.table.version().unwrap())
            .await;

        assert_snapshot!(TestTable::read_pretty(&result.table, &config).await, @r"
        +----+-------+-----+
        | id | label | seq |
        +----+-------+-----+
        | 5  | a     | 3   |
        | 10 | b     | 1   |
        | 20 | c     | 4   |
        | 30 | d     | 2   |
        +----+-------+-----+
        ");
    }

    #[tokio::test]
    async fn compactor_materializes_deletion_vectors() {
        let table = TestTable::in_memory()
            .with_file_and_deletions(
                &[(Some(10), "b", 1), (Some(20), "c", 2), (Some(30), "d", 3)],
                &[1],
            )
            .with_file(&[(Some(5), "a", 4), (Some(25), "e", 5)])
            .build()
            .await;

        let config =
            SortedCompactionConfig::for_table(&table, TEST_TABLE_SORT_COLS).unwrap();
        let compactor =
            SortedTableCompactor::new(SessionContext::new().state(), config.clone());
        let result = compactor
            .compact(&table, CompactionMode::Full)
            .await
            .unwrap();

        assert_eq!(result.files_removed, 2);
        assert_eq!(result.files_added, 1);

        // Output file must have no deletion vector and exclude the deleted row (`id=20`).
        for file in result.table.snapshot().unwrap().log_data() {
            #[allow(deprecated)]
            let add = file.add_action();
            assert!(add.deletion_vector.is_none());
        }
        assert_snapshot!(TestTable::read_pretty(&result.table, &config).await, @r"
        +----+-------+-----+
        | id | label | seq |
        +----+-------+-----+
        | 5  | a     | 4   |
        | 10 | b     | 1   |
        | 25 | e     | 5   |
        | 30 | d     | 3   |
        +----+-------+-----+
        ");
    }
}
