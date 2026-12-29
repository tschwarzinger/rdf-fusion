use crate::compaction::{
    CompactionFile, KeyRange, KeyTuple, SortedCompactionConfig, extract_compaction_files,
};
use crate::error::DeltaQuadsStorageError;
use crate::log::{ChangesetContext, DeltaQuadsStorageLogChangesetRef};
use crate::quad_table::{
    DeltaQuadsQuadTable, DeltaQuadsQuadTableSnapshot, add_to_object_meta,
};
use crate::scan_plan_builder::DeltaQuadsStorageScanPlanBuilder;
use crate::writer::create_delta_writer;
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{JoinType, NullEquality};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::execution::SessionState;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    LexOrdering, LexRequirement, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::scalar::ScalarValue;
use deltalake::DeltaTable;
use deltalake::delta_datafusion::engine::AsObjectStoreUrl;
use deltalake::kernel::transaction::CommitBuilder;
use deltalake::kernel::{Action, Add, Remove, Transaction};
use deltalake::operations::write::writer::DeltaWriter;
use deltalake::protocol::{DeltaOperation, SaveMode};
use futures::StreamExt;
use rdf_fusion_logical::quad_pattern::QuadPattern;
use rdf_fusion_physical::distinct::SortedDistinctExec;
use rdf_fusion_storage_parquet::{ParquetQuadScanBuilder, PushdownProjection};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Maximum in-memory Arrow byte size buffered per sorted chunk during incremental additions.
///
/// Keeps memory bounded on arbitrarily large bulk inserts into non-empty quad tables while
/// allowing small and medium updates to execute in a single chunk.
const DEFAULT_INCREMENTAL_ADD_CHUNK_BYTES: usize = 128 * 1024 * 1024;

/// Implements the updating process for a [`DeltaQuadsQuadTable`].
pub struct DeltaStorageQuadTableUpdater {
    /// The quad_table to update.
    quad_table: DeltaQuadsQuadTableSnapshot,
    /// The delta table to update.
    quad_delta_table: DeltaTable,
    /// The target version to update to.
    changeset: DeltaQuadsStorageLogChangesetRef,
    /// The session state to use.
    state: SessionState,
    /// Maximum in-memory byte budget per chunk for incremental additions.
    max_chunk_bytes: usize,
}

impl DeltaStorageQuadTableUpdater {
    /// Creates a new [`DeltaStorageQuadTableUpdater`].
    pub fn new(
        quad_table: DeltaQuadsQuadTableSnapshot,
        quad_delta_table: DeltaTable,
        changeset: DeltaQuadsStorageLogChangesetRef,
        state: SessionState,
    ) -> Self {
        Self {
            quad_table,
            quad_delta_table,
            changeset,
            state,
            max_chunk_bytes: DEFAULT_INCREMENTAL_ADD_CHUNK_BYTES,
        }
    }

    #[cfg(test)]
    fn with_max_chunk_bytes(mut self, max_chunk_bytes: usize) -> Self {
        self.max_chunk_bytes = max_chunk_bytes;
        self
    }

    /// Applies the update to the quad_table.
    ///
    /// Uses an incremental append + anti-join path for addition-only changesets and falls back to
    /// a full rewrite when the changeset contains removals or cleared graphs.
    pub async fn apply_update(
        mut self,
    ) -> Result<(DeltaTable, u64), DeltaQuadsStorageError> {
        let context = ChangesetContext {
            intended_sort_order: Some(self.quad_table.components()),
        };

        let has_cleared = self
            .changeset
            .cleared_graphs(&context, &self.state)
            .await?
            .is_some();
        let has_removed = self
            .changeset
            .removed_quads(&context, &self.state)
            .await?
            .is_some();

        if !has_cleared && !has_removed {
            let added = self.changeset.added_quads(&context, &self.state).await?;
            return self.incremental_add(added).await;
        }

        self.full_rewrite().await
    }

    /// Incrementally applies an addition-only changeset without rewriting non-overlapping files.
    async fn incremental_add(
        &mut self,
        added_plan: Option<Arc<dyn ExecutionPlan>>,
    ) -> Result<(DeltaTable, u64), DeltaQuadsStorageError> {
        let Some(added_plan) = added_plan else {
            let result_table = self.commit_transaction(Vec::new()).await?;
            return Ok((
                result_table,
                self.changeset.version_range().ending_version(),
            ));
        };

        // Initial load into an empty quad table: sort & deduplicate and write directly without
        // materializing all batches or running an anti-join.
        if self.quad_table.active_files().is_empty() {
            let sorted_deduped = self.sort_and_deduplicate(added_plan)?;
            let files_to_add = self.write_new_files(sorted_deduped).await?;
            let result_table = self.commit_transaction(files_to_add).await?;
            return Ok((
                result_table,
                self.changeset.version_range().ending_version(),
            ));
        }

        let sorted_deduped = self.sort_and_deduplicate(added_plan)?;
        let active_compaction_files = self.extract_active_compaction_files().await?;
        let active_adds_by_path: HashMap<&str, &Add> = self
            .quad_table
            .active_files()
            .iter()
            .map(|add| (add.path.as_str(), add))
            .collect();

        let schema = self.quad_delta_table.snapshot()?.snapshot().arrow_schema();
        let sort_columns = self
            .quad_table
            .components()
            .inner()
            .iter()
            .map(|c| c.column_name())
            .collect::<Vec<_>>();
        let mut writer = create_delta_writer(
            &self.quad_delta_table,
            Arc::clone(&schema),
            &self.state.default_table_options().parquet,
            &sort_columns,
        )?;

        let mut stream = sorted_deduped.execute(0, self.state.task_ctx())?;
        let mut chunk_batches: Vec<RecordBatch> = Vec::new();
        let mut chunk_bytes: usize = 0;

        while let Some(batch_result) = stream.next().await {
            let batch = batch_result?;
            if batch.num_rows() == 0 {
                continue;
            }
            chunk_bytes += batch.get_array_memory_size();
            chunk_batches.push(batch);

            if chunk_bytes >= self.max_chunk_bytes {
                let to_process = std::mem::take(&mut chunk_batches);
                chunk_bytes = 0;
                Box::pin(self.write_deduplicated_add_chunk(
                    to_process,
                    &active_compaction_files,
                    &active_adds_by_path,
                    &schema,
                    &mut writer,
                ))
                .await?;
            }
        }

        if !chunk_batches.is_empty() {
            Box::pin(self.write_deduplicated_add_chunk(
                chunk_batches,
                &active_compaction_files,
                &active_adds_by_path,
                &schema,
                &mut writer,
            ))
            .await?;
        }

        let files_to_add: Vec<Action> =
            writer.close().await?.into_iter().map(Action::Add).collect();
        let result_table = self.commit_transaction(files_to_add).await?;
        Ok((
            result_table,
            self.changeset.version_range().ending_version(),
        ))
    }

    async fn write_deduplicated_add_chunk(
        &self,
        chunk_batches: Vec<RecordBatch>,
        active_compaction_files: &[CompactionFile],
        active_adds_by_path: &HashMap<&str, &Add>,
        schema: &SchemaRef,
        writer: &mut DeltaWriter,
    ) -> Result<(), DeltaQuadsStorageError> {
        let chunk_range = self.compute_sorted_batches_key_range(&chunk_batches)?;
        let overlapping_paths: HashSet<&str> = active_compaction_files
            .iter()
            .filter(|f| f.key_range.overlaps(&chunk_range))
            .map(|f| f.path.as_str())
            .collect();

        if overlapping_paths.is_empty() {
            for batch in &chunk_batches {
                let aligned =
                    RecordBatch::try_new(Arc::clone(schema), batch.columns().to_vec())?;
                writer.write(&aligned).await?;
            }
            return Ok(());
        }

        let overlapping_adds: Vec<Add> = overlapping_paths
            .into_iter()
            .filter_map(|path| active_adds_by_path.get(path).copied().cloned())
            .collect();

        let net_new_plan = self
            .build_anti_join_plan(chunk_batches, &overlapping_adds, &chunk_range)
            .await?;
        let sorted_net_new = self.sort_for_quad_table(net_new_plan)?;
        let mut net_new_stream = sorted_net_new.execute(0, self.state.task_ctx())?;
        while let Some(batch_result) = net_new_stream.next().await {
            let batch = batch_result?;
            if batch.num_rows() == 0 {
                continue;
            }
            let aligned =
                RecordBatch::try_new(Arc::clone(schema), batch.columns().to_vec())?;
            writer.write(&aligned).await?;
        }

        Ok(())
    }

    /// Starts a full rewrite of the quad_table, removing all existing files while adding the newly
    /// written files.
    async fn full_rewrite(
        &mut self,
    ) -> Result<(DeltaTable, u64), DeltaQuadsStorageError> {
        let plan_result = DeltaQuadsStorageScanPlanBuilder::new(
            self.state.clone(),
            QuadPattern::all_quads(),
            self.quad_table.encoding(),
        )
        .with_quad_table(self.quad_table.clone())
        .with_changeset(Arc::clone(&self.changeset))
        .build()
        .await?;

        let sorted_physical_plan = self.sort_for_quad_table(plan_result.scan)?;

        let files_to_add = self.write_new_files(sorted_physical_plan).await?;
        let files_to_remove = self.remove_all_files()?;
        let all_actions = [files_to_add, files_to_remove].concat();

        let result_table = self.commit_transaction(all_actions).await?;
        Ok((
            result_table,
            self.changeset.version_range().ending_version(),
        ))
    }

    /// Sorts `plan` by the quad table's sort columns into a single partition and removes
    /// duplicates within the batch.
    fn sort_and_deduplicate(
        &self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>, DeltaQuadsStorageError> {
        let ordering = self.build_lex_ordering(&plan.schema())?;
        let sorted = self.sort_for_quad_table(plan)?;
        Ok(Arc::new(SortedDistinctExec::new(
            sorted,
            LexRequirement::from(ordering),
        )))
    }

    /// Applies the correct sort order for this quad_table using physical expressions.
    fn sort_for_quad_table(
        &self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>, DeltaQuadsStorageError> {
        let ordering = self.build_lex_ordering(&plan.schema())?;
        let sorted_plan = Arc::new(
            SortExec::new(ordering.clone(), plan).with_preserve_partitioning(true),
        ) as Arc<dyn ExecutionPlan>;

        let mut rewritten_plan = self.optimize_physical_plan(sorted_plan)?;

        let should_merge = rewritten_plan
            .properties()
            .output_partitioning()
            .partition_count()
            > 1;
        if should_merge {
            rewritten_plan =
                Arc::new(SortPreservingMergeExec::new(ordering, rewritten_plan))
                    as Arc<dyn ExecutionPlan>;
        }

        Ok(rewritten_plan)
    }

    fn build_lex_ordering(
        &self,
        schema: &SchemaRef,
    ) -> Result<LexOrdering, DeltaQuadsStorageError> {
        let mut sort_exprs = Vec::new();
        for component in self.quad_table.components().inner() {
            let col_name = component.column_name();
            let col_idx = schema.index_of(col_name).map_err(|e| {
                DeltaQuadsStorageError::Other(format!(
                    "Column {col_name} not found in schema for sorting: {e}"
                ))
            })?;
            sort_exprs.push(PhysicalSortExpr {
                expr: Arc::new(Column::new(col_name, col_idx)),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            });
        }

        Ok(LexOrdering::new(sort_exprs).expect("Contains four columns"))
    }

    fn optimize_physical_plan(
        &self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>, DeltaQuadsStorageError> {
        let rules = [
            Arc::new(EnsureRequirements::new()) as Arc<dyn PhysicalOptimizerRule>,
            Arc::new(SanityCheckPlan::new()) as Arc<dyn PhysicalOptimizerRule>,
        ];
        let config = self.state.config_options();
        let mut rewritten = plan;
        for rule in rules {
            rewritten = rule.optimize(rewritten, config)?;
        }
        Ok(rewritten)
    }

    /// Computes the exact lexicographical [`KeyRange`] of non-empty `sorted_batches` (which are
    /// already sorted by `self.quad_table.components()`).
    fn compute_sorted_batches_key_range(
        &self,
        sorted_batches: &[RecordBatch],
    ) -> Result<KeyRange, DeltaQuadsStorageError> {
        let first_batch = sorted_batches.first().expect("sorted_batches is non-empty");
        let last_batch = sorted_batches.last().expect("sorted_batches is non-empty");
        let last_row = last_batch.num_rows() - 1;

        let schema = first_batch.schema();
        let mut min_values = Vec::with_capacity(4);
        let mut max_values = Vec::with_capacity(4);

        for component in self.quad_table.components().inner() {
            let col_idx = schema.index_of(component.column_name())?;
            min_values.push(ScalarValue::try_from_array(first_batch.column(col_idx), 0)?);
            max_values.push(ScalarValue::try_from_array(
                last_batch.column(col_idx),
                last_row,
            )?);
        }

        Ok(KeyRange::new(
            KeyTuple::new(min_values),
            KeyTuple::new(max_values),
        ))
    }

    /// Extracts [`CompactionFile`] key ranges for all non-empty active files in the table.
    async fn extract_active_compaction_files(
        &self,
    ) -> Result<Vec<CompactionFile>, DeltaQuadsStorageError> {
        let sort_columns: Vec<&str> = self
            .quad_table
            .components()
            .inner()
            .iter()
            .map(|c| c.column_name())
            .collect();
        let config =
            SortedCompactionConfig::for_table(&self.quad_delta_table, sort_columns)?;
        extract_compaction_files(&self.quad_delta_table, &config).await
    }

    /// Builds a `LeftAnti` hash join (`incoming \ overlapping_existing`) with static range-filter
    /// pushdown onto the pruned overlapping Parquet files.
    async fn build_anti_join_plan(
        &self,
        incoming_batches: Vec<RecordBatch>,
        overlapping_adds: &[Add],
        incoming_range: &KeyRange,
    ) -> Result<Arc<dyn ExecutionPlan>, DeltaQuadsStorageError> {
        let incoming_schema = incoming_batches[0].schema();
        let incoming_plan = MemorySourceConfig::try_new_exec(
            &[incoming_batches],
            Arc::clone(&incoming_schema),
            None,
        )?;

        let existing_scan = self
            .scan_overlapping_files(overlapping_adds, incoming_range)
            .await?;

        let existing_schema = existing_scan.schema();
        let mut join_on = Vec::with_capacity(4);
        for component in self.quad_table.components().inner() {
            let name = component.column_name();
            let l_idx = incoming_schema.index_of(name)?;
            let r_idx = existing_schema.index_of(name)?;
            join_on.push((
                Arc::new(Column::new(name, l_idx)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new(name, r_idx)) as Arc<dyn PhysicalExpr>,
            ));
        }

        // Build side = incoming (bounded by the changeset), probe side = pruned existing files.
        let anti_join = Arc::new(HashJoinExec::try_new(
            incoming_plan,
            existing_scan,
            join_on,
            None,
            &JoinType::LeftAnti,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNull,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        self.optimize_physical_plan(anti_join)
    }

    /// Scans only `overlapping_adds` with a sound range filter derived from `incoming_range` so
    /// Parquet row-group pruning, sorted binary search, and Bloom filters skip non-matching data.
    async fn scan_overlapping_files(
        &self,
        overlapping_adds: &[Add],
        incoming_range: &KeyRange,
    ) -> Result<Arc<dyn ExecutionPlan>, DeltaQuadsStorageError> {
        let table_uri = self.quad_table.log_store().config().location().clone();
        let table_path = object_store::path::Path::from(table_uri.path());

        let num_partitions = self
            .state
            .config_options()
            .execution
            .target_partitions
            .max(1);
        let mut file_groups = vec![Vec::new(); num_partitions];
        for (i, add) in overlapping_adds.iter().enumerate() {
            let partitioned_file =
                PartitionedFile::new_from_meta(add_to_object_meta(&table_path, add)?);
            file_groups[i % num_partitions].push(partitioned_file);
        }
        file_groups.retain(|g| !g.is_empty());
        let file_groups: Vec<FileGroup> =
            file_groups.into_iter().map(FileGroup::new).collect();

        let mut builder = ParquetQuadScanBuilder::new(
            &self.state,
            self.quad_table.encoding(),
            table_uri.as_object_store_url(),
            file_groups,
        )
        .with_quad_pattern(QuadPattern::all_quads())
        .with_pushdown_projection(PushdownProjection::No)
        .with_eager_pruning(true);

        if let Some(filter) = self.build_range_filter_expr(incoming_range) {
            builder = builder.with_additional_filter(filter);
        }

        Ok(builder.build().await?)
    }

    /// Builds a sound logical filter over the leading sort columns matching `incoming_range`
    /// (`nulls_first: true`).
    fn build_range_filter_expr(&self, incoming_range: &KeyRange) -> Option<Expr> {
        let mut predicates = Vec::new();
        let min_vals = incoming_range.min().values();
        let max_vals = incoming_range.max().values();

        for (i, component) in self.quad_table.components().inner().iter().enumerate() {
            let name = component.column_name();
            let min_v = &min_vals[i];
            let max_v = &max_vals[i];

            let is_struct = matches!(
                min_v.data_type(),
                datafusion::arrow::datatypes::DataType::Struct(_)
            );
            match (min_v.is_null(), max_v.is_null()) {
                (true, true) => {
                    predicates.push(col(name).is_null());
                }
                (false, false) if min_v == max_v => {
                    if !is_struct {
                        predicates.push(col(name).eq(lit(min_v.clone())));
                    }
                }
                (true, false) => {
                    if !is_struct {
                        predicates.push(
                            col(name).is_null().or(col(name).lt_eq(lit(max_v.clone()))),
                        );
                    }
                    break;
                }
                (false, false) => {
                    if !is_struct {
                        predicates.push(col(name).gt_eq(lit(min_v.clone())));
                        predicates.push(col(name).lt_eq(lit(max_v.clone())));
                    }
                    break;
                }
                (false, true) => {
                    // Unreachable with `nulls_first: true`, but break defensively.
                    break;
                }
            }
        }

        conjunction(predicates)
    }

    async fn write_new_files(
        &self,
        quads: Arc<dyn ExecutionPlan>,
    ) -> Result<Vec<Action>, DeltaQuadsStorageError> {
        let quads: Arc<dyn ExecutionPlan> = quads;
        if quads.output_partitioning().partition_count() != 1 {
            return Err(DeltaQuadsStorageError::Other(
                "QuadTable update requires a single partition".to_string(),
            ));
        }

        let schema = self.quad_delta_table.snapshot()?.snapshot().arrow_schema();
        let sort_columns = self
            .quad_table
            .components()
            .inner()
            .iter()
            .map(|c| c.column_name())
            .collect::<Vec<_>>();
        let mut writer = create_delta_writer(
            &self.quad_delta_table,
            Arc::clone(&schema),
            &self.state.default_table_options().parquet,
            &sort_columns,
        )?;

        // The writer starts new files once the target file size is reached. As the input is a
        // single sorted partition, the files do not overlap.
        let mut stream = quads.execute(0, self.state.task_ctx())?;
        while let Some(batch_result) = stream.next().await {
            let batch = batch_result?;
            if batch.num_rows() == 0 {
                continue;
            }

            let aligned_batch =
                RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec())?;
            writer.write(&aligned_batch).await?;
        }

        let add_actions = writer.close().await?;
        Ok(add_actions.into_iter().map(Action::Add).collect())
    }

    /// Removes all files from the current snapshot of the table.
    fn remove_all_files(&self) -> Result<Vec<Action>, DeltaQuadsStorageError> {
        let deletion_timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| DeltaQuadsStorageError::Other(e.to_string()))?
            .as_millis() as i64;

        let remove_actions: Vec<Action> = self
            .quad_delta_table
            .snapshot()?
            .log_data()
            .into_iter()
            .map(|file| {
                #[allow(deprecated)]
                let add = file.add_action();
                Action::Remove(Remove {
                    path: add.path.clone(),
                    deletion_timestamp: Some(deletion_timestamp),
                    data_change: true,
                    extended_file_metadata: Some(true),
                    partition_values: Some(add.partition_values.clone()),
                    size: Some(add.size),
                    tags: add.tags.clone(),
                    deletion_vector: add.deletion_vector.clone(),
                    base_row_id: add.base_row_id,
                    default_row_commit_version: add.default_row_commit_version,
                })
            })
            .collect();

        Ok(remove_actions)
    }

    async fn commit_transaction(
        &mut self,
        actions: Vec<Action>,
    ) -> Result<DeltaTable, DeltaQuadsStorageError> {
        let log_store = self.quad_delta_table.log_store();
        let snapshot = self.quad_delta_table.snapshot()?;

        let operation = DeltaOperation::Write {
            mode: SaveMode::Append,
            partition_by: None,
            predicate: None,
        };

        let sync_txn = Transaction {
            app_id: DeltaQuadsQuadTable::APP_ID.to_string(),
            version: self.changeset.version_range().ending_version() as i64,
            last_updated: None,
        };

        let commit_props = deltalake::kernel::transaction::CommitProperties::default()
            .with_application_transaction(sync_txn);

        let commit_builder = CommitBuilder::from(commit_props).with_actions(actions);

        let _finalized = commit_builder
            .build(Some(snapshot), log_store, operation)
            .await?;

        let mut table = self.quad_delta_table.clone();
        table.load().await?;

        Ok(table)
    }
}

#[cfg(test)]
mod tests {
    use super::DeltaStorageQuadTableUpdater;
    use crate::log::DeltaStorageLogVersionRange;
    use crate::{DeltaQuadsStorage, DeltaQuadsStorageBuilder, LoadMode};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use deltalake::DeltaTable;
    use deltalake::logstore::{IORuntime, StorageConfig, logstore_with};
    use object_store::local::LocalFileSystem;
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
            Self::with_config(
                SessionConfig::default().with_target_partitions(2),
                quad_tables,
            )
            .await
        }

        async fn with_config(
            config: SessionConfig,
            quad_tables: Vec<QuadTableName>,
        ) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let url = Url::from_directory_path(dir.path()).unwrap();
            let store = Arc::new(LocalFileSystem::new());
            let log_store = logstore_with(
                Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
                &url,
                StorageConfig::default()
                    .with_io_runtime(IORuntime::RT(Handle::current())),
            )
            .unwrap();

            let ctx = SessionContext::new_with_config(config);
            ctx.runtime_env().register_object_store(&url, store);

            let storage = DeltaQuadsStorageBuilder::new()
                .with_log_store(log_store)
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

        async fn insert_and_optimize(&self, quads: &[Quad]) {
            self.insert(quads).await;
            self.storage
                .optimize(&self.ctx.state(), OptimizeMode::Auto)
                .await
                .unwrap();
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

        async fn quad_count(&self) -> usize {
            self.storage
                .snapshot()
                .await
                .unwrap()
                .len(&self.ctx.state())
                .await
                .unwrap()
        }

        async fn validate(&self) {
            self.storage.validate(&self.ctx.state()).await.unwrap();
        }

        /// Applies pending log changes to quad table 0 using an explicit `max_chunk_bytes` limit
        /// and returns a freshly reloaded [`TestStorage`] reflecting the commit.
        async fn apply_update_with_max_chunk_bytes(
            &self,
            max_chunk_bytes: usize,
        ) -> TestStorage {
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

            let log_store = logstore_with(
                Arc::new(LocalFileSystem::new()) as Arc<dyn object_store::ObjectStore>,
                &self.url,
                StorageConfig::default()
                    .with_io_runtime(IORuntime::RT(Handle::current())),
            )
            .unwrap();
            let reloaded = DeltaQuadsStorageBuilder::new()
                .with_log_store(log_store)
                .with_load_mode(LoadMode::Load(Box::new(self.ctx.state())))
                .with_encoding(QuadStorageEncodingName::PlainTerm)
                .with_quad_tables(vec![QuadTableName::GSPO])
                .build()
                .await
                .unwrap();

            TestStorage {
                _dir: tempfile::tempdir().unwrap(),
                url: self.url.clone(),
                ctx: self.ctx.clone(),
                storage: reloaded,
            }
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

    #[tokio::test]
    async fn incremental_add_appends_without_rewriting_base_file() {
        let env = TestStorage::new(vec![QuadTableName::GSPO, QuadTableName::GPOS]).await;

        env.insert_and_optimize(&[
            quad(None, "http://ex/s1", "http://ex/p", "http://ex/o1"),
            quad(None, "http://ex/s5", "http://ex/p", "http://ex/o5"),
        ])
        .await;
        let base_files = env.active_file_paths(0).await;
        assert_eq!(base_files.len(), 1);

        // Overlapping addition must append a new file without rewriting the base file.
        env.insert_and_optimize(&[quad(
            None,
            "http://ex/s3",
            "http://ex/p",
            "http://ex/o3",
        )])
        .await;

        let files_after = env.active_file_paths(0).await;
        assert_eq!(files_after.len(), 2);
        assert!(files_after.contains(&base_files[0]));
        env.validate().await;
        assert_eq!(env.quad_count().await, 3);
    }

    #[tokio::test]
    async fn incremental_add_drops_existing_and_intra_batch_duplicates() {
        let env = TestStorage::new(vec![QuadTableName::GSPO, QuadTableName::GPOS]).await;

        env.insert_and_optimize(&[
            quad(None, "http://ex/s1", "http://ex/p", "http://ex/o1"),
            quad(
                Some("http://ex/g1"),
                "http://ex/s2",
                "http://ex/p",
                "http://ex/o2",
            ),
        ])
        .await;

        // Contains: duplicate default-graph quad (NULL graph), duplicate named-graph quad,
        // intra-batch duplicate, and 2 genuinely new quads.
        env.insert_and_optimize(&[
            quad(None, "http://ex/s1", "http://ex/p", "http://ex/o1"),
            quad(
                Some("http://ex/g1"),
                "http://ex/s2",
                "http://ex/p",
                "http://ex/o2",
            ),
            quad(None, "http://ex/s3", "http://ex/p", "http://ex/o3"),
            quad(None, "http://ex/s3", "http://ex/p", "http://ex/o3"),
            quad(
                Some("http://ex/g1"),
                "http://ex/s4",
                "http://ex/p",
                "http://ex/o4",
            ),
        ])
        .await;

        env.validate().await;
        assert_eq!(env.quad_count().await, 4);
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
        assert_eq!(
            env.storage.quad_tables()[0]
                .snapshot()
                .await
                .unwrap()
                .log_transaction_version(),
            2
        );
        env.validate().await;
    }

    #[tokio::test]
    async fn incremental_add_triggers_minor_compaction_at_tier_threshold() {
        let env = TestStorage::new(vec![QuadTableName::GSPO, QuadTableName::GPOS]).await;

        for i in 1..=3 {
            env.insert_and_optimize(&[quad(
                None,
                &format!("http://ex/s{i}"),
                "http://ex/p",
                &format!("http://ex/o{i}"),
            )])
            .await;
            assert_eq!(env.active_file_paths(0).await.len(), i);
        }

        // 4th small file hits DEFAULT_MIN_FILES_PER_TIER (= 4) and compacts down to 1 file.
        env.insert_and_optimize(&[quad(
            None,
            "http://ex/s4",
            "http://ex/p",
            "http://ex/o4",
        )])
        .await;
        assert_eq!(env.active_file_paths(0).await.len(), 1);
        assert_eq!(env.active_file_paths(1).await.len(), 1);
        env.validate().await;
        assert_eq!(env.quad_count().await, 4);
    }

    #[tokio::test]
    async fn optimize_full_compacts_when_quad_tables_are_up_to_date() {
        let env = TestStorage::new(vec![QuadTableName::GSPO, QuadTableName::GPOS]).await;

        // Two small writes with Auto leave 2 active files per quad table (below minor threshold),
        // and quad tables are already at the latest log version.
        for i in 1..=2 {
            env.insert_and_optimize(&[quad(
                None,
                &format!("http://ex/s{i}"),
                "http://ex/p",
                &format!("http://ex/o{i}"),
            )])
            .await;
        }
        assert_eq!(env.active_file_paths(0).await.len(), 2);
        assert_eq!(env.active_file_paths(1).await.len(), 2);

        // Auto optimize again while up-to-date is a no-op because file count is below threshold.
        env.storage
            .optimize(&env.ctx.state(), OptimizeMode::Auto)
            .await
            .unwrap();
        assert_eq!(env.active_file_paths(0).await.len(), 2);
        assert_eq!(env.active_file_paths(1).await.len(), 2);

        // Full optimize compacts all files into 1 file per quad table even with no new log writes.
        env.storage
            .optimize(&env.ctx.state(), OptimizeMode::Full)
            .await
            .unwrap();
        assert_eq!(env.active_file_paths(0).await.len(), 1);
        assert_eq!(env.active_file_paths(1).await.len(), 1);
        env.validate().await;
        assert_eq!(env.quad_count().await, 2);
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
        )
        .await;

        // Base table has 5 even subjects: s00, s02, s04, s06, s08 (1 file).
        let even_quads: Vec<Quad> = [0, 2, 4, 6, 8]
            .into_iter()
            .map(|i| {
                quad(
                    None,
                    &format!("http://ex/s{i:02}"),
                    "http://ex/p",
                    "http://ex/o",
                )
            })
            .collect();
        env.insert_and_optimize(&even_quads).await;

        // Insert s00..s09 (5 duplicates of base + 5 new odd subjects) and apply with 1-byte chunks.
        let all_ten_quads: Vec<Quad> = (0..10)
            .map(|i| {
                quad(
                    None,
                    &format!("http://ex/s{i:02}"),
                    "http://ex/p",
                    "http://ex/o",
                )
            })
            .collect();
        env.insert(&all_ten_quads).await;

        let reloaded = env.apply_update_with_max_chunk_bytes(1).await;

        // All 5 chunks share one DeltaWriter -> 1 base file + 1 net-new file, 10 unique quads.
        assert_eq!(reloaded.active_file_paths(0).await.len(), 2);
        reloaded.validate().await;
        assert_eq!(reloaded.quad_count().await, 10);
    }
}
