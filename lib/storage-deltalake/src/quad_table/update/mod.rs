mod deletions;
mod row_matcher;
#[cfg(test)]
mod tests;

use crate::compaction::{
    CompactionFile, KeyRange, KeyTuple, SortedCompactionConfig, extract_compaction_files,
};
use crate::deletion_vector::DeletionVectorFetcher;
use crate::error::DeltaQuadsStorageError;
use crate::log::{ChangesetContext, DeltaQuadsStorageLogChangesetRef};
use crate::quad_table::{
    DeltaQuadsQuadTable, DeltaQuadsQuadTableSnapshot, add_to_object_meta,
    table_deletion_vector_write_rewrite_threshold, table_deletion_vectors_enabled,
};
use crate::writer::create_delta_writer;
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{JoinType, NullEquality};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::execution::{SendableRecordBatchStream, SessionState};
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
use deltalake::kernel::{Action, Add, Transaction};
use deltalake::operations::write::writer::DeltaWriter;
use deltalake::protocol::{DeltaOperation, SaveMode};
use futures::StreamExt;
use rdf_fusion_logical::quad_pattern::QuadPattern;
use rdf_fusion_physical::distinct::SortedDistinctExec;
use rdf_fusion_storage_parquet::{
    DeletionVector, ParquetQuadScanBuilder, PushdownProjection,
};
use roaring::RoaringTreemap;
use std::collections::HashMap;
use std::sync::Arc;

/// Maximum in-memory Arrow byte size buffered per sorted chunk during incremental updates.
///
/// Keeps memory bounded on arbitrarily large bulk inserts or removals while allowing small and
/// medium updates to execute in a single chunk.
const DEFAULT_INCREMENTAL_ADD_CHUNK_BYTES: usize = 128 * 1024 * 1024;

/// Maximum number of distinct values emitted in an `IN (...)` pruning filter for the first
/// non-constant leading sort column of a chunk before falling back to a `[min, max]` range.
const MAX_IN_LIST_FILTER_VALUES: usize = 1024;

/// Lazily loaded [`DeletionVector`] state for an active Parquet file.
enum LazyDeletionVector {
    Unloaded,
    Loaded(Option<DeletionVector>),
}

/// Pending deletion mutation accumulated for a single active file during Phases 1–2.
enum FileMutation {
    Unchanged,
    Dropped,
    DeleteRows(RoaringTreemap),
}

/// Per-file state tracked across the phases of a single atomic quad-table update.
struct ActiveFileState {
    add: Add,
    key_range: KeyRange,
    total_rows: Option<u64>,
    existing_dv: LazyDeletionVector,
    mutation: FileMutation,
}

impl ActiveFileState {
    fn from_compaction_file(file: CompactionFile, add: Add) -> Self {
        let existing_dv = if add.deletion_vector.is_some() {
            LazyDeletionVector::Unloaded
        } else {
            LazyDeletionVector::Loaded(None)
        };
        Self {
            add,
            key_range: file.key_range,
            total_rows: file.total_rows,
            existing_dv,
            mutation: FileMutation::Unchanged,
        }
    }

    fn from_rewritten(add: Add, key_range: KeyRange) -> Self {
        Self {
            add,
            key_range,
            total_rows: None,
            existing_dv: LazyDeletionVector::Loaded(None),
            mutation: FileMutation::Unchanged,
        }
    }

    fn is_dropped(&self) -> bool {
        matches!(self.mutation, FileMutation::Dropped)
    }

    fn mark_dropped(&mut self) {
        self.mutation = FileMutation::Dropped;
    }

    fn record_deleted_rows(&mut self, rows: Vec<u64>) {
        if rows.is_empty() || self.is_dropped() {
            return;
        }
        match &mut self.mutation {
            FileMutation::Unchanged => {
                let mut treemap = RoaringTreemap::new();
                treemap.extend(rows);
                self.mutation = FileMutation::DeleteRows(treemap);
            }
            FileMutation::DeleteRows(treemap) => {
                treemap.extend(rows);
            }
            FileMutation::Dropped => {}
        }
    }

    /// Returns this file's current [`DeletionVector`], fetching it lazily via `fetcher` on first
    /// access.
    async fn load_dv(
        &mut self,
        fetcher: &DeletionVectorFetcher,
    ) -> Result<Option<DeletionVector>, DeltaQuadsStorageError> {
        if matches!(self.existing_dv, LazyDeletionVector::Unloaded) {
            let loaded = match self.add.deletion_vector.as_ref() {
                Some(desc) => {
                    let dv = fetcher.fetch(desc).await?;
                    (!dv.is_empty()).then_some(dv)
                }
                None => None,
            };
            self.existing_dv = LazyDeletionVector::Loaded(loaded);
        }
        match &self.existing_dv {
            LazyDeletionVector::Loaded(dv) => Ok(dv.clone()),
            LazyDeletionVector::Unloaded => unreachable!(),
        }
    }

    fn apply_updated_dv(&mut self, updated_add: Add, dv: DeletionVector) {
        self.add = updated_add;
        self.existing_dv = LazyDeletionVector::Loaded(Some(dv));
        self.mutation = FileMutation::Unchanged;
    }
}

/// Mutable working state of a quad table tracked across the phases of a single atomic update.
struct ActiveTableState {
    files: Vec<ActiveFileState>,
    dv_fetcher: DeletionVectorFetcher,
}

impl ActiveTableState {
    async fn load(
        state: &SessionState,
        quad_table: &DeltaQuadsQuadTableSnapshot,
        delta_table: &DeltaTable,
    ) -> Result<Self, DeltaQuadsStorageError> {
        let sort_columns: Vec<&str> = quad_table
            .components()
            .inner()
            .iter()
            .map(|c| c.column_name())
            .collect();
        let config = SortedCompactionConfig::for_table(delta_table, sort_columns)?;
        let compaction_files = extract_compaction_files(delta_table, &config).await?;

        let adds_by_path: HashMap<&str, &Add> = quad_table
            .active_files()
            .iter()
            .map(|add| (add.path.as_str(), add))
            .collect();
        let files = compaction_files
            .into_iter()
            .filter_map(|file| {
                let add = (*adds_by_path.get(file.path.as_str())?).clone();
                Some(ActiveFileState::from_compaction_file(file, add))
            })
            .collect();

        let dv_fetcher =
            DeletionVectorFetcher::new(state, quad_table.log_store().as_ref());

        Ok(Self { files, dv_fetcher })
    }

    fn has_pending_deletions(&self) -> bool {
        self.files
            .iter()
            .any(|f| !matches!(f.mutation, FileMutation::Unchanged))
    }
}

/// Implements the incremental updating process for a [`DeltaQuadsQuadTable`].
pub struct DeltaStorageQuadTableUpdater {
    /// The quad_table to update.
    quad_table: DeltaQuadsQuadTableSnapshot,
    /// The delta table to update.
    quad_delta_table: DeltaTable,
    /// The target version to update to.
    changeset: DeltaQuadsStorageLogChangesetRef,
    /// The session state to use.
    state: SessionState,
    /// Maximum in-memory byte budget per chunk for incremental updates.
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

    /// Applies the update to the quad_table incrementally in a single atomic Delta commit.
    ///
    /// - Initial loads into an empty table sort, deduplicate, and write files directly.
    /// - Cleared graphs and removed quads update only overlapping files (dropping 100%-deleted
    ///   files, rewriting files when deletion vectors are disabled or the write-time deleted-row
    ///   ratio threshold is reached, and persisting Deletion Vectors otherwise).
    /// - Added quads are deduplicated against only overlapping post-deletion active files via an
    ///   anti-join and appended as new sorted files.
    pub async fn apply_update(
        mut self,
    ) -> Result<(DeltaTable, u64), DeltaQuadsStorageError> {
        let context = ChangesetContext {
            intended_sort_order: Some(self.quad_table.components()),
        };

        let cleared = self.changeset.cleared_graphs(&context, &self.state).await?;
        let removed = self.changeset.removed_quads(&context, &self.state).await?;
        let added = self.changeset.added_quads(&context, &self.state).await?;

        // Fast path: empty quad table (nothing to delete or anti-join against).
        if self.quad_table.active_files().is_empty() {
            let actions = match added {
                Some(added_plan) => {
                    let sorted_deduped = self.sort_and_deduplicate(added_plan)?;
                    self.write_plan_to_delta_files(sorted_deduped)
                        .await?
                        .into_iter()
                        .map(Action::Add)
                        .collect()
                }
                None => Vec::new(),
            };
            let result_table = self.commit_transaction(actions).await?;
            return Ok((
                result_table,
                self.changeset.version_range().ending_version(),
            ));
        }

        // No-op changeset on a non-empty table: just advance the application transaction version.
        if cleared.is_none() && removed.is_none() && added.is_none() {
            let result_table = self.commit_transaction(Vec::new()).await?;
            return Ok((
                result_table,
                self.changeset.version_range().ending_version(),
            ));
        }

        Box::pin(self.incremental_update(cleared, removed, added)).await
    }

    async fn incremental_update(
        &mut self,
        cleared_plan: Option<Arc<dyn ExecutionPlan>>,
        removed_plan: Option<Arc<dyn ExecutionPlan>>,
        added_plan: Option<Arc<dyn ExecutionPlan>>,
    ) -> Result<(DeltaTable, u64), DeltaQuadsStorageError> {
        let enable_dvs = table_deletion_vectors_enabled(&self.quad_delta_table)?;
        let write_rewrite_threshold =
            table_deletion_vector_write_rewrite_threshold(&self.quad_delta_table)?;

        let mut table_state =
            ActiveTableState::load(&self.state, &self.quad_table, &self.quad_delta_table)
                .await?;

        // Phase 1: Cleared graphs.
        if let Some(cleared_plan) = cleared_plan {
            Box::pin(self.apply_cleared_graphs(cleared_plan, &mut table_state)).await?;
        }

        // Phase 2: Removed quads (streamed in memory-bounded sorted chunks).
        if let Some(removed_plan) = removed_plan {
            Box::pin(self.apply_removed_quads(removed_plan, &mut table_state)).await?;
        }

        // Phase 3: Materialize per-file deletion actions (drop / rewrite / DV update).
        let mut actions = if table_state.has_pending_deletions() {
            Box::pin(self.materialize_deletion_actions(
                &mut table_state,
                enable_dvs,
                write_rewrite_threshold,
            ))
            .await?
        } else {
            Vec::new()
        };

        // Phase 4: Apply any added quads against the post-deletion table state.
        if let Some(added_plan) = added_plan {
            let add_actions =
                Box::pin(self.write_incremental_adds(added_plan, &mut table_state))
                    .await?;
            actions.extend(add_actions);
        }

        // Phase 5: Commit all actions atomically.
        let result_table = self.commit_transaction(actions).await?;
        Ok((
            result_table,
            self.changeset.version_range().ending_version(),
        ))
    }

    async fn write_incremental_adds(
        &self,
        added_plan: Arc<dyn ExecutionPlan>,
        table_state: &mut ActiveTableState,
    ) -> Result<Vec<Action>, DeltaQuadsStorageError> {
        let sorted_deduped = self.sort_and_deduplicate(added_plan)?;
        let schema = self.quad_delta_table.snapshot()?.snapshot().arrow_schema();
        let mut writer = self.create_writer(&schema)?;
        let mut chunks = ByteChunkStream::new(
            sorted_deduped.execute(0, self.state.task_ctx())?,
            self.max_chunk_bytes,
        );
        while let Some(chunk_batches) = chunks.next_chunk().await? {
            Box::pin(self.write_deduplicated_add_chunk(
                chunk_batches,
                table_state,
                &schema,
                &mut writer,
            ))
            .await?;
        }

        Ok(writer.close().await?.into_iter().map(Action::Add).collect())
    }

    async fn write_deduplicated_add_chunk(
        &self,
        chunk_batches: Vec<RecordBatch>,
        table_state: &mut ActiveTableState,
        schema: &SchemaRef,
        writer: &mut DeltaWriter,
    ) -> Result<(), DeltaQuadsStorageError> {
        let chunk_range = self.compute_sorted_batches_key_range(&chunk_batches)?;
        let mut overlapping_files: Vec<(Add, Option<DeletionVector>)> = Vec::new();
        for file in &mut table_state.files {
            if !file.is_dropped() && file.key_range.overlaps(&chunk_range) {
                let dv = file.load_dv(&table_state.dv_fetcher).await?;
                overlapping_files.push((file.add.clone(), dv));
            }
        }

        if overlapping_files.is_empty() {
            for batch in &chunk_batches {
                let aligned =
                    RecordBatch::try_new(Arc::clone(schema), batch.columns().to_vec())?;
                writer.write(&aligned).await?;
            }
            return Ok(());
        }

        let file_refs: Vec<(&Add, Option<&DeletionVector>)> = overlapping_files
            .iter()
            .map(|(add, dv)| (add, dv.as_ref()))
            .collect();
        let net_new_plan = self
            .build_anti_join_plan(chunk_batches, &file_refs, &chunk_range)
            .await?;
        let sorted_net_new = self.sort_for_quad_table(net_new_plan)?;
        let stream = sorted_net_new.execute(0, self.state.task_ctx())?;
        write_stream_to_writer(stream, schema, writer).await
    }

    fn sort_columns(&self) -> Vec<&str> {
        self.quad_table
            .components()
            .inner()
            .iter()
            .map(|c| c.column_name())
            .collect()
    }

    fn create_writer(
        &self,
        schema: &SchemaRef,
    ) -> Result<DeltaWriter, DeltaQuadsStorageError> {
        let sort_columns = self.sort_columns();
        create_delta_writer(
            &self.quad_delta_table,
            Arc::clone(schema),
            &self.state.default_table_options().parquet,
            &sort_columns,
        )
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

        if rewritten_plan
            .properties()
            .output_partitioning()
            .partition_count()
            > 1
        {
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
        for col_name in self.sort_columns() {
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

        for col_name in self.sort_columns() {
            let col_idx = schema.index_of(col_name)?;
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

    /// Builds a `LeftAnti` hash join (`incoming \ overlapping_existing`) with static range/`IN`
    /// filter pushdown onto the pruned overlapping Parquet files.
    async fn build_anti_join_plan(
        &self,
        incoming_batches: Vec<RecordBatch>,
        overlapping_files: &[(&Add, Option<&DeletionVector>)],
        incoming_range: &KeyRange,
    ) -> Result<Arc<dyn ExecutionPlan>, DeltaQuadsStorageError> {
        let incoming_schema = incoming_batches[0].schema();
        let filter = self.build_chunk_filter_expr(&incoming_batches, incoming_range)?;
        let incoming_plan = MemorySourceConfig::try_new_exec(
            &[incoming_batches],
            Arc::clone(&incoming_schema),
            None,
        )?;

        let existing_scan = self.scan_files(overlapping_files, filter).await?;

        let existing_schema = existing_scan.schema();
        let mut join_on = Vec::with_capacity(4);
        for name in self.sort_columns() {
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

    /// Scans `files` with their attached [`DeletionVector`]s and an optional pruning filter.
    async fn scan_files(
        &self,
        files: &[(&Add, Option<&DeletionVector>)],
        pruning_filter: Option<Expr>,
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
        for (i, (add, dv)) in files.iter().enumerate() {
            let mut partitioned_file =
                PartitionedFile::new_from_meta(add_to_object_meta(&table_path, add)?);
            if let Some(dv) = dv {
                partitioned_file = partitioned_file.with_extension((*dv).clone());
            }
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

        if let Some(filter) = pruning_filter {
            builder = builder.with_additional_filter(filter);
        }

        Ok(builder.build().await?)
    }

    /// Builds a sound logical pruning filter over the leading sort columns matching
    /// `sorted_batches` (`nulls_first: true`).
    ///
    /// For the first non-constant leading sort column, emits an `IN (...)` list when the chunk
    /// contains at most [`MAX_IN_LIST_FILTER_VALUES`] distinct non-null values (enabling exact
    /// page-index binary search and Bloom filter pruning for sparse scattered updates), and
    /// falls back to a `[min, max]` range otherwise.
    fn build_chunk_filter_expr(
        &self,
        sorted_batches: &[RecordBatch],
        chunk_range: &KeyRange,
    ) -> Result<Option<Expr>, DeltaQuadsStorageError> {
        let mut predicates = Vec::new();
        let min_vals = chunk_range.min().values();
        let max_vals = chunk_range.max().values();

        for (i, name) in self.sort_columns().into_iter().enumerate() {
            let min_v = &min_vals[i];
            let max_v = &max_vals[i];

            let is_struct = matches!(min_v.data_type(), DataType::Struct(_));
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
                        if let Some(distinct) = collect_sorted_distinct_values(
                            sorted_batches,
                            name,
                            MAX_IN_LIST_FILTER_VALUES,
                        )? {
                            predicates.push(
                                col(name).in_list(
                                    distinct.into_iter().map(lit).collect(),
                                    false,
                                ),
                            );
                        } else {
                            predicates.push(col(name).gt_eq(lit(min_v.clone())));
                            predicates.push(col(name).lt_eq(lit(max_v.clone())));
                        }
                    }
                    break;
                }
                (false, true) => {
                    // Unreachable with `nulls_first: true`, but break defensively.
                    break;
                }
            }
        }

        Ok(conjunction(predicates))
    }

    /// Executes a single-partition sorted `plan` and writes it to new Parquet files via
    /// [`DeltaWriter`], returning the resulting [`Add`] actions.
    async fn write_plan_to_delta_files(
        &self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Vec<Add>, DeltaQuadsStorageError> {
        if plan.output_partitioning().partition_count() != 1 {
            return Err(DeltaQuadsStorageError::Other(
                "QuadTable update requires a single partition".to_string(),
            ));
        }

        let schema = self.quad_delta_table.snapshot()?.snapshot().arrow_schema();
        let mut writer = self.create_writer(&schema)?;
        let stream = plan.execute(0, self.state.task_ctx())?;
        write_stream_to_writer(stream, &schema, &mut writer).await?;
        Ok(writer.close().await?)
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

/// Collects up to `max_values` distinct values from `col_name` across `sorted_batches`, assuming
/// `col_name` is monotonically non-decreasing (true whenever all preceding sort columns are
/// constant). Returns `Ok(None)` if the column has more than `max_values` distinct values.
fn collect_sorted_distinct_values(
    sorted_batches: &[RecordBatch],
    col_name: &str,
    max_values: usize,
) -> Result<Option<Vec<ScalarValue>>, DeltaQuadsStorageError> {
    let mut values: Vec<ScalarValue> = Vec::new();
    for batch in sorted_batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let col_idx = batch.schema().index_of(col_name)?;
        let array = batch.column(col_idx);
        for row in 0..batch.num_rows() {
            let val = ScalarValue::try_from_array(array, row)?;
            if values.last() != Some(&val) {
                if values.len() >= max_values {
                    return Ok(None);
                }
                values.push(val);
            }
        }
    }
    Ok(Some(values))
}

/// Streams `stream` into `writer`, aligning each non-empty batch to `schema`.
async fn write_stream_to_writer(
    mut stream: SendableRecordBatchStream,
    schema: &SchemaRef,
    writer: &mut DeltaWriter,
) -> Result<(), DeltaQuadsStorageError> {
    while let Some(batch_result) = stream.next().await {
        let batch = batch_result?;
        if batch.num_rows() == 0 {
            continue;
        }
        let aligned = RecordBatch::try_new(Arc::clone(schema), batch.columns().to_vec())?;
        writer.write(&aligned).await?;
    }
    Ok(())
}

/// Buffers non-empty batches from a [`SendableRecordBatchStream`] into chunks up to
/// `max_chunk_bytes`.
struct ByteChunkStream {
    stream: SendableRecordBatchStream,
    max_chunk_bytes: usize,
}

impl ByteChunkStream {
    fn new(stream: SendableRecordBatchStream, max_chunk_bytes: usize) -> Self {
        Self {
            stream,
            max_chunk_bytes,
        }
    }

    async fn next_chunk(
        &mut self,
    ) -> Result<Option<Vec<RecordBatch>>, DeltaQuadsStorageError> {
        let mut chunk_batches: Vec<RecordBatch> = Vec::new();
        let mut chunk_bytes: usize = 0;

        while let Some(batch_result) = self.stream.next().await {
            let batch = batch_result?;
            if batch.num_rows() == 0 {
                continue;
            }
            chunk_bytes += batch.get_array_memory_size();
            chunk_batches.push(batch);
            if chunk_bytes >= self.max_chunk_bytes {
                return Ok(Some(chunk_batches));
            }
        }

        Ok((!chunk_batches.is_empty()).then_some(chunk_batches))
    }
}
