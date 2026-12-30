//! Incremental deletion handling (cleared graphs, removed quads, and per-file DV / rewrite
//! materialization).

use crate::compaction::{KeyRange, KeyTuple};
use crate::error::DeltaQuadsStorageError;
use crate::quad_table::update::row_matcher::{
    ParquetRowMatcher, extract_columns_by_name,
};
use crate::quad_table::update::{
    ActiveFileState, ActiveTableState, ByteChunkStream, DeltaStorageQuadTableUpdater,
    FileMutation,
};
use crate::quad_table::{build_remove_action, fetch_parquet_footer};
use datafusion::arrow::array::UInt32Array;
use datafusion::arrow::compute::{SortOptions, concat_batches, take};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::logical_expr::utils::disjunction;
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::scalar::ScalarValue;
use deltalake::kernel::Action;
use rdf_fusion_common::quads::COL_GRAPH;
use rdf_fusion_storage_parquet::DeletionVector;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const SORT_ASC_NULLS_FIRST: SortOptions = SortOptions {
    descending: false,
    nulls_first: true,
};

impl DeltaStorageQuadTableUpdater {
    /// Phase 1: Records wholly dropped files and per-file deleted row indices for cleared graphs.
    pub(super) async fn apply_cleared_graphs(
        &self,
        cleared_plan: Arc<dyn ExecutionPlan>,
        table_state: &mut ActiveTableState,
    ) -> Result<(), DeltaQuadsStorageError> {
        let batches = collect(cleared_plan, self.state.task_ctx()).await?;
        let mut unique_graphs: HashSet<ScalarValue> = HashSet::new();
        let mut graph_data_type: Option<DataType> = None;

        for batch in &batches {
            if batch.num_rows() == 0 {
                continue;
            }
            let g_idx = batch.schema().index_of(COL_GRAPH)?;
            let col_arr = batch.column(g_idx);
            graph_data_type.get_or_insert_with(|| col_arr.data_type().clone());
            for row in 0..batch.num_rows() {
                unique_graphs.insert(ScalarValue::try_from_array(col_arr, row)?);
            }
        }

        if unique_graphs.is_empty() {
            return Ok(());
        }

        let g_data_type = graph_data_type.expect("non-empty unique_graphs");
        let graph_sort_fields = vec![SortField::new_with_options(
            g_data_type,
            SORT_ASC_NULLS_FIRST,
        )];
        let cleared_scalars: Vec<ScalarValue> = unique_graphs.iter().cloned().collect();
        let target_rows =
            sort_graph_scalars_to_rows(&cleared_scalars, &graph_sort_fields)?;

        let g_pos = self
            .quad_table
            .components()
            .inner()
            .iter()
            .position(|c| c.column_name() == COL_GRAPH)
            .expect("quad table contains COL_GRAPH");

        let arrow_schema = self.quad_delta_table.snapshot()?.snapshot().arrow_schema();
        let matcher = ParquetRowMatcher::try_new(
            &self.state,
            self.quad_table.log_store(),
            &arrow_schema,
            build_cleared_graphs_filter_expr(&cleared_scalars),
            &[COL_GRAPH],
            &graph_sort_fields,
            target_rows,
            g_pos == 0,
        )?;

        let cleared_point_ranges: Vec<KeyRange> = if g_pos == 0 {
            cleared_scalars
                .iter()
                .map(|g| {
                    let point = KeyTuple::new(vec![g.clone()]);
                    KeyRange::new(point.clone(), point)
                })
                .collect()
        } else {
            Vec::new()
        };

        for file in &mut table_state.files {
            if file.is_dropped() {
                continue;
            }
            let g_min = &file.key_range.min().values()[g_pos];
            let g_max = &file.key_range.max().values()[g_pos];

            // Entire file belongs to a single cleared graph -> drop file without reading it.
            if g_min == g_max && unique_graphs.contains(g_min) {
                file.mark_dropped();
                continue;
            }

            // If COL_GRAPH is the primary sort column, skip files outside all cleared graphs.
            if g_pos == 0 {
                let file_g_range = KeyRange::new(
                    KeyTuple::new(vec![g_min.clone()]),
                    KeyTuple::new(vec![g_max.clone()]),
                );
                if !cleared_point_ranges
                    .iter()
                    .any(|point| file_g_range.overlaps(point))
                {
                    continue;
                }
            }

            let existing_dv = file.load_dv(&table_state.dv_fetcher).await?;
            let matched =
                Box::pin(matcher.find_matching_rows(&file.add, existing_dv.as_ref()))
                    .await?;
            file.record_deleted_rows(matched);
        }

        Ok(())
    }

    /// Phase 2: Streams removed quads in memory-bounded sorted chunks and records matching row
    /// indices per overlapping active file.
    pub(super) async fn apply_removed_quads(
        &self,
        removed_plan: Arc<dyn ExecutionPlan>,
        table_state: &mut ActiveTableState,
    ) -> Result<(), DeltaQuadsStorageError> {
        let sorted_removed = self.sort_and_deduplicate(removed_plan)?;
        let removed_schema = sorted_removed.schema();
        let sort_columns = self.sort_columns();
        let sort_fields: Vec<SortField> = sort_columns
            .iter()
            .map(|name| {
                let idx = removed_schema.index_of(name)?;
                Ok(SortField::new_with_options(
                    removed_schema.field(idx).data_type().clone(),
                    SORT_ASC_NULLS_FIRST,
                ))
            })
            .collect::<Result<Vec<_>, DeltaQuadsStorageError>>()?;
        let quad_converter = RowConverter::new(sort_fields.clone())?;
        let arrow_schema = self.quad_delta_table.snapshot()?.snapshot().arrow_schema();

        let mut chunks = ByteChunkStream::new(
            sorted_removed.execute(0, self.state.task_ctx())?,
            self.max_chunk_bytes,
        );
        while let Some(chunk_batches) = chunks.next_chunk().await? {
            Box::pin(self.process_removed_quad_chunk(
                chunk_batches,
                &sort_columns,
                &sort_fields,
                &quad_converter,
                &arrow_schema,
                table_state,
            ))
            .await?;
        }
        Ok(())
    }

    async fn process_removed_quad_chunk(
        &self,
        chunk_batches: Vec<RecordBatch>,
        sort_columns: &[&str],
        sort_fields: &[SortField],
        quad_converter: &RowConverter,
        arrow_schema: &SchemaRef,
        table_state: &mut ActiveTableState,
    ) -> Result<(), DeltaQuadsStorageError> {
        let chunk_range = self.compute_sorted_batches_key_range(&chunk_batches)?;
        let chunk_filter = self.build_chunk_filter_expr(&chunk_batches, &chunk_range)?;

        let combined = concat_batches(&chunk_batches[0].schema(), &chunk_batches)?;
        let cols = extract_columns_by_name(&combined, sort_columns)?;
        let target_rows = Arc::new(quad_converter.convert_columns(&cols)?);

        let matcher = ParquetRowMatcher::try_new(
            &self.state,
            self.quad_table.log_store(),
            arrow_schema,
            chunk_filter,
            sort_columns,
            sort_fields,
            target_rows,
            true,
        )?;

        for file in &mut table_state.files {
            if file.is_dropped() || !file.key_range.overlaps(&chunk_range) {
                continue;
            }
            let existing_dv = file.load_dv(&table_state.dv_fetcher).await?;
            let matched =
                Box::pin(matcher.find_matching_rows(&file.add, existing_dv.as_ref()))
                    .await?;
            file.record_deleted_rows(matched);
        }

        Ok(())
    }

    /// Phase 3: Materializes Delta `Remove`/`Add` actions for dropped files and partially deleted
    /// files, honoring `enable_deletion_vectors` and `write_rewrite_threshold`.
    pub(super) async fn materialize_deletion_actions(
        &self,
        table_state: &mut ActiveTableState,
        enable_deletion_vectors: bool,
        write_rewrite_threshold: f64,
    ) -> Result<Vec<Action>, DeltaQuadsStorageError> {
        let deletion_timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| DeltaQuadsStorageError::Other(e.to_string()))?
            .as_millis() as i64;
        let table_store = self.quad_delta_table.object_store();
        let existing_files = std::mem::take(&mut table_state.files);
        let mut surviving_files = Vec::with_capacity(existing_files.len());
        let mut actions = Vec::new();

        for mut file in existing_files {
            let pending_deletes =
                std::mem::replace(&mut file.mutation, FileMutation::Unchanged);
            match pending_deletes {
                FileMutation::Unchanged => {
                    surviving_files.push(file);
                }
                FileMutation::Dropped => {
                    actions.push(Action::Remove(build_remove_action(
                        &file.add,
                        deletion_timestamp,
                        true,
                    )));
                }
                FileMutation::DeleteRows(new_rows) => {
                    let mut merged_treemap = file
                        .load_dv(&table_state.dv_fetcher)
                        .await?
                        .map(|dv| dv.treemap().clone())
                        .unwrap_or_default();
                    let existing_len = merged_treemap.len();
                    merged_treemap.extend(&new_rows);
                    let new_len = merged_treemap.len();
                    if new_len <= existing_len {
                        surviving_files.push(file);
                        continue;
                    }

                    let total_rows = self.file_row_count(&file).await?;
                    let deleted_ratio = if total_rows == 0 {
                        1.0
                    } else {
                        new_len as f64 / total_rows as f64
                    };

                    if new_len >= total_rows {
                        // 100% deleted -> drop file.
                        actions.push(Action::Remove(build_remove_action(
                            &file.add,
                            deletion_timestamp,
                            true,
                        )));
                    } else if !enable_deletion_vectors
                        || deleted_ratio >= write_rewrite_threshold
                    {
                        // Deletion vectors disabled, or deleted ratio reached the write-time
                        // rewrite threshold -> rewrite just this single file cleanly without a DV.
                        let merged_dv = DeletionVector::from_treemap(merged_treemap);
                        let scan = self
                            .scan_files(&[(&file.add, Some(&merged_dv))], None)
                            .await?;
                        let new_adds =
                            Box::pin(self.write_plan_to_delta_files(scan)).await?;

                        actions.push(Action::Remove(build_remove_action(
                            &file.add,
                            deletion_timestamp,
                            true,
                        )));
                        for new_add in new_adds {
                            // Conservative key range (may slightly overestimate tightened bounds),
                            // which is sound for Phase 4 anti-join overlap checks.
                            surviving_files.push(ActiveFileState::from_rewritten(
                                new_add.clone(),
                                file.key_range.clone(),
                            ));
                            actions.push(Action::Add(new_add));
                        }
                    } else {
                        // 0 < deleted_ratio < write_rewrite_threshold -> write updated Deletion
                        // Vector without rewriting Parquet.
                        let new_dv_desc = crate::deletion_vector::write_deletion_vector(
                            table_store.as_ref(),
                            &merged_treemap,
                        )
                        .await?;

                        actions.push(Action::Remove(build_remove_action(
                            &file.add,
                            deletion_timestamp,
                            true,
                        )));

                        let mut updated_add = file.add.clone();
                        updated_add.deletion_vector = new_dv_desc;
                        updated_add.data_change = true;
                        actions.push(Action::Add(updated_add.clone()));

                        file.apply_updated_dv(
                            updated_add,
                            DeletionVector::from_treemap(merged_treemap),
                        );
                        surviving_files.push(file);
                    }
                }
            }
        }

        table_state.files = surviving_files;
        Ok(actions)
    }

    async fn file_row_count(
        &self,
        file: &ActiveFileState,
    ) -> Result<u64, DeltaQuadsStorageError> {
        if let Some(rows) = file.total_rows {
            return Ok(rows);
        }

        let footer = fetch_parquet_footer(
            &self.state,
            self.quad_table.log_store().as_ref(),
            &file.add,
        )
        .await?;
        Ok(footer.file_metadata().num_rows() as u64)
    }
}

/// Converts deduplicated graph scalars into a sorted contiguous Arrow [`Rows`] buffer.
///
/// Sorts by [`RowConverter`] byte order so nested `Struct` encodings (such as `PlainTerm`) work
/// alongside scalar encodings.
fn sort_graph_scalars_to_rows(
    cleared_scalars: &[ScalarValue],
    graph_sort_fields: &[SortField],
) -> Result<Arc<Rows>, DeltaQuadsStorageError> {
    let converter = RowConverter::new(graph_sort_fields.to_vec())?;
    let graph_array = ScalarValue::iter_to_array(cleared_scalars.iter().cloned())?;
    let unsorted_rows = converter.convert_columns(&[Arc::clone(&graph_array)])?;
    let mut order: Vec<u32> = (0..unsorted_rows.num_rows() as u32).collect();
    order.sort_unstable_by(|&a, &b| {
        unsorted_rows
            .row(a as usize)
            .data()
            .cmp(unsorted_rows.row(b as usize).data())
    });
    let sorted_graph_array = take(&graph_array, &UInt32Array::from(order), None)?;
    Ok(Arc::new(converter.convert_columns(&[sorted_graph_array])?))
}

fn build_cleared_graphs_filter_expr(cleared_scalars: &[ScalarValue]) -> Option<Expr> {
    let mut predicates = Vec::with_capacity(cleared_scalars.len());
    for scalar in cleared_scalars {
        if scalar.is_null() {
            predicates.push(col(COL_GRAPH).is_null());
        } else if matches!(scalar.data_type(), DataType::Struct(_)) {
            // Struct equality cannot be pushed down to Parquet row-group statistics; fall back
            // to scanning all row groups of candidate files.
            return None;
        } else {
            predicates.push(col(COL_GRAPH).eq(lit(scalar.clone())));
        }
    }
    disjunction(predicates)
}
