//! Parquet row-index matcher for incremental deletions and graph clears.
//!
//! Uses [`SortedTablePruner`] to narrow candidate files to surviving row groups and pages
//! (respecting any existing [`DeletionVector`]), then scans surviving row groups in parallel with
//! a two-pointer merge against sorted Arrow [`Rows`] keys.

use crate::error::DeltaQuadsStorageError;
use crate::quad_table::add_to_object_meta;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::{DFSchema, DataFusionError};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::{
    DefaultParquetFileReaderFactory, ParquetAccessPlan, RowGroupAccess,
};
use datafusion::execution::SessionState;
use datafusion::logical_expr::Expr;
use datafusion::parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, RowSelection,
};
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::arrow::{ParquetRecordBatchStreamBuilder, ProjectionMask};
use datafusion::parquet::file::metadata::PageIndexPolicy;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use deltalake::kernel::Add;
use deltalake::logstore::LogStoreRef;
use futures::{StreamExt, TryStreamExt};
use rdf_fusion_storage_parquet::pruning::{SortedPruningConfig, SortedTablePruner};
use rdf_fusion_storage_parquet::{
    DeletionVector, ParquetMetadataFetcher, quad_table_sort_columns,
};
use std::sync::Arc;

/// Reusable Parquet row-index matcher constructed once per graph-clear pass or removed-quad chunk.
pub(super) struct ParquetRowMatcher {
    state: SessionState,
    table_path: object_store::path::Path,
    fetcher: ParquetMetadataFetcher,
    reader_factory: Arc<DefaultParquetFileReaderFactory>,
    pruning_config: SortedPruningConfig,
    match_columns: Vec<String>,
    sort_fields: Vec<SortField>,
    target_rows: Arc<Rows>,
    is_stream_sorted: bool,
}

impl ParquetRowMatcher {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn try_new(
        state: &SessionState,
        log_store: &LogStoreRef,
        arrow_schema: &SchemaRef,
        pruning_filter: Option<Expr>,
        match_columns: &[&str],
        sort_fields: &[SortField],
        target_rows: Arc<Rows>,
        is_stream_sorted: bool,
    ) -> Result<Self, DeltaQuadsStorageError> {
        let root_store = log_store.root_object_store(None);
        let table_path =
            object_store::path::Path::from(log_store.config().location().path());
        let fetcher = ParquetMetadataFetcher::new(state, Arc::clone(&root_store));
        let reader_factory = Arc::new(DefaultParquetFileReaderFactory::new(root_store));
        let df_schema = Arc::new(DFSchema::try_from(Arc::clone(arrow_schema))?);
        // `scan_row_group_matches` already reads the selected pages, so disable edge-page
        // refinement here to avoid decoding boundary pages twice.
        let pruning_config = SortedPruningConfig::new(state, df_schema, pruning_filter)
            .with_edge_page_refinement(false);

        Ok(Self {
            state: state.clone(),
            table_path,
            fetcher,
            reader_factory,
            pruning_config,
            match_columns: match_columns.iter().map(|s| (*s).to_string()).collect(),
            sort_fields: sort_fields.to_vec(),
            target_rows,
            is_stream_sorted,
        })
    }

    /// Scans only row groups and pages of `add` that survive [`SortedTablePruner`] and
    /// `existing_dv`, returning the 0-based file-level row indices matching `self.target_rows`.
    pub(super) async fn find_matching_rows(
        &self,
        add: &Add,
        existing_dv: Option<&DeletionVector>,
    ) -> Result<Vec<u64>, DeltaQuadsStorageError> {
        if self.target_rows.num_rows() == 0 {
            return Ok(Vec::new());
        }

        let file_meta = add_to_object_meta(&self.table_path, add)?;
        let pruner = SortedTablePruner::new(
            &self.fetcher,
            self.reader_factory.as_ref(),
            &self.pruning_config,
            &quad_table_sort_columns,
        );

        let mut partitioned_file = PartitionedFile::new_from_meta(file_meta.clone());
        if let Some(dv) = existing_dv {
            partitioned_file = partitioned_file.with_extension(dv.clone());
        }

        let Some(pruned) = pruner.prune_file(partitioned_file).await? else {
            return Ok(Vec::new());
        };
        let Some(access_plan) = pruned.file.extension::<ParquetAccessPlan>() else {
            return Ok(Vec::new());
        };
        let surviving_rgs = access_plan.row_group_indexes();
        if surviving_rgs.is_empty() {
            return Ok(Vec::new());
        }

        // Cache hit: `SortedTablePruner::prune_file` already fetched and cached this footer.
        let footer = self
            .fetcher
            .fetch(&file_meta, PageIndexPolicy::Skip)
            .await?;

        let mut rg_offsets = Vec::with_capacity(footer.num_row_groups());
        let mut offset = 0u64;
        for rg in footer.row_groups() {
            rg_offsets.push(offset);
            offset += rg.num_rows() as u64;
        }

        let parquet_schema = footer.file_metadata().schema_descr();
        let root_indices: Vec<usize> = self
            .match_columns
            .iter()
            .map(|name| {
                parquet_schema
                    .root_schema()
                    .get_fields()
                    .iter()
                    .position(|f| f.name() == name.as_str())
                    .ok_or_else(|| {
                        DeltaQuadsStorageError::Other(format!(
                            "Column '{name}' not found in Parquet schema of '{}'",
                            add.path
                        ))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let projection = ProjectionMask::roots(parquet_schema, root_indices);

        let reader_metadata =
            ArrowReaderMetadata::try_new(Arc::clone(&footer), ArrowReaderOptions::new())
                .map_err(DataFusionError::from)?;

        let shared = Arc::new(RowGroupMatchContext {
            reader_factory: Arc::clone(&self.reader_factory),
            file_meta,
            reader_metadata,
            projection,
            match_col_names: self.match_columns.clone(),
            sort_fields: self.sort_fields.clone(),
            target_rows: Arc::clone(&self.target_rows),
            is_stream_sorted: self.is_stream_sorted,
        });

        let work_items: Vec<(usize, u64, Option<RowSelection>)> = surviving_rgs
            .into_iter()
            .filter_map(|rg_idx| {
                let selection = match &access_plan.inner()[rg_idx] {
                    RowGroupAccess::Skip => return None,
                    RowGroupAccess::Scan => None,
                    RowGroupAccess::Selection(sel) => Some(sel.clone()),
                };
                Some((rg_idx, rg_offsets[rg_idx], selection))
            })
            .collect();

        if work_items.len() == 1 {
            let (rg_idx, rg_start, selection) = work_items.into_iter().next().unwrap();
            return scan_row_group_matches(shared, rg_idx, rg_start, selection).await;
        }

        let concurrency = self
            .state
            .config_options()
            .execution
            .target_partitions
            .max(1);

        let per_rg_results: Vec<Vec<u64>> = futures::stream::iter(work_items)
            .map(|(rg_idx, rg_start, selection)| {
                let shared = Arc::clone(&shared);
                async move {
                    SpawnedTask::spawn(scan_row_group_matches(
                        shared, rg_idx, rg_start, selection,
                    ))
                    .await
                    .map_err(|e| DeltaQuadsStorageError::Other(e.to_string()))?
                }
            })
            .buffer_unordered(concurrency)
            .try_collect()
            .await?;

        let total_matches: usize = per_rg_results.iter().map(Vec::len).sum();
        let mut matched_indices = Vec::with_capacity(total_matches);
        for rg_matches in per_rg_results {
            matched_indices.extend(rg_matches);
        }
        Ok(matched_indices)
    }
}

/// Shared read-only context passed to each parallel row-group scan worker.
struct RowGroupMatchContext {
    reader_factory: Arc<DefaultParquetFileReaderFactory>,
    file_meta: object_store::ObjectMeta,
    reader_metadata: ArrowReaderMetadata,
    projection: ProjectionMask,
    match_col_names: Vec<String>,
    sort_fields: Vec<SortField>,
    target_rows: Arc<Rows>,
    is_stream_sorted: bool,
}

async fn scan_row_group_matches(
    ctx: Arc<RowGroupMatchContext>,
    rg_idx: usize,
    rg_start: u64,
    selection: Option<RowSelection>,
) -> Result<Vec<u64>, DeltaQuadsStorageError> {
    if ctx.target_rows.num_rows() == 0 {
        return Ok(Vec::new());
    }

    let mut row_mapper = FileRowMapper::new(rg_start, selection.as_ref());

    let metrics_set = ExecutionPlanMetricsSet::new();
    let partitioned_file = PartitionedFile::new_from_meta(ctx.file_meta.clone());
    let async_reader: Box<dyn AsyncFileReader> =
        ctx.reader_factory
            .create_reader(0, partitioned_file, None, &metrics_set)?;

    let mut stream_builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
        async_reader,
        ctx.reader_metadata.clone(),
    )
    .with_projection(ctx.projection.clone())
    .with_row_groups(vec![rg_idx]);
    if let Some(sel) = selection {
        stream_builder = stream_builder.with_row_selection(sel);
    }

    let mut batch_stream = stream_builder.build().map_err(DataFusionError::from)?;
    let row_converter = RowConverter::new(ctx.sort_fields.clone())?;
    let col_refs: Vec<&str> = ctx.match_col_names.iter().map(String::as_str).collect();

    let mut matched_indices = Vec::new();
    let mut row_cursor: usize = 0;
    let mut target_cursor: usize = 0;

    while let Some(batch_res) = batch_stream.next().await {
        let batch = batch_res.map_err(DataFusionError::from)?;
        if batch.num_rows() == 0 {
            continue;
        }
        let cols = extract_columns_by_name(&batch, &col_refs)?;
        let converted = row_converter.convert_columns(&cols)?;

        let exhausted = if ctx.is_stream_sorted {
            match_sorted_batch(
                &converted,
                &ctx.target_rows,
                &mut target_cursor,
                row_cursor,
                &mut row_mapper,
                &mut matched_indices,
            )
        } else {
            match_unsorted_batch(
                &converted,
                &ctx.target_rows,
                row_cursor,
                &mut row_mapper,
                &mut matched_indices,
            );
            false
        };
        if exhausted {
            break;
        }
        row_cursor += batch.num_rows();
    }

    Ok(matched_indices)
}

/// Two-pointer merge of a sorted batch against sorted `target_rows`.
///
/// Returns `true` if `target_cursor` has reached the end of `target_rows` so the caller can stop
/// scanning the rest of the row group early.
fn match_sorted_batch(
    converted: &Rows,
    target_rows: &Rows,
    target_cursor: &mut usize,
    row_cursor: usize,
    row_mapper: &mut FileRowMapper,
    matched_indices: &mut Vec<u64>,
) -> bool {
    let target_len = target_rows.num_rows();
    let first_key = converted.row(0).data();
    if *target_cursor < target_len && target_rows.row(*target_cursor).data() < first_key {
        *target_cursor = lower_bound_from(target_rows, *target_cursor, first_key);
    }
    if *target_cursor >= target_len {
        return true;
    }

    for (local_row, row) in converted.iter().enumerate() {
        let key = row.as_ref();
        while *target_cursor < target_len && target_rows.row(*target_cursor).data() < key
        {
            *target_cursor += 1;
        }
        if *target_cursor >= target_len {
            return true;
        }
        if target_rows.row(*target_cursor).data() == key {
            matched_indices.push(row_mapper.file_row(row_cursor + local_row));
        }
    }

    *target_cursor >= target_len
}

/// Binary-search probe of an unsorted batch against sorted `target_rows`.
fn match_unsorted_batch(
    converted: &Rows,
    target_rows: &Rows,
    row_cursor: usize,
    row_mapper: &mut FileRowMapper,
    matched_indices: &mut Vec<u64>,
) {
    let target_len = target_rows.num_rows();
    for (local_row, row) in converted.iter().enumerate() {
        let key = row.as_ref();
        let pos = lower_bound_from(target_rows, 0, key);
        if pos < target_len && target_rows.row(pos).data() == key {
            matched_indices.push(row_mapper.file_row(row_cursor + local_row));
        }
    }
}

/// A contiguous non-skipped range of rows within a row group.
struct SelectedSpan {
    decoded_start: usize,
    decoded_end: usize,
    file_start: u64,
}

/// Maps monotonically increasing decoded row positions within a row group to 0-based file-level
/// row indices in $O(1)$ amortized time without materializing a `Vec<u64>` of every selected row.
struct FileRowMapper {
    rg_start: u64,
    /// Non-skipped spans and current cursor when a [`RowSelection`] is active, or `None` when the
    /// whole row group is scanned.
    spans: Option<Vec<SelectedSpan>>,
    cursor: usize,
}

impl FileRowMapper {
    fn new(rg_start: u64, selection: Option<&RowSelection>) -> Self {
        let spans = selection.map(|sel| {
            let mut spans = Vec::new();
            let mut decoded = 0usize;
            let mut file_pos = rg_start;
            for selector in sel.iter() {
                if !selector.skip && selector.row_count > 0 {
                    spans.push(SelectedSpan {
                        decoded_start: decoded,
                        decoded_end: decoded + selector.row_count,
                        file_start: file_pos,
                    });
                    decoded += selector.row_count;
                }
                file_pos += selector.row_count as u64;
            }
            spans
        });
        Self {
            rg_start,
            spans,
            cursor: 0,
        }
    }

    fn file_row(&mut self, decoded_row: usize) -> u64 {
        let Some(spans) = &self.spans else {
            return self.rg_start + decoded_row as u64;
        };
        while spans[self.cursor].decoded_end <= decoded_row {
            self.cursor += 1;
        }
        let span = &spans[self.cursor];
        span.file_start + (decoded_row - span.decoded_start) as u64
    }
}

/// Returns the smallest index `i >= lo` such that `rows.row(i).data() >= key` (or `rows.num_rows()`).
fn lower_bound_from(rows: &Rows, mut lo: usize, key: &[u8]) -> usize {
    let mut hi = rows.num_rows();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if rows.row(mid).data() < key {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

pub(super) fn extract_columns_by_name(
    batch: &RecordBatch,
    names: &[&str],
) -> Result<Vec<ArrayRef>, DeltaQuadsStorageError> {
    let schema = batch.schema();
    names
        .iter()
        .map(|name| {
            let idx = schema.index_of(name)?;
            Ok(Arc::clone(batch.column(idx)))
        })
        .collect()
}
