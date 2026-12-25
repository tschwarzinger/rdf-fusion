//! Pruning of the Parquet files of a sorted table (see [`SortedTablePruner`]).

use crate::bytes_estimator::estimate_scan_statistics;
use crate::distinct::{DistinctValues, estimate_distinct_values};
use crate::pruning::cache::{EdgePageCache, EdgePageCacheKey};
use crate::pruning::config::SortedPruningConfig;
use crate::pruning::selection::{RowGroupEdges, SimpleFilter, SortedRowSelection};
use crate::reader::ParquetMetadataFetcher;
use crate::scan::RowGroupRows;
use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatch, UInt64Array};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Fields, Schema};
use datafusion::common::pruning::PruningStatistics;
use datafusion::common::stats::Precision;
use datafusion::common::{Column, ColumnStatistics, ScalarValue, Statistics};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    BloomFilterStatistics, ParquetAccessPlan, RowGroupAccess,
};
use datafusion::datasource::physical_plan::{
    ParquetFileMetrics, ParquetFileReaderFactory,
};
use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use datafusion::parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, RowSelection, RowSelector,
};
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::arrow::{
    ParquetRecordBatchStreamBuilder, ProjectionMask, parquet_column,
};
use datafusion::parquet::basic::Type as PhysicalType;
use datafusion::parquet::file::metadata::{
    PageIndexPolicy, ParquetMetaData, RowGroupMetaData,
};
use datafusion::parquet::schema::types::SchemaDescriptor;
use datafusion::physical_expr_common::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_optimizer::pruning::PruningPredicate;
use futures::TryStreamExt;
use rdf_fusion_common::DFResult;
use std::collections::HashSet;
use std::sync::{Arc, OnceLock};
use tracing::debug;

/// Returns the columns by which a file is sorted **as a whole** (Parquet leaf columns, ascending,
/// nulls first), given its footer, or [`None`] if the file is not known to be sorted.
///
/// The Parquet specification only guarantees the `sorting_columns` of a row group within the row
/// group. Hence, a function of this type must only return sort columns if other metadata
/// guarantees that the entire file is sorted (see [`SortedRowSelection`]). For example, the
/// quad tables record their native sort order in the footer when writing a file.
pub type GlobalSortColumns = dyn Fn(&ParquetMetaData) -> Option<Vec<usize>> + Send + Sync;

/// A file after eager pruning.
pub struct PrunedFile {
    /// The file with its access plan (as extension) and the estimated statistics of the selected
    /// rows.
    pub file: PartitionedFile,
    /// The columns whose conjuncts all selected rows match.
    pub proven: HashSet<String>,
    /// The estimated number of distinct values of each column in the selected rows, if known.
    pub(crate) distinct: Vec<Option<DistinctValues>>,
}

/// Prunes the Parquet files of a sorted table, one at a time.
///
/// - If a file is sorted as a whole (see [`GlobalSortColumns`]) and has page index offsets, simple
///   filter conjuncts narrow a [`SortedRowSelection`] via binary search on row-group/page bounds
///   and optional edge-page decoding (proving prefix conjuncts). DataFusion pruning only runs for
///   residual conjuncts.
/// - Otherwise, DataFusion pruning handles the entire filter.
///
/// File statistics and Bloom filters are checked before loading the page index.
pub struct SortedTablePruner<'a> {
    fetcher: &'a ParquetMetadataFetcher,
    reader_factory: &'a dyn ParquetFileReaderFactory,
    config: &'a SortedPruningConfig,
    metadata_size_hint: Option<usize>,
    sort_columns: &'a GlobalSortColumns,
    edge_page_cache: Option<&'a EdgePageCache>,
}

impl<'a> SortedTablePruner<'a> {
    /// Creates a new [`SortedTablePruner`] for the given metadata `fetcher`, `reader_factory`,
    /// `config`, and `sort_columns` callback.
    pub fn new(
        fetcher: &'a ParquetMetadataFetcher,
        reader_factory: &'a dyn ParquetFileReaderFactory,
        config: &'a SortedPruningConfig,
        sort_columns: &'a GlobalSortColumns,
    ) -> Self {
        Self {
            fetcher,
            reader_factory,
            config,
            metadata_size_hint: None,
            sort_columns,
            edge_page_cache: None,
        }
    }

    /// Sets the metadata size hint passed to the Parquet reader factory when reading Bloom
    /// filters or decoding edge pages.
    pub fn with_metadata_size_hint(mut self, metadata_size_hint: Option<usize>) -> Self {
        self.metadata_size_hint = metadata_size_hint;
        self
    }

    /// Shares decoded edge-page rows across scans that see the same files (see
    /// [`EdgePageCache`]).
    pub fn with_edge_page_cache(
        mut self,
        edge_page_cache: Option<&'a EdgePageCache>,
    ) -> Self {
        self.edge_page_cache = edge_page_cache;
        self
    }

    /// Prunes a single file across all phases. Returns [`None`] if no row of the file can match.
    pub async fn prune_file(
        &self,
        file: PartitionedFile,
    ) -> DFResult<Option<PrunedFile>> {
        let metrics_set = ExecutionPlanMetricsSet::new();
        let metrics =
            ParquetFileMetrics::new(0, file.object_meta.location.as_ref(), &metrics_set);

        if !self.file_may_match_statistics(&file)? {
            return Ok(None);
        }

        let footer = self
            .fetcher
            .fetch(&file.object_meta, PageIndexPolicy::Skip)
            .await?;
        // The metadata with the page index, if it is loaded. Declared before `state`, which may
        // borrow it once loaded.
        let with_page_index = OnceLock::<Arc<ParquetMetaData>>::new();

        let Some(mut state) = self.prune_row_groups_phase(&footer)? else {
            return Ok(None);
        };

        if !self
            .prune_bloom_filters_phase(&mut state, &footer, &file, &metrics_set, &metrics)
            .await?
        {
            return Ok(None);
        }

        let parquet_meta = self
            .prune_pages_phase(&mut state, &footer, &with_page_index, &file, &metrics)
            .await?;

        let proven = self
            .refine_edge_pages_phase(&mut state, &file, &parquet_meta, &metrics_set)
            .await?;

        Ok(self.finalize_pruned_file(
            file,
            &parquet_meta,
            state.into_access_plan(),
            proven,
        ))
    }

    /// Prunes row groups using footer statistics (sorted prefix search + DataFusion fallback).
    /// Returns [`None`] if no row group remains.
    fn prune_row_groups_phase<'f>(
        &'f self,
        footer: &'f ParquetMetaData,
    ) -> DFResult<Option<FilePruningState<'f>>> {
        let sorted = self.sorted_selection(footer);
        let use_datafusion = self.config.logical_filter().is_some()
            && sorted
                .as_ref()
                .is_none_or(|selection| !selection.is_complete());
        let mut state = match sorted {
            Some(selection) => FilePruningState::sorted(selection, use_datafusion),
            None => FilePruningState::plain(
                ParquetAccessPlan::new_all(footer.num_row_groups()),
                use_datafusion,
            ),
        };
        if state.use_datafusion {
            prune_row_groups(
                self.config.schema(),
                footer,
                self.config.datafusion()?.row_group.as_deref(),
                state.access_plan_mut(),
            );
        }
        if state.access_plan().row_group_indexes().is_empty() {
            return Ok(None);
        }
        Ok(Some(state))
    }

    /// Prunes remaining row groups using Bloom filters, if enabled. Returns `false` if no row
    /// group remains.
    async fn prune_bloom_filters_phase(
        &self,
        state: &mut FilePruningState<'_>,
        footer: &Arc<ParquetMetaData>,
        file: &PartitionedFile,
        metrics_set: &ExecutionPlanMetricsSet,
        metrics: &ParquetFileMetrics,
    ) -> DFResult<bool> {
        if !self.config.bloom_filter() {
            return Ok(true);
        }
        let simple_guarantees = self.config.simple_guarantees();
        let guarantees = if state.use_datafusion {
            &self.config.datafusion()?.guarantees
        } else {
            &simple_guarantees
        };
        let Some(pruned) = self
            .prune_bloom_filters(
                footer,
                guarantees,
                state.access_plan().clone(),
                file,
                metrics_set,
                metrics,
            )
            .await?
        else {
            return Ok(false);
        };
        *state.access_plan_mut() = pruned;
        Ok(true)
    }

    /// Loads the page index (only when it can prune non-fully-matched row groups) and prunes
    /// pages. Returns the metadata with the page index if loaded, or `footer` otherwise.
    async fn prune_pages_phase<'f>(
        &'f self,
        state: &mut FilePruningState<'f>,
        footer: &Arc<ParquetMetaData>,
        with_page_index: &'f OnceLock<Arc<ParquetMetaData>>,
        file: &PartitionedFile,
        metrics: &ParquetFileMetrics,
    ) -> DFResult<Arc<ParquetMetaData>> {
        let schema = self.config.schema();
        let remaining = state.access_plan().row_group_indexes();
        let (page_filter, fully_matched) = if state.use_datafusion {
            let datafusion = self.config.datafusion()?;
            let fully_matched = match &datafusion.full_match {
                Some(full_match) => fully_matched_row_groups(
                    schema,
                    footer,
                    state.access_plan(),
                    full_match,
                ),
                None => Vec::new(),
            };
            let page_filter = datafusion
                .page
                .as_ref()
                .filter(|_| fully_matched.len() < remaining.len());
            (page_filter, fully_matched)
        } else {
            (None, Vec::new())
        };

        let sorted_needs_page_index = state
            .sorted_selection()
            .is_some_and(SortedRowSelection::needs_page_index);
        if page_filter.is_none() && !sorted_needs_page_index {
            return Ok(Arc::clone(footer));
        }

        let fetched = self
            .fetcher
            .fetch(&file.object_meta, PageIndexPolicy::Optional)
            .await?;
        let parquet_meta = with_page_index.get_or_init(|| fetched);
        if let Some(selection) = state.sorted_selection_mut() {
            selection.with_page_index(parquet_meta);
        }
        if let Some(page_filter) = page_filter {
            let access_plan = state.access_plan_mut();
            // The fully matched row groups are hidden from the page filter, which would evaluate
            // (and could not prune) their pages.
            let hidden = fully_matched
                .iter()
                .filter(|idx| access_plan.should_scan(**idx))
                .copied()
                .collect::<Vec<_>>();
            for &idx in &hidden {
                access_plan.skip(idx);
            }
            let pruned = page_filter.prune_plan_with_page_index(
                access_plan.clone(),
                schema,
                parquet_meta.file_metadata().schema_descr(),
                parquet_meta,
                metrics,
            );
            *access_plan = pruned;
            for &idx in &hidden {
                access_plan.scan(idx);
            }
            scan_full_selections(parquet_meta, access_plan);
        }
        Ok(Arc::clone(parquet_meta))
    }

    /// Narrows a sorted selection to exact matches of its sort prefix by decoding edge pages, if
    /// edge page refinement is enabled. Returns the columns proven for all selected rows.
    async fn refine_edge_pages_phase(
        &self,
        state: &mut FilePruningState<'_>,
        file: &PartitionedFile,
        parquet_meta: &Arc<ParquetMetaData>,
        metrics_set: &ExecutionPlanMetricsSet,
    ) -> DFResult<HashSet<String>> {
        let Some(selection) = state.sorted_selection_mut() else {
            return Ok(HashSet::new());
        };
        if !self.config.edge_page_refinement() {
            return Ok(HashSet::new());
        }
        self.refine(selection, file, parquet_meta, metrics_set)
            .await?;
        Ok(selection.proven_columns())
    }

    /// Builds the final [`PrunedFile`] with estimated statistics and row-group metadata, or
    /// returns [`None`] if no row groups remain.
    fn finalize_pruned_file(
        &self,
        file: PartitionedFile,
        parquet_meta: &ParquetMetaData,
        access_plan: ParquetAccessPlan,
        proven: HashSet<String>,
    ) -> Option<PrunedFile> {
        if access_plan.row_group_indexes().is_empty() {
            return None;
        }

        let mut stats =
            estimate_scan_statistics(parquet_meta, &access_plan, self.config.schema());
        // The bounds of the file remain valid for the remaining rows. DataFusion requires them,
        // for example, to verify that the files of a group are ordered. They are inexact, as the
        // pruned rows may have contained the minimum or maximum.
        if let Some(file_stats) = &file.statistics {
            for (column, file_column) in stats
                .column_statistics
                .iter_mut()
                .zip(&file_stats.column_statistics)
            {
                column.min_value = file_column.min_value.clone().to_inexact();
                column.max_value = file_column.max_value.clone().to_inexact();
            }
        }
        let distinct = self.estimate_distinct_values(parquet_meta, &access_plan, &proven);
        // The number of rows of each row group, used for splitting the scan by the remaining row
        // groups (see `ParquetQuadScanExec::repartition_inner`).
        let row_group_rows = RowGroupRows(
            parquet_meta
                .row_groups()
                .iter()
                .map(|rg| usize::try_from(rg.num_rows()).unwrap_or(0))
                .collect(),
        );
        Some(PrunedFile {
            file: file
                .with_extension(access_plan)
                .with_extension(row_group_rows)
                .with_statistics(Arc::new(stats)),
            proven,
            distinct,
        })
    }

    /// Estimates the distinct values of each column if the file is sorted and does not contain
    /// nested columns. Otherwise, all of them are [`None`].
    fn estimate_distinct_values(
        &self,
        parquet_meta: &ParquetMetaData,
        access_plan: &ParquetAccessPlan,
        proven: &HashSet<String>,
    ) -> Vec<Option<DistinctValues>> {
        let fields = self.config.schema().fields();
        let num_leaves = parquet_meta.file_metadata().schema_descr().num_columns();
        match (self.sort_columns)(parquet_meta) {
            Some(sort_columns) if num_leaves == fields.len() => estimate_distinct_values(
                parquet_meta,
                access_plan,
                &sort_columns,
                |idx| proven.contains(fields[idx].name()),
            ),
            _ => vec![None; fields.len()],
        }
    }

    /// Returns the selection of a file for the simple conjuncts of the filter, if there are any,
    /// the page index is enabled, and the file is sorted as a whole (see [`GlobalSortColumns`])
    /// with a page index for its leading sort column. Other files are pruned with DataFusion's
    /// pruning.
    fn sorted_selection<'f>(
        &'f self,
        footer: &'f ParquetMetaData,
    ) -> Option<SortedRowSelection<'f>> {
        let simple = self.config.simple_filter()?;
        if !self.config.enable_page_index() {
            return None;
        }
        let sort_columns = (self.sort_columns)(footer)?;
        if !SortedRowSelection::has_page_index_offsets(footer, &sort_columns) {
            return None;
        }
        let mut selection = SortedRowSelection::new_unchecked(footer, sort_columns);
        selection.filter(simple, self.config.schema());
        Some(selection)
    }

    /// Returns whether the file may match according to its statistics (e.g., from the dataset
    /// description).
    fn file_may_match_statistics(&self, file: &PartitionedFile) -> DFResult<bool> {
        if let Some(statistics) = &file.statistics {
            if let Some(simple) = self.config.simple_filter()
                && !simple.file_may_match(statistics)
            {
                return Ok(false);
            }
            if self
                .config
                .simple_filter()
                .is_none_or(SimpleFilter::has_residual)
                && let Some(predicate) = &self.config.datafusion()?.row_group
                && !file_may_match(predicate, statistics, self.config.schema())
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Prunes the row groups of `access_plan` using Bloom filters. Returns [`None`] if no row
    /// group remains.
    async fn prune_bloom_filters(
        &self,
        footer: &Arc<ParquetMetaData>,
        guarantees: &[(String, HashSet<ScalarValue>)],
        access_plan: ParquetAccessPlan,
        file: &PartitionedFile,
        metrics_set: &ExecutionPlanMetricsSet,
        metrics: &ParquetFileMetrics,
    ) -> DFResult<Option<ParquetAccessPlan>> {
        let reads =
            bloom_filter_reads(self.config.schema(), footer, guarantees, &access_plan);
        if reads.is_empty() {
            return Ok(Some(access_plan));
        }
        let reader = self.reader_factory.create_reader(
            0,
            file.clone(),
            self.metadata_size_hint,
            metrics_set,
        )?;
        let plan = prune_row_groups_by_bloom_filters(
            reader,
            footer,
            guarantees,
            &reads,
            access_plan,
            metrics,
        )
        .await?;
        if plan.row_group_indexes().is_empty() {
            return Ok(None);
        }
        Ok(Some(plan))
    }

    /// Narrows the `selection` to exactly the rows that match its key, by decoding the pages at
    /// the edges of the matching rows (see [`SortedRowSelection::edge_pages`]). Leaves the
    /// selection unchanged if the rows cannot be selected exactly.
    async fn refine(
        &self,
        selection: &mut SortedRowSelection<'_>,
        file: &PartitionedFile,
        meta: &Arc<ParquetMetaData>,
        metrics_set: &ExecutionPlanMetricsSet,
    ) -> DFResult<()> {
        let Some(edges) = selection.edge_pages() else {
            return Ok(());
        };
        let Some(decoded) =
            decode_rows(self, metrics_set, file, meta, edges.row_groups()).await?
        else {
            return Ok(());
        };
        selection.refine(&edges, &decoded);
        Ok(())
    }
}

/// Per-file pruning state threaded across the pruning phases of [`SortedTablePruner::prune_file`].
struct FilePruningState<'a> {
    selection: FileSelection<'a>,
    /// Whether DataFusion's pruning predicates are needed in addition to (or instead of) the
    /// sorted selection.
    use_datafusion: bool,
}

enum FileSelection<'a> {
    Sorted(SortedRowSelection<'a>),
    Plain(ParquetAccessPlan),
}

impl<'a> FilePruningState<'a> {
    fn sorted(selection: SortedRowSelection<'a>, use_datafusion: bool) -> Self {
        Self {
            selection: FileSelection::Sorted(selection),
            use_datafusion,
        }
    }

    fn plain(access_plan: ParquetAccessPlan, use_datafusion: bool) -> Self {
        Self {
            selection: FileSelection::Plain(access_plan),
            use_datafusion,
        }
    }

    fn access_plan(&self) -> &ParquetAccessPlan {
        match &self.selection {
            FileSelection::Sorted(selection) => selection.access_plan(),
            FileSelection::Plain(plan) => plan,
        }
    }

    fn access_plan_mut(&mut self) -> &mut ParquetAccessPlan {
        match &mut self.selection {
            FileSelection::Sorted(selection) => selection.access_plan_mut(),
            FileSelection::Plain(plan) => plan,
        }
    }

    fn sorted_selection(&self) -> Option<&SortedRowSelection<'a>> {
        match &self.selection {
            FileSelection::Sorted(selection) => Some(selection),
            FileSelection::Plain(_) => None,
        }
    }

    fn sorted_selection_mut(&mut self) -> Option<&mut SortedRowSelection<'a>> {
        match &mut self.selection {
            FileSelection::Sorted(selection) => Some(selection),
            FileSelection::Plain(_) => None,
        }
    }

    fn into_access_plan(self) -> ParquetAccessPlan {
        match self.selection {
            FileSelection::Sorted(selection) => selection.into_access_plan(),
            FileSelection::Plain(plan) => plan,
        }
    }
}

/// Decodes the [`RowGroupEdges::rows`] of the [`RowGroupEdges::columns`] of all `refinements`
/// (sorted by row group) of a file with a single reader. Returns the decoded columns of each
/// refinement, or [`None`] if a column is nested.
///
/// The rows of a refinement that are in the [`EdgePageCache`] of the pruner are not decoded
/// again, and the decoded rows are added to it.
async fn decode_rows(
    pruner: &SortedTablePruner<'_>,
    metrics_set: &ExecutionPlanMetricsSet,
    file: &PartitionedFile,
    meta: &Arc<ParquetMetaData>,
    refinements: &[RowGroupEdges<'_>],
) -> DFResult<Option<Vec<Vec<ArrayRef>>>> {
    let key = |refinement: &RowGroupEdges<'_>| EdgePageCacheKey {
        location: file.object_meta.location.clone(),
        row_group: refinement.row_group(),
        columns: refinement.columns(),
        rows: refinement.rows().to_vec(),
    };
    // Row groups in which all values are known need no decoding.
    let mut decoded = refinements
        .iter()
        .map(|refinement| {
            if refinement.columns().is_empty() {
                Some(Vec::new())
            } else {
                pruner
                    .edge_page_cache
                    .and_then(|cache| cache.get(&key(refinement)))
            }
        })
        .collect::<Vec<_>>();
    let needed = refinements
        .iter()
        .zip(&decoded)
        .filter(|(_, decoded)| decoded.is_none())
        .map(|(refinement, _)| refinement)
        .collect::<Vec<_>>();
    if !needed.is_empty() {
        let Some(columns) =
            decode_needed_rows(pruner, metrics_set, file, meta, &needed).await?
        else {
            return Ok(None);
        };
        let mut columns = columns.into_iter();
        for (refinement, decoded) in refinements.iter().zip(&mut decoded) {
            if decoded.is_none() {
                let columns = columns.next().unwrap_or_default();
                if let Some(cache) = pruner.edge_page_cache {
                    cache.insert(key(refinement), &columns);
                }
                *decoded = Some(columns);
            }
        }
    }
    Ok(Some(
        decoded.into_iter().map(Option::unwrap_or_default).collect(),
    ))
}

/// Like [`decode_rows`], for refinements that all decode some columns.
async fn decode_needed_rows(
    pruner: &SortedTablePruner<'_>,
    metrics_set: &ExecutionPlanMetricsSet,
    file: &PartitionedFile,
    meta: &Arc<ParquetMetaData>,
    refinements: &[&RowGroupEdges<'_>],
) -> DFResult<Option<Vec<Vec<ArrayRef>>>> {
    let schema_descr = meta.file_metadata().schema_descr();
    // The columns of all refinements. The decoded batches contain them in this (leaf) order.
    let mut leaves = refinements
        .iter()
        .flat_map(|refinement| refinement.columns())
        .collect::<Vec<_>>();
    leaves.sort_unstable();
    leaves.dedup();
    if leaves
        .iter()
        .any(|leaf| schema_descr.column(*leaf).path().parts().len() != 1)
    {
        return Ok(None);
    }

    // The rows of each refinement, in the order of the row groups. The selection of each row
    // group covers all of its rows, such that the selection of the next row group starts at its
    // first row.
    let mut selectors = Vec::new();
    let mut num_selected = Vec::with_capacity(refinements.len());
    for refinement in refinements {
        let selection = RowSelection::from_consecutive_ranges(
            refinement.rows().iter().cloned(),
            refinement.num_rows(),
        );
        let covered = selection.iter().map(|s| s.row_count).sum::<usize>();
        selectors.extend(selection.iter().copied());
        if covered < refinement.num_rows() {
            selectors.push(RowSelector::skip(refinement.num_rows() - covered));
        }
        num_selected.push(refinement.rows().iter().map(ExactSizeIterator::len).sum());
    }
    let total = num_selected.iter().sum::<usize>();

    let reader: Box<dyn AsyncFileReader> = pruner.reader_factory.create_reader(
        0,
        file.clone(),
        pruner.metadata_size_hint,
        metrics_set,
    )?;
    let reader_metadata = string_view_reader_metadata(meta)?;
    let batches: Vec<RecordBatch> =
        ParquetRecordBatchStreamBuilder::new_with_metadata(reader, reader_metadata)
            .with_projection(ProjectionMask::leaves(schema_descr, leaves.iter().copied()))
            .with_row_groups(
                refinements
                    .iter()
                    .map(|refinement| refinement.row_group())
                    .collect(),
            )
            .with_row_selection(RowSelection::from(selectors))
            .with_batch_size(total.max(1))
            .build()?
            .try_collect()
            .await?;
    let batch = match batches.as_slice() {
        [] => return Ok(None),
        [batch] => batch.clone(),
        [first, ..] => concat_batches(&first.schema(), &batches)?,
    };
    if batch.num_rows() != total || batch.num_columns() != leaves.len() {
        return Ok(None);
    }

    let mut result = Vec::with_capacity(refinements.len());
    let mut offset = 0;
    for (refinement, rows) in refinements.iter().zip(num_selected) {
        let columns = refinement
            .columns()
            .iter()
            .map(|leaf| {
                let idx = leaves.binary_search(leaf).expect("all columns are decoded");
                batch.column(idx).slice(offset, rows)
            })
            .collect();
        result.push(columns);
        offset += rows;
    }
    Ok(Some(result))
}

/// Returns reader metadata with `Utf8` columns remapped to [`DataType::Utf8View`] so edge-page
/// decoding avoids copying every string value into a contiguous offset buffer.
fn string_view_reader_metadata(
    meta: &Arc<ParquetMetaData>,
) -> DFResult<ArrowReaderMetadata> {
    let reader_metadata =
        ArrowReaderMetadata::try_new(Arc::clone(meta), ArrowReaderOptions::new())?;
    let schema = reader_metadata.schema();
    if !schema
        .fields()
        .iter()
        .any(|field| field.data_type() == &DataType::Utf8)
    {
        return Ok(reader_metadata);
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| match field.data_type() {
            DataType::Utf8 => {
                Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8View))
            }
            _ => Arc::clone(field),
        })
        .collect::<Fields>();
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    Ok(ArrowReaderMetadata::try_new(
        Arc::clone(meta),
        ArrowReaderOptions::new().with_schema(schema),
    )?)
}

/// Returns whether a file with the given `statistics` may contain rows that match the
/// `predicate`.
fn file_may_match(
    predicate: &PruningPredicate,
    statistics: &Statistics,
    schema: &Schema,
) -> bool {
    let statistics = FileBoundStatistics { statistics, schema };
    predicate
        .prune(&statistics)
        .map_or(true, |may_match| may_match.first().copied().unwrap_or(true))
}

/// The [`PruningStatistics`] of a single file.
///
/// Unlike DataFusion's `PrunableStatistics`, inexact minimum and maximum values are used as well.
/// The statistics of a file are computed from its footer, where inexact values are bounds of the
/// actual values (e.g., values truncated by the Parquet writer).
struct FileBoundStatistics<'a> {
    statistics: &'a Statistics,
    schema: &'a Schema,
}

impl FileBoundStatistics<'_> {
    fn column_statistics(&self, column: &Column) -> Option<&ColumnStatistics> {
        let index = self.schema.index_of(column.name()).ok()?;
        self.statistics.column_statistics.get(index)
    }

    fn bound(
        &self,
        column: &Column,
        get_bound: impl Fn(&ColumnStatistics) -> &Precision<ScalarValue>,
    ) -> Option<ArrayRef> {
        let value = get_bound(self.column_statistics(column)?).get_value()?;
        value.to_array_of_size(1).ok()
    }
}

impl PruningStatistics for FileBoundStatistics<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.bound(column, |stats| &stats.min_value)
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.bound(column, |stats| &stats.max_value)
    }

    fn num_containers(&self) -> usize {
        1
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let Precision::Exact(null_count) = self.column_statistics(column)?.null_count
        else {
            return None;
        };
        Some(Arc::new(UInt64Array::from(vec![null_count as u64])))
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        let Precision::Exact(num_rows) = self.statistics.num_rows else {
            return None;
        };
        Some(Arc::new(UInt64Array::from(vec![num_rows as u64])))
    }

    fn contained(
        &self,
        _column: &Column,
        _values: &HashSet<ScalarValue>,
    ) -> Option<BooleanArray> {
        None
    }
}

/// Prunes row groups in `access_plan` using footer statistics.
///
/// Evaluates `predicate` directly instead of DataFusion's `RowGroupAccessPlanFilter`, which
/// rebuilds an inverted predicate per file and misses `IS NULL` full matches.
fn prune_row_groups(
    schema: &Schema,
    parquet_meta: &ParquetMetaData,
    predicate: Option<&PruningPredicate>,
    access_plan: &mut ParquetAccessPlan,
) {
    let Some(predicate) = predicate else {
        return;
    };

    let row_groups = access_plan.row_group_indexes();
    if row_groups.is_empty() {
        return;
    }
    let Some(may_match) =
        row_groups_may_match(schema, parquet_meta, &row_groups, predicate)
    else {
        return;
    };
    for (row_group, may_match) in row_groups.into_iter().zip(may_match) {
        if !may_match {
            access_plan.skip(row_group);
        }
    }
}

/// Evaluates the `predicate` against the footer statistics of the given `row_groups`. For each
/// row group, the result states whether it may contain rows that match the predicate. Returns
/// [`None`] if the predicate cannot be evaluated.
fn row_groups_may_match(
    schema: &Schema,
    parquet_meta: &ParquetMetaData,
    row_groups: &[usize],
    predicate: &PruningPredicate,
) -> Option<Vec<bool>> {
    let statistics = RowGroupStatistics {
        schema,
        parquet_schema: parquet_meta.file_metadata().schema_descr(),
        row_groups: row_groups
            .iter()
            .map(|idx| parquet_meta.row_group(*idx))
            .collect(),
    };
    match predicate.prune(&statistics) {
        Ok(may_match) => Some(may_match),
        Err(error) => {
            debug!("Could not evaluate the row group pruning predicate: {error}");
            None
        }
    }
}

/// The [`PruningStatistics`] of some row groups of a file, based on the statistics in its footer.
struct RowGroupStatistics<'a> {
    schema: &'a Schema,
    parquet_schema: &'a SchemaDescriptor,
    row_groups: Vec<&'a RowGroupMetaData>,
}

impl<'a> RowGroupStatistics<'a> {
    /// Like DataFusion, a missing null count is treated as zero, as older versions of the Parquet
    /// writer did not write a null count of zero.
    fn converter(&self, column: &Column) -> Option<StatisticsConverter<'a>> {
        let converter =
            StatisticsConverter::try_new(&column.name, self.schema, self.parquet_schema)
                .ok()?;
        Some(converter.with_missing_null_counts_as_zero(true))
    }
}

impl PruningStatistics for RowGroupStatistics<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.converter(column)?
            .row_group_mins(self.row_groups.iter().copied())
            .ok()
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.converter(column)?
            .row_group_maxes(self.row_groups.iter().copied())
            .ok()
    }

    fn num_containers(&self) -> usize {
        self.row_groups.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let null_counts = self
            .converter(column)?
            .row_group_null_counts(self.row_groups.iter().copied())
            .ok()?;
        Some(Arc::new(null_counts))
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        let row_counts = self
            .row_groups
            .iter()
            .map(|row_group| u64::try_from(row_group.num_rows()).ok())
            .collect::<UInt64Array>();
        Some(Arc::new(row_counts))
    }

    fn contained(
        &self,
        _column: &Column,
        _values: &HashSet<ScalarValue>,
    ) -> Option<BooleanArray> {
        None
    }
}

/// A Parquet column whose Bloom filters may be used for pruning row groups.
struct BloomFilterColumn {
    /// The name of the column in the pruning predicate.
    name: String,
    /// The index of the column in the Parquet schema.
    parquet_idx: usize,
    physical_type: PhysicalType,
    type_length: i32,
}

/// The Bloom filters to read for pruning the row groups of a file.
#[derive(Default)]
struct BloomFilterReads {
    columns: Vec<BloomFilterColumn>,
    /// The row groups for which Bloom filters are read, each with the indices of the `columns`
    /// whose Bloom filters are read.
    row_groups: Vec<(usize, Vec<usize>)>,
}

impl BloomFilterReads {
    fn is_empty(&self) -> bool {
        self.row_groups.is_empty()
    }
}

/// Replaces the selections of row groups that select all rows (e.g., from DataFusion's page
/// pruning, if no page can be pruned) by full scans, which the reader can process without a
/// selection.
fn scan_full_selections(
    parquet_meta: &ParquetMetaData,
    access_plan: &mut ParquetAccessPlan,
) {
    for rg in access_plan.row_group_indexes() {
        if let RowGroupAccess::Selection(selection) = &access_plan.inner()[rg]
            && i64::try_from(selection.row_count()).ok()
                == Some(parquet_meta.row_group(rg).num_rows())
        {
            access_plan.scan(rg);
        }
    }
}

/// Returns the Bloom filters that should be read for pruning the row groups in `access_plan`.
///
/// Bloom filters are considered for columns bound to literals in `guarantees`, except when all
/// preceding sort columns are constant within the row group. In that case the column is sorted
/// within the row group, so as a heuristic its Bloom filter is skipped: a point lookup matches at
/// most one such row group (whose page index is binary-searched next), so reading the Bloom filter
/// rarely pays off compared to unsorted columns whose `[min, max]` bounds overlap many row groups.
/// The leading sort column is always sorted within every row group, so the writer does not create
/// Bloom filters for it.
fn bloom_filter_reads(
    schema: &Schema,
    parquet_meta: &ParquetMetaData,
    guarantees: &[(String, HashSet<ScalarValue>)],
    access_plan: &ParquetAccessPlan,
) -> BloomFilterReads {
    let parquet_schema = parquet_meta.file_metadata().schema_descr();
    let sort_order = parquet_meta
        .row_groups()
        .first()
        .and_then(|row_group| row_group.sorting_columns())
        .into_iter()
        .flatten()
        .map_while(|sorting_column| usize::try_from(sorting_column.column_idx).ok())
        .collect::<Vec<_>>();

    let mut sort_positions = Vec::new();
    let mut seen = HashSet::new();
    let columns = guarantees
        .iter()
        .filter(|(name, _)| seen.insert(name.as_str()))
        .filter_map(|(name, _)| {
            let (parquet_idx, _) = parquet_column(parquet_schema, schema, name)?;
            let column = parquet_schema.column(parquet_idx);
            sort_positions.push(sort_order.iter().position(|idx| *idx == parquet_idx));
            Some(BloomFilterColumn {
                name: name.clone(),
                parquet_idx,
                physical_type: column.physical_type(),
                type_length: column.type_length(),
            })
        })
        .collect::<Vec<_>>();

    let row_groups = access_plan
        .row_group_indexes()
        .into_iter()
        .filter_map(|idx| {
            let row_group = parquet_meta.row_group(idx);
            let constant_prefix = sort_order
                .iter()
                .take_while(|column| is_constant(row_group, **column))
                .count();
            let columns = sort_positions
                .iter()
                .enumerate()
                .filter(|(_, sort_position)| {
                    !sort_position.is_some_and(|position| position <= constant_prefix)
                })
                .map(|(column, _)| column)
                .collect::<Vec<_>>();
            (!columns.is_empty()).then_some((idx, columns))
        })
        .collect();

    BloomFilterReads {
        columns,
        row_groups,
    }
}

/// Returns true if the footer statistics guarantee that all values of the column in the row group
/// are equal (or all are null).
fn is_constant(row_group: &RowGroupMetaData, parquet_idx: usize) -> bool {
    let Some(statistics) = row_group.column(parquet_idx).statistics() else {
        return false;
    };
    let Ok(num_rows) = u64::try_from(row_group.num_rows()) else {
        return false;
    };
    match statistics.null_count_opt() {
        Some(null_count) if null_count == num_rows => true,
        Some(0) => {
            statistics.min_is_exact()
                && statistics.max_is_exact()
                && statistics.min_bytes_opt().is_some()
                && statistics.min_bytes_opt() == statistics.max_bytes_opt()
        }
        _ => false,
    }
}

/// Prunes the row groups in `access_plan` using the given Bloom filters. The Bloom filters are only
/// read for the row groups in `reads`.
async fn prune_row_groups_by_bloom_filters(
    reader: Box<dyn AsyncFileReader>,
    parquet_meta: &Arc<ParquetMetaData>,
    guarantees: &[(String, HashSet<ScalarValue>)],
    reads: &BloomFilterReads,
    access_plan: ParquetAccessPlan,
    metrics: &ParquetFileMetrics,
) -> DFResult<ParquetAccessPlan> {
    let reader_metadata = ArrowReaderMetadata::try_new(
        Arc::clone(parquet_meta),
        ArrowReaderOptions::new(),
    )?;
    let mut builder =
        ParquetRecordBatchStreamBuilder::new_with_metadata(reader, reader_metadata);

    let mut bloom_filters = vec![BloomFilterStatistics::new(); access_plan.len()];
    for (idx, columns) in &reads.row_groups {
        let idx = *idx;
        for column in columns.iter().map(|column| &reads.columns[*column]) {
            let Some(sbbf) = builder
                .get_row_group_column_bloom_filter(idx, column.parquet_idx)
                .await?
            else {
                continue;
            };
            bloom_filters[idx].insert(
                column.name.clone(),
                sbbf,
                column.physical_type,
                column.type_length,
            );
        }
    }

    let _timer = metrics.bloom_filter_eval_time.timer();
    let mut access_plan = access_plan;
    for idx in reads.row_groups.iter().map(|(idx, _)| *idx) {
        if bloom_filter_excludes_row_group(guarantees, &bloom_filters[idx]) {
            metrics.row_groups_pruned_bloom_filter.add_pruned(1);
            access_plan.skip(idx);
        } else {
            metrics.row_groups_pruned_bloom_filter.add_matched(1);
        }
    }
    Ok(access_plan)
}

/// Returns true if the Bloom filters of a row group prove that none of its rows match. Each of the
/// `guarantees` states that a column must have one of the given values for a row to match (e.g.,
/// `column IN (..)` or `column = value`).
fn bloom_filter_excludes_row_group(
    guarantees: &[(String, HashSet<ScalarValue>)],
    bloom_filters: &BloomFilterStatistics,
) -> bool {
    guarantees.iter().any(|(column, literals)| {
        bloom_filters
            .contained(&Column::new_unqualified(column), literals)
            .is_some_and(|contained| {
                contained.iter().all(|contained| contained == Some(false))
            })
    })
}

/// Returns the row groups in `access_plan` whose footer statistics guarantee all rows match
/// (used to skip page-index loading/evaluation for fully matched row groups).
fn fully_matched_row_groups(
    schema: &Schema,
    parquet_meta: &ParquetMetaData,
    access_plan: &ParquetAccessPlan,
    full_match: &PruningPredicate,
) -> Vec<usize> {
    let row_groups = access_plan.row_group_indexes();
    let Some(may_not_match) =
        row_groups_may_match(schema, parquet_meta, &row_groups, full_match)
    else {
        return Vec::new();
    };
    row_groups
        .into_iter()
        .zip(may_not_match)
        .filter_map(|(idx, may_not_match)| (!may_not_match).then_some(idx))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::Field;
    use datafusion::common::DFSchema;
    use datafusion::datasource::physical_plan::parquet::DefaultParquetFileReaderFactory;
    use datafusion::execution::context::SessionContext;
    use datafusion::logical_expr::{col, lit};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::metadata::SortingColumn;
    use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

    /// Writes `(tenant, seq, payload)` rows into an in-memory Parquet file sorted by
    /// `(tenant, seq)` with page-level statistics enabled.
    async fn write_sorted_parquet(
        rows: &[(&str, i64, &str)],
        row_group_size: usize,
    ) -> (Arc<Schema>, Arc<dyn ObjectStore>, PartitionedFile) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("seq", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group_size))
            .set_data_page_row_count_limit(2)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_sorting_columns(Some(vec![
                SortingColumn {
                    column_idx: 0,
                    descending: false,
                    nulls_first: true,
                },
                SortingColumn {
                    column_idx: 1,
                    descending: false,
                    nulls_first: true,
                },
            ]))
            .build();

        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let location = Path::from("arbitrary.parquet");
        store
            .put(&location, PutPayload::from(buffer))
            .await
            .unwrap();
        let file = PartitionedFile::new_from_meta(store.head(&location).await.unwrap());
        (schema, store, file)
    }

    #[tokio::test]
    async fn prunes_arbitrary_sorted_schema() {
        let (schema, store, file) = write_sorted_parquet(
            &[
                // Row group 0
                ("a", 1, "x"),
                ("a", 2, "y"),
                ("a", 3, "z"),
                // Row group 1
                ("b", 1, "p"),
                ("b", 2, "q"),
                ("c", 1, "r"),
            ],
            3,
        )
        .await;

        let state = SessionContext::new().state();
        let df_schema = Arc::new(DFSchema::try_from(schema).unwrap());
        let filter = col("tenant").eq(lit("b")).and(col("seq").eq(lit(2i64)));
        let config = SortedPruningConfig::new(&state, df_schema, Some(filter));

        let fetcher = ParquetMetadataFetcher::new(&state, Arc::clone(&store));
        let reader_factory = DefaultParquetFileReaderFactory::new(store);
        let sort_columns = |_: &ParquetMetaData| Some(vec![0, 1]);
        let cache = EdgePageCache::new();
        let pruner =
            SortedTablePruner::new(&fetcher, &reader_factory, &config, &sort_columns)
                .with_edge_page_cache(Some(&cache));

        let pruned = pruner.prune_file(file).await.unwrap().unwrap();
        assert_eq!(
            pruned.proven,
            HashSet::from(["tenant".to_owned(), "seq".to_owned()])
        );

        let plan = pruned.file.extension::<ParquetAccessPlan>().unwrap();
        assert_eq!(plan.row_group_indexes(), vec![1]);
        assert!(matches!(
            &plan.inner()[1],
            RowGroupAccess::Selection(selection) if selection.row_count() == 1
        ));
    }
}
