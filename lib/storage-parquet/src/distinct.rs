//! Estimates the number of distinct values in the sorted columns of a scan.
//!
//! Parquet files usually do not contain the number of distinct values. However, it can be derived
//! from the size of the data pages: the ids in a sorted run are delta encoded, so repeated values
//! occupy (almost) no space. Hence, this neither requires additional statistics in the files nor
//! reading any data. See `misc/design/cost-based-join-optimizer.md` for an evaluation.

use crate::page_selection::selected_ranges;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::parquet::basic::{Compression, Encoding};
use datafusion::parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use datafusion::parquet::file::page_index::column_index::ColumnIndexMetaData;
use datafusion::parquet::file::page_index::offset_index::PageLocation;
use datafusion::parquet::file::statistics::Statistics;
use std::ops::Range;

/// The maximum number of pages per file and column that are considered. If more pages are selected,
/// an evenly spaced sample is used. This bounds the time that is spent while planning.
const MAX_SAMPLED_PAGES: usize = 256;

/// The estimate is extrapolated from the pages in which all preceding sort columns are constant if
/// they contain at least this share of the selected rows.
const MIN_SORTED_SHARE: f64 = 0.25;

/// The number of values in a miniblock of the `DELTA_BINARY_PACKED` encoding for 64-bit integers.
/// All deltas in a miniblock have the same bit width.
const MINIBLOCK_VALUES: f64 = 64.0;

/// The bytes that are necessary for encoding a row, independent of the values: each block of 256
/// deltas has a (one byte) minimum and the bit widths of its 4 miniblocks.
const BLOCK_HEADER_BYTES_PER_ROW: f64 = 5.0 / 256.0;

/// The approximate size of the header of a data page and of the encoded values.
const PAGE_HEADER_BYTES: f64 = 28.0;

/// A page is considered to be saturated if its size is at least this share of the size that is
/// expected for the maximum number of distinct values (see [`estimate_run`]).
const SATURATED_SHARE: f64 = 0.8;

/// The estimated number of distinct values in a column of the selected rows of a file.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct DistinctValues {
    /// The bounds of the values. They may be wider than the actual bounds.
    min: i64,
    max: i64,
    rows: f64,
    distinct: f64,
}

/// The values of a column in a run of rows (a page, or an entire column chunk).
#[derive(Debug, Clone, Copy)]
struct Run {
    rows: usize,
    /// The number of rows that are selected by the scan.
    selected: usize,
    min: i64,
    max: i64,
    bytes: f64,
    /// Whether the first value also is the last value of the previous run.
    continues: bool,
}

/// Estimates the number of distinct values in the selected rows for each Parquet leaf column. An
/// entry is [`None`] if the column does not consist of sorted runs, or if it is not encoded with
/// `DELTA_BINARY_PACKED`.
///
/// The file must be sorted as a whole by `sort_columns` (leaf columns). `is_bound` returns whether
/// all selected rows have the same value in a column.
pub(crate) fn estimate_distinct_values(
    meta: &ParquetMetaData,
    access_plan: &ParquetAccessPlan,
    sort_columns: &[usize],
    is_bound: impl Fn(usize) -> bool,
) -> Vec<Option<DistinctValues>> {
    let mut result = vec![None; meta.file_metadata().schema_descr().num_columns()];
    let selected = access_plan
        .row_group_indexes()
        .into_iter()
        .map(|rg| SelectedRowGroup::new(meta, access_plan, rg))
        .collect::<Vec<_>>();
    for (position, column) in sort_columns.iter().enumerate() {
        if is_bound(*column) {
            continue;
        }
        if let Some(entry) = result.get_mut(*column) {
            *entry =
                estimate_column(&selected, *column, &sort_columns[..position], &is_bound);
        }
    }
    result
}

/// Estimates the distinct values in the union of the selected rows of multiple files.
///
/// The files may overlap (e.g., before they are compacted). It is unknown how many values occur in
/// multiple files. The estimate assumes that the rows with values in a common range are randomly
/// distributed across the files. Then, values recur in other files if they already recur within the
/// files.
///
/// Returns [`None`] if `files` is empty.
pub(crate) fn merge_distinct_values(files: &[DistinctValues]) -> Option<f64> {
    if let [file] = files {
        return Some(file.distinct);
    }
    // The bounds split the values into segments that are entirely covered by a file or not at all.
    let mut bounds = files
        .iter()
        .flat_map(|file| [i128::from(file.min), i128::from(file.max) + 1])
        .collect::<Vec<_>>();
    bounds.sort_unstable();
    bounds.dedup();

    let mut distinct = 0.0;
    for segment in bounds.windows(2) {
        let (start, end) = (segment[0], segment[1]);
        let parts = files
            .iter()
            .filter(|file| {
                i128::from(file.min) <= start && end <= i128::from(file.max) + 1
            })
            .map(|file| {
                let values = i128::from(file.max) + 1 - i128::from(file.min);
                let share = (end - start) as f64 / values as f64;
                (file.rows * share, file.distinct * share)
            })
            .collect::<Vec<_>>();
        distinct += merge_samples(&parts).min((end - start) as f64);
    }
    let largest = files.iter().map(|file| file.distinct).reduce(f64::max)?;
    Some(distinct.max(largest))
}

/// Estimates the number of distinct values in the union of random samples that have the given
/// numbers of `(rows, distinct values)`.
fn merge_samples(samples: &[(f64, f64)]) -> f64 {
    let sum = samples.iter().map(|(_, distinct)| distinct).sum::<f64>();
    let largest = samples.iter().map(|(_, d)| *d).fold(0.0, f64::max);
    if samples.len() < 2 || sum <= 0.0 {
        return sum;
    }
    let rows = samples.iter().map(|(rows, _)| rows).sum::<f64>();
    // The expected number of distinct values in a sample if there are `total` values.
    let expected = |total: f64, rows: f64| total * -(-rows / total).exp_m1();
    let expected_sum = |total: f64| -> f64 {
        samples.iter().map(|(rows, _)| expected(total, *rows)).sum()
    };
    // Finds the total number of values that explains the observations.
    let (mut lower, mut upper) = (largest.max(1e-9), rows.max(sum) * 1e3);
    if expected_sum(upper) <= sum {
        return sum;
    }
    for _ in 0..40 {
        let middle = (lower * upper).sqrt();
        if expected_sum(middle) < sum {
            lower = middle;
        } else {
            upper = middle;
        }
    }
    expected(upper, rows).clamp(largest, sum)
}

/// Estimates the number of distinct values in the selected rows of a `column` that is sorted within
/// the runs of the `preceding` sort columns.
fn estimate_column(
    row_groups: &[SelectedRowGroup<'_>],
    column: usize,
    preceding: &[usize],
    is_bound: impl Fn(usize) -> bool,
) -> Option<DistinctValues> {
    let is_sorted = preceding.iter().all(|column| is_bound(*column));
    let num_pages = row_groups
        .iter()
        .map(|row_group| row_group.pages(column).len())
        .sum::<usize>();
    let step = num_pages.div_ceil(MAX_SAMPLED_PAGES).max(1);

    let mut selected_rows = 0;
    // The runs in which all preceding columns are constant.
    let mut sorted = Vec::new();
    // The remaining runs. They also contain values of other rows.
    let mut mixed = Vec::new();
    let pages = row_groups.iter().flat_map(|row_group| {
        let pages = row_group.pages(column);
        pages.map(move |page| (row_group, page))
    });
    for (row_group, page) in pages.step_by(step) {
        let rows = row_group.page_rows(column, page);
        let selected = row_group.count_selected(&rows);
        if selected == 0 {
            continue;
        }
        selected_rows += selected;
        let is_constant = |column: &usize| row_group.is_constant(*column, &rows);
        if preceding.iter().all(is_constant) {
            sorted.push(row_group.run(column, page, selected)?);
        } else if is_sorted {
            mixed.push(row_group.run(column, page, selected)?);
        }
    }

    let count = |runs: &[Run]| runs.iter().map(|run| run.selected).sum::<usize>() as f64;
    let runs = if count(&sorted) >= selected_rows as f64 * MIN_SORTED_SHARE {
        sorted
    } else {
        sorted.extend(mixed);
        sorted
    };
    let considered_rows = count(&runs);
    if considered_rows == 0.0 || considered_rows < selected_rows as f64 * MIN_SORTED_SHARE
    {
        return None;
    }

    let total_rows = row_groups.iter().map(|rg| rg.num_selected).sum::<usize>() as f64;
    let distinct = runs
        .iter()
        .map(|run| {
            let distinct = estimate_run(run) - f64::from(u8::from(run.continues));
            distinct.max(0.0) * run.selected as f64 / run.rows as f64
        })
        .sum::<f64>();
    Some(DistinctValues {
        min: runs.iter().map(|run| run.min).min()?,
        max: runs.iter().map(|run| run.max).max()?,
        rows: total_rows,
        distinct: (distinct * total_rows / considered_rows).clamp(1.0, total_rows),
    })
}

/// Estimates the number of distinct values in a sorted run of delta encoded values.
///
/// The bit width of a miniblock is determined by the largest gap between consecutive values. If
/// there are fewer distinct values than miniblocks, only the miniblocks with a new value occupy
/// space. Otherwise, all of them do, and additional values hardly change the size as the gaps
/// become smaller. In this case, there may be anything from one new value per miniblock to only
/// distinct values. The estimate is the lower bound: it is better to overestimate the size of a
/// join than to miss that it explodes.
fn estimate_run(run: &Run) -> f64 {
    if run.min == run.max {
        return 1.0;
    }
    let rows = run.rows as f64;
    let range = run.max as f64 - run.min as f64;
    let miniblocks = rows / MINIBLOCK_VALUES;
    let max_distinct = rows.min(range + 1.0);

    let expected_bytes = |distinct: f64| {
        let values_per_miniblock = distinct / miniblocks;
        let non_empty = 1.0 - (-values_per_miniblock).exp();
        // The expected maximum of exponentially distributed gaps.
        let largest_gap =
            range / distinct * (values_per_miniblock.max(1.0).ln() + 0.58).max(1.0);
        let bit_width = ((largest_gap + 1.0).log2() + 0.5).max(1.0);
        miniblocks * non_empty * bit_width * MINIBLOCK_VALUES / 8.0
    };
    if max_distinct > miniblocks
        && run.bytes >= SATURATED_SHARE * expected_bytes(max_distinct)
    {
        return miniblocks.max(2.0);
    }
    // Even a single gap between repeated values is visible in the size. Otherwise, all deltas are
    // equal (e.g., consecutive ids), as the encoding subtracts the minimum delta of each block.
    if run.bytes < expected_bytes(2.0) / 2.0 {
        return max_distinct;
    }
    // The size is monotonic as long as most miniblocks contain at most one new value.
    let (mut lower, mut upper) = (2.0, max_distinct.min(miniblocks * 2.0).max(2.0));
    for _ in 0..12 {
        let middle = f64::midpoint(lower, upper);
        if expected_bytes(middle) < run.bytes {
            lower = middle;
        } else {
            upper = middle;
        }
    }
    upper
}

/// The selected rows of a row group.
struct SelectedRowGroup<'a> {
    row_group: &'a RowGroupMetaData,
    num_rows: usize,
    /// The selected rows (sorted, disjoint).
    ranges: Vec<Range<usize>>,
    num_selected: usize,
    /// The page index of each leaf column. Empty if it has not been loaded.
    column_index: &'a [ColumnIndexMetaData],
    locations: Vec<&'a [PageLocation]>,
}

impl<'a> SelectedRowGroup<'a> {
    #[expect(clippy::single_range_in_vec_init)]
    fn new(
        meta: &'a ParquetMetaData,
        access_plan: &ParquetAccessPlan,
        rg: usize,
    ) -> Self {
        let row_group = meta.row_group(rg);
        let num_rows = usize::try_from(row_group.num_rows()).unwrap_or(0);
        let ranges = match &access_plan.inner()[rg] {
            RowGroupAccess::Skip => vec![],
            RowGroupAccess::Scan => vec![0..num_rows],
            RowGroupAccess::Selection(selection) => selected_ranges(selection),
        };
        let column_index = meta.column_index().and_then(|index| index.get(rg));
        let offset_index = meta.offset_index().and_then(|index| index.get(rg));
        let (column_index, locations) = match (column_index, offset_index) {
            (Some(column_index), Some(offset_index)) => (
                column_index.as_slice(),
                offset_index
                    .iter()
                    .map(|offsets| offsets.page_locations().as_slice())
                    .collect(),
            ),
            _ => (&[] as &[_], vec![]),
        };
        Self {
            row_group,
            num_rows,
            num_selected: ranges.iter().map(Range::len).sum(),
            ranges,
            column_index,
            locations,
        }
    }

    /// Returns the indices of the pages of `column` that may contain selected rows. Without a page
    /// index, the entire column chunk is considered to be a single page.
    fn pages(&self, column: usize) -> Range<usize> {
        let (Some(first), Some(last)) = (self.ranges.first(), self.ranges.last()) else {
            return 0..0;
        };
        match self.locations.get(column) {
            Some(pages) if !pages.is_empty() => {
                page_at(pages, first.start)..page_at(pages, last.end - 1) + 1
            }
            _ => 0..1,
        }
    }

    /// Returns the rows of a page of `column`.
    fn page_rows(&self, column: usize, page: usize) -> Range<usize> {
        let pages = self.locations.get(column).copied().unwrap_or_default();
        let end = pages.get(page + 1).map_or(self.num_rows, first_row);
        pages.get(page).map_or(0, first_row)..end
    }

    /// Returns the number of selected rows within `rows`.
    fn count_selected(&self, rows: &Range<usize>) -> usize {
        let first = self.ranges.partition_point(|range| range.end <= rows.start);
        self.ranges[first..]
            .iter()
            .take_while(|range| range.start < rows.end)
            .map(|range| range.end.min(rows.end) - range.start.max(rows.start))
            .sum()
    }

    /// Returns whether all `rows` are known to have the same value in `column` (or are null).
    fn is_constant(&self, column: usize, rows: &Range<usize>) -> bool {
        let is_null = |nulls: Option<u64>| nulls == Some(self.num_rows as u64);
        let chunk = self.row_group.column(column).statistics();
        if chunk.is_some_and(|statistics| is_null(statistics.null_count_opt())) {
            return true;
        }
        if let Some((min, max)) = self.chunk_bounds(column)
            && min == max
        {
            return true;
        }
        let (Some(ColumnIndexMetaData::INT64(index)), Some(pages)) =
            (self.column_index.get(column), self.locations.get(column))
        else {
            return false;
        };
        if pages.is_empty() || rows.is_empty() {
            return false;
        }
        let mut pages = page_at(pages, rows.start)..=page_at(pages, rows.end - 1);
        let first = index.min_value(*pages.start());
        first.is_some()
            && pages.all(|page| {
                index.min_value(page) == first
                    && index.max_value(page) == first
                    && index.null_count(page) == Some(0)
            })
    }

    /// Returns the bounds of a column chunk without nulls.
    fn chunk_bounds(&self, column: usize) -> Option<(i64, i64)> {
        match self.row_group.column(column).statistics()? {
            Statistics::Int64(statistics) if statistics.null_count_opt() == Some(0) => {
                Some((*statistics.min_opt()?, *statistics.max_opt()?))
            }
            _ => None,
        }
    }

    /// Returns [`None`] if the size of the encoded values does not reveal the distinct values.
    fn run(&self, column: usize, page: usize, selected: usize) -> Option<Run> {
        let chunk = self.row_group.column(column);
        let is_delta_encoded = chunk.compression() == Compression::UNCOMPRESSED
            && chunk.dictionary_page_offset().is_none()
            && chunk
                .encodings()
                .any(|encoding| encoding == Encoding::DELTA_BINARY_PACKED);
        if !is_delta_encoded {
            return None;
        }

        let rows = self.page_rows(column, page).len();
        let locations = self.locations.get(column).copied().unwrap_or_default();
        let (min, max, bytes, continues) = match locations.get(page) {
            Some(location) => {
                let ColumnIndexMetaData::INT64(index) = self.column_index.get(column)?
                else {
                    return None;
                };
                let min = *index.min_value(page)?;
                let previous = page.checked_sub(1).and_then(|p| index.max_value(p));
                let bytes = f64::from(location.compressed_page_size) - PAGE_HEADER_BYTES;
                (min, *index.max_value(page)?, bytes, previous == Some(&min))
            }
            None => {
                let (min, max) = self.chunk_bounds(column)?;
                (min, max, chunk.compressed_size() as f64, false)
            }
        };
        Some(Run {
            rows,
            selected,
            min,
            max,
            bytes: bytes - rows as f64 * BLOCK_HEADER_BYTES_PER_ROW,
            continues,
        })
    }
}

fn first_row(page: &PageLocation) -> usize {
    usize::try_from(page.first_row_index).unwrap_or(0)
}

/// Returns the index of the page that contains `row`.
fn page_at(pages: &[PageLocation], row: usize) -> usize {
    pages
        .partition_point(|page| first_row(page) <= row)
        .saturating_sub(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::arrow::arrow_reader::{
        ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector,
    };
    use datafusion::parquet::file::metadata::PageIndexPolicy;
    use datafusion::parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    const PAGE_ROWS: usize = 4096;

    /// Writes a file with the (sorted) columns predicate, object, and subject.
    fn write(rows: &[(i64, i64)], object_type: &DataType) -> ParquetMetaData {
        let predicates = Int64Array::from_iter_values(rows.iter().map(|(p, _)| *p));
        let objects = Int64Array::from_iter_values(rows.iter().map(|(_, o)| *o));
        // The subjects are not sorted across objects.
        let subjects = (0..rows.len() as i64).map(|i| i * 7919 % 1_000_003);
        let batch = RecordBatch::try_from_iter([
            ("p", Arc::new(predicates) as ArrayRef),
            ("o", cast(&objects, object_type).unwrap()),
            ("s", Arc::new(Int64Array::from_iter_values(subjects)) as _),
        ])
        .unwrap();
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_encoding(match object_type {
                DataType::Int64 => Encoding::DELTA_BINARY_PACKED,
                _ => Encoding::PLAIN,
            })
            .set_data_page_row_count_limit(PAGE_ROWS)
            .set_write_batch_size(PAGE_ROWS)
            .build();
        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let options =
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(
            bytes::Bytes::from(buffer),
            options,
        );
        reader.unwrap().metadata().as_ref().clone()
    }

    /// Estimates the distinct objects of the predicate in `selected` rows.
    fn estimate(meta: &ParquetMetaData, selected: Range<usize>) -> Option<f64> {
        estimate_columns(meta, selected)[1].map(|values| values.distinct)
    }

    fn estimate_columns(
        meta: &ParquetMetaData,
        selected: Range<usize>,
    ) -> Vec<Option<DistinctValues>> {
        let rows = usize::try_from(meta.row_group(0).num_rows()).unwrap();
        let selection = RowSelection::from(vec![
            RowSelector::skip(selected.start),
            RowSelector::select(selected.len()),
            RowSelector::skip(rows - selected.end),
        ]);
        let plan = ParquetAccessPlan::new(vec![RowGroupAccess::Selection(selection)]);
        estimate_distinct_values(meta, &plan, &[0, 1, 2], |column| column == 0)
    }

    /// A single predicate with `distinct` objects whose ids are irregularly distributed.
    fn uniform(rows: usize, distinct: usize) -> Vec<(i64, i64)> {
        let mut ids = (0..distinct as u64)
            .map(|i| (i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 34) as i64)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        (0..rows).map(|i| (1, ids[i * distinct / rows])).collect()
    }

    #[track_caller]
    fn assert_within(actual: f64, expected: f64, factor: f64) {
        let error = (actual / expected).max(expected / actual);
        assert!(error <= factor, "{actual} instead of {expected}");
    }

    #[test]
    fn repeated_values_are_counted() {
        let rows = 25 * PAGE_ROWS;
        for distinct in [1, 10, 100, 500, 1_000] {
            let meta = write(&uniform(rows, distinct), &DataType::Int64);
            let actual = estimate(&meta, 0..rows).unwrap();
            assert_within(actual, distinct as f64, 2.0);
        }
    }

    /// If each miniblock contains a new value, the estimate is a lower bound.
    #[test]
    fn many_distinct_values_are_underestimated() {
        let rows = 25 * PAGE_ROWS;
        for distinct in [rows / 8, rows] {
            let meta = write(&uniform(rows, distinct), &DataType::Int64);
            let actual = estimate(&meta, 0..rows).unwrap();
            assert_within(actual, rows as f64 / MINIBLOCK_VALUES, 2.1);
            assert!(actual < distinct as f64);
        }
    }

    /// The deltas between consecutive ids need no space.
    #[test]
    fn consecutive_values_are_distinct() {
        let rows = 10 * PAGE_ROWS;
        for stride in [1, 3] {
            let ids = (0..rows as i64).map(|i| (1, 1_000 + i * stride));
            let meta = write(&ids.collect::<Vec<_>>(), &DataType::Int64);
            assert_within(estimate(&meta, 0..rows).unwrap(), rows as f64, 1.01);
        }
        let two_values = (0..rows as i64).map(|i| (1, i64::from(i > 100)));
        let meta = write(&two_values.collect::<Vec<_>>(), &DataType::Int64);
        assert_within(estimate(&meta, 0..rows).unwrap(), 2.0, 1.5);
    }

    #[test]
    fn only_selected_rows_are_considered() {
        let rows = 10 * PAGE_ROWS;
        // The predicates share a page.
        let mut quads = uniform(rows + 100, 40);
        quads.extend(uniform(rows, 1).iter().map(|(_, o)| (2, *o)));
        let meta = write(&quads, &DataType::Int64);
        assert_within(estimate(&meta, 0..rows + 100).unwrap(), 40.0, 2.0);
        assert_within(estimate(&meta, rows + 100..quads.len()).unwrap(), 1.0, 1.2);
    }

    /// The rows of a small predicate do not cover an entire page.
    #[test]
    fn small_selections_are_estimated_with_the_surrounding_page() {
        let mut quads = uniform(2_000, 100);
        quads.extend(uniform(1_000, 2).iter().map(|(_, o)| (2, *o)));
        quads.extend(uniform(1_000, 50).iter().map(|(_, o)| (3, *o)));
        let meta = write(&quads, &DataType::Int64);
        let actual = estimate(&meta, 2_000..3_000).unwrap();
        assert!((2.0..100.0).contains(&actual), "{actual}");
    }

    #[test]
    fn unsorted_columns_have_no_estimate() {
        let rows = 10 * PAGE_ROWS;
        let meta = write(&uniform(rows, 1_000), &DataType::Int64);
        assert!(estimate_columns(&meta, 0..rows)[2].is_none());
    }

    #[test]
    fn other_encodings_have_no_estimate() {
        let rows = (0..10_000).map(|i| (1, 1_000 + i / 1_000));
        let meta = write(&rows.collect::<Vec<_>>(), &DataType::Utf8);
        assert_eq!(estimate(&meta, 0..10_000), None);
    }

    /// If all rows of a row group match, only the footer is loaded.
    #[test]
    fn entire_row_groups_do_not_require_the_page_index() {
        let rows = 25 * PAGE_ROWS;
        let meta = write(&uniform(rows, 500), &DataType::Int64);
        let footer = meta
            .into_builder()
            .set_column_index(None)
            .set_offset_index(None)
            .build();
        let plan = ParquetAccessPlan::new_all(1);
        let estimate = estimate_distinct_values(&footer, &plan, &[0, 1, 2], |_| false);
        assert_within(estimate[1].unwrap().distinct, 500.0, 2.0);
    }

    fn file(min: i64, max: i64, rows: f64, distinct: f64) -> DistinctValues {
        DistinctValues {
            min,
            max,
            rows,
            distinct,
        }
    }

    #[test]
    fn values_of_disjoint_files_are_added() {
        let files = [
            file(0, 999, 5_000.0, 100.0),
            file(1_000, 9_999, 5_000.0, 200.0),
        ];
        assert_within(merge_distinct_values(&files).unwrap(), 300.0, 1.001);
        assert_eq!(merge_distinct_values(&files[..1]), Some(100.0));
        assert_eq!(merge_distinct_values(&[]), None);
    }

    #[test]
    fn recurring_values_of_overlapping_files_are_not_added() {
        // Each value has 50 rows per file.
        let recurring = [file(0, 100_000, 5_000.0, 100.0); 4];
        assert_within(merge_distinct_values(&recurring).unwrap(), 100.0, 1.01);
        // The values are unique within the files.
        let unique = [file(0, 100_000, 5_000.0, 5_000.0); 4];
        assert_within(merge_distinct_values(&unique).unwrap(), 20_000.0, 1.01);
        // Half of the values recur.
        let sample = |rows: f64, total: f64| total * (1.0 - (-rows / total).exp());
        let samples = [file(0, 100_000, 5_000.0, sample(5_000.0, 5_000.0)); 4];
        let expected = sample(20_000.0, 5_000.0);
        assert_within(merge_distinct_values(&samples).unwrap(), expected, 1.01);
    }

    /// New files overlap with the disjoint files that have already been compacted.
    #[test]
    fn small_files_do_not_hide_the_values_of_disjoint_files() {
        let mut files = (0..10)
            .map(|i| file(i * 1_000, i * 1_000 + 999, 10_000.0, 100.0))
            .collect::<Vec<_>>();
        files.push(file(0, 9_999, 1_000.0, 600.0));
        assert_within(merge_distinct_values(&files).unwrap(), 1_000.0, 1.1);
    }

    #[test]
    fn extreme_values_do_not_overflow() {
        let files = [file(i64::MIN, i64::MAX, 100.0, 10.0); 2];
        assert_within(merge_distinct_values(&files).unwrap(), 10.0, 1.1);
        let run = Run {
            rows: PAGE_ROWS,
            selected: PAGE_ROWS,
            min: i64::MIN,
            max: i64::MAX,
            bytes: 100.0,
            continues: false,
        };
        assert!(estimate_run(&run) >= 2.0);
    }
}
