use datafusion::parquet::arrow::arrow_reader::RowSelection;
use datafusion::parquet::file::page_index::offset_index::PageLocation;
use std::ops::Range;

/// Returns the (sorted, non-empty) row ranges selected by the `selection`.
pub(crate) fn selected_ranges(selection: &RowSelection) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut row = 0;
    for selector in selection.iter() {
        if !selector.skip && selector.row_count > 0 {
            ranges.push(row..row + selector.row_count);
        }
        row += selector.row_count;
    }
    ranges
}

/// Returns the pages of a column chunk with `num_rows` rows that overlap with the (sorted,
/// non-empty) `ranges`. Takes linear time, as it walks over the pages and ranges in parallel.
pub(crate) fn overlapping_pages<'a>(
    pages: &'a [PageLocation],
    num_rows: usize,
    ranges: &'a [Range<usize>],
) -> impl Iterator<Item = &'a PageLocation> {
    let first_row =
        |page: &PageLocation| usize::try_from(page.first_row_index).unwrap_or(0);
    let mut ranges = ranges.iter().peekable();
    pages.iter().enumerate().filter_map(move |(idx, page)| {
        let start = first_row(page);
        let end = pages.get(idx + 1).map_or(num_rows, first_row);
        while ranges.next_if(|range| range.end <= start).is_some() {}
        ranges
            .peek()
            .is_some_and(|range| range.start < end)
            .then_some(page)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::parquet::arrow::arrow_reader::RowSelector;

    #[test]
    fn selected_ranges_skips_unselected_rows() {
        let selection = RowSelection::from(vec![
            RowSelector::skip(2),
            RowSelector::select(3),
            RowSelector::skip(1),
            RowSelector::select(0),
            RowSelector::select(4),
        ]);
        assert_eq!(selected_ranges(&selection), vec![2..5, 6..10]);
    }

    #[test]
    #[expect(clippy::single_range_in_vec_init)]
    fn returns_each_overlapping_page_once() {
        // Pages: 0..10, 10..20, 20..30, 30..35.
        assert_eq!(overlapping(&[0..35]), [0, 10, 20, 30]);
        // Two ranges in the same page.
        assert_eq!(overlapping(&[1..2, 5..6]), [0]);
        // A range spanning two pages, and a range in the last page.
        assert_eq!(overlapping(&[9..11, 34..35]), [0, 10, 30]);
        // Ranges at the page boundaries.
        assert_eq!(overlapping(&[10..20]), [10]);
        assert!(overlapping(&[]).is_empty());
    }

    /// Returns the first rows of the pages that overlap with the `ranges`.
    fn overlapping(ranges: &[Range<usize>]) -> Vec<i64> {
        let pages = [0, 10, 20, 30].map(|first_row_index| PageLocation {
            offset: 0,
            compressed_page_size: 0,
            first_row_index,
        });
        overlapping_pages(&pages, 35, ranges)
            .map(|page| page.first_row_index)
            .collect()
    }
}
