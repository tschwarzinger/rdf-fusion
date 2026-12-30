use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use datafusion::parquet::file::metadata::ParquetMetaData;
use roaring::RoaringTreemap;
use std::sync::Arc;

/// A set of 0-based file-level row indices that have been logically deleted from a single Parquet
/// file, backed by a compressed 64-bit [`RoaringTreemap`].
///
/// Cloning is $O(1)$ via an internal [`Arc`]. Attach a [`DeletionVector`] to a
/// [`PartitionedFile`](datafusion::datasource::listing::PartitionedFile) via
/// [`PartitionedFile::with_extension`](datafusion::datasource::listing::PartitionedFile::with_extension)
/// so [`ParquetQuadScanBuilder`](crate::ParquetQuadScanBuilder) excludes those rows during scan
/// planning (intersecting with any existing row-group/page [`RowSelection`]s and skipping row
/// groups or files whose rows are completely deleted).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DeletionVector {
    /// Compressed 64-bit bitmap of 0-based file-level deleted row indices.
    deleted_rows: Arc<RoaringTreemap>,
}

impl DeletionVector {
    /// Creates a new [`DeletionVector`] from unsorted or potentially duplicate 0-based row
    /// indices.
    pub fn new(deleted_rows: impl IntoIterator<Item = u64>) -> Self {
        Self::from_treemap(deleted_rows.into_iter().collect())
    }

    /// Creates a new [`DeletionVector`] from an existing [`RoaringTreemap`].
    pub fn from_treemap(deleted_rows: RoaringTreemap) -> Self {
        Self {
            deleted_rows: Arc::new(deleted_rows),
        }
    }

    /// Creates a new [`DeletionVector`] from already strictly ascending 0-based row indices.
    pub fn from_sorted(deleted_rows: impl IntoIterator<Item = u64>) -> Self {
        let treemap = RoaringTreemap::from_sorted_iter(deleted_rows).expect(
            "DeletionVector::from_sorted requires strictly ascending row indices",
        );
        Self::from_treemap(treemap)
    }

    /// Returns `true` if no rows are marked deleted.
    pub fn is_empty(&self) -> bool {
        self.deleted_rows.is_empty()
    }

    /// Returns the number of deleted rows.
    pub fn len(&self) -> u64 {
        self.deleted_rows.len()
    }

    /// Returns a reference to the underlying [`RoaringTreemap`].
    pub fn treemap(&self) -> &RoaringTreemap {
        &self.deleted_rows
    }

    /// Iterates over the deleted 0-based row indices in ascending order.
    pub fn iter(&self) -> roaring::treemap::Iter<'_> {
        self.deleted_rows.iter()
    }

    /// Applies this deletion vector to `access_plan`, excluding all deleted rows from each
    /// surviving row group and skipping any row group whose rows are all eliminated.
    pub fn apply_to_access_plan(
        &self,
        parquet_meta: &ParquetMetaData,
        access_plan: &mut ParquetAccessPlan,
    ) {
        if self.deleted_rows.is_empty() {
            return;
        }

        let mut rg_start: u64 = 0;
        for (rg_idx, rg) in parquet_meta.row_groups().iter().enumerate() {
            let rg_num_rows = usize::try_from(rg.num_rows()).unwrap_or(0);
            let rg_end = rg_start + rg_num_rows as u64;

            if rg_num_rows == 0
                || matches!(access_plan.inner()[rg_idx], RowGroupAccess::Skip)
            {
                rg_start = rg_end;
                continue;
            }

            let deleted_count = self.deleted_rows.range_cardinality(rg_start..rg_end);
            if deleted_count == 0 {
                rg_start = rg_end;
                continue;
            }

            if deleted_count == rg_num_rows as u64 {
                access_plan.skip(rg_idx);
                rg_start = rg_end;
                continue;
            }

            match &access_plan.inner()[rg_idx] {
                RowGroupAccess::Skip => {}
                RowGroupAccess::Scan => {
                    let keep_selection =
                        self.build_keep_selection_for_range(rg_start, 0, rg_num_rows);
                    access_plan.scan_selection(rg_idx, keep_selection);
                }
                RowGroupAccess::Selection(existing) => {
                    let merged = self.filter_existing_selection(rg_start, existing);
                    if merged.row_count() == 0 {
                        access_plan.skip(rg_idx);
                    } else {
                        access_plan.scan_selection(rg_idx, merged);
                    }
                }
            }

            rg_start = rg_end;
        }
    }

    /// Builds a [`RowSelection`] over `[rel_start..rel_end)` inside a row group starting at
    /// `rg_start`, excluding deleted rows in a single pass.
    fn build_keep_selection_for_range(
        &self,
        rg_start: u64,
        rel_start: usize,
        rel_end: usize,
    ) -> RowSelection {
        let mut selectors = Vec::new();
        self.append_filtered_range(&mut selectors, rg_start, rel_start, rel_end);
        RowSelection::from(selectors)
    }

    /// Filters an existing [`RowSelection`] by inspecting only its selected (`!skip`) ranges
    /// against `self.deleted_rows`.
    ///
    /// Avoids scanning deleted rows outside the already-narrowed selection (critical for
    /// selective lookups on large row groups with dense deletion vectors).
    fn filter_existing_selection(
        &self,
        rg_start: u64,
        existing: &RowSelection,
    ) -> RowSelection {
        let mut selectors = Vec::with_capacity(existing.iter().size_hint().0);
        let mut rel_cursor: usize = 0;

        for selector in existing.iter() {
            let next_cursor = rel_cursor + selector.row_count;
            if selector.skip {
                selectors.push(*selector);
            } else {
                self.append_filtered_range(
                    &mut selectors,
                    rg_start,
                    rel_cursor,
                    next_cursor,
                );
            }
            rel_cursor = next_cursor;
        }

        RowSelection::from(selectors)
    }

    /// Appends [`RowSelector`]s covering `[rel_start..rel_end)` (relative to `rg_start`),
    /// skipping deleted rows and keeping surviving rows.
    fn append_filtered_range(
        &self,
        selectors: &mut Vec<RowSelector>,
        rg_start: u64,
        rel_start: usize,
        rel_end: usize,
    ) {
        let len = rel_end - rel_start;
        if len == 0 {
            return;
        }

        let abs_start = rg_start + rel_start as u64;
        let abs_end = rg_start + rel_end as u64;
        let deleted_in_range = self.deleted_rows.range_cardinality(abs_start..abs_end);

        if deleted_in_range == 0 {
            selectors.push(RowSelector::select(len));
            return;
        }
        if deleted_in_range == len as u64 {
            selectors.push(RowSelector::skip(len));
            return;
        }

        let mut cursor = abs_start;
        let mut iter = self.deleted_rows.iter();
        iter.advance_to(abs_start);
        for abs_idx in iter.take_while(|&idx| idx < abs_end) {
            if abs_idx > cursor {
                selectors.push(RowSelector::select((abs_idx - cursor) as usize));
            }
            selectors.push(RowSelector::skip(1));
            cursor = abs_idx + 1;
        }
        if cursor < abs_end {
            selectors.push(RowSelector::select((abs_end - cursor) as usize));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::metadata::ParquetMetaDataReader;
    use datafusion::parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    /// Builds Parquet metadata with 2 row groups of 5 rows each (file rows 0..5 and 5..10).
    fn two_row_group_metadata() -> ParquetMetaData {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(5))
            .build();
        let mut buf = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props)).unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(0..10))],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(buf))
            .unwrap()
    }

    #[test]
    fn skips_fully_deleted_row_group_and_selects_remaining_rows() {
        let meta = two_row_group_metadata();
        assert_eq!(meta.num_row_groups(), 2);

        // Delete all of row group 0 (0..5) and row 7 (index 2 inside row group 1).
        let dv = DeletionVector::new([7, 0, 1, 2, 3, 4, 7]);
        assert_eq!(dv.iter().collect::<Vec<_>>(), vec![0, 1, 2, 3, 4, 7]);

        let mut plan = ParquetAccessPlan::new_all(meta.num_row_groups());
        dv.apply_to_access_plan(&meta, &mut plan);

        assert_eq!(plan.inner()[0], RowGroupAccess::Skip);
        assert_eq!(
            plan.inner()[1],
            RowGroupAccess::Selection(RowSelection::from_consecutive_ranges(
                [0..2, 3..5].into_iter(),
                5,
            ))
        );
    }

    #[test]
    fn intersects_with_existing_row_selection_and_skips_when_empty() {
        let meta = two_row_group_metadata();
        let mut plan = ParquetAccessPlan::new_all(meta.num_row_groups());
        // Row group 0 selects rows 1..3; row group 1 selects rows 0..4 (file rows 5..9).
        plan.scan_selection(
            0,
            RowSelection::from_consecutive_ranges(std::iter::once(1..3), 5),
        );
        plan.scan_selection(
            1,
            RowSelection::from_consecutive_ranges(std::iter::once(0..4), 5),
        );

        // Delete file rows 1, 2 (eliminates all selected rows in RG 0) and 6 (index 1 in RG 1).
        let dv = DeletionVector::from_sorted([1, 2, 6]);
        dv.apply_to_access_plan(&meta, &mut plan);

        assert_eq!(plan.inner()[0], RowGroupAccess::Skip);
        assert_eq!(
            plan.inner()[1],
            RowGroupAccess::Selection(RowSelection::from_consecutive_ranges(
                [0..1, 2..4].into_iter(),
                5,
            ))
        );
    }
}
