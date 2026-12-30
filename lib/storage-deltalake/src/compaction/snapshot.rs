use crate::compaction::config::SortedCompactionConfig;
use crate::compaction::key_range::{KeyRange, KeyTuple};
use crate::error::DeltaQuadsStorageError;
use chrono::DateTime;
use datafusion::arrow::array::{Array, ArrayRef, StructArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Fields, SchemaRef};
use datafusion::common::Column;
use datafusion::common::pruning::PruningStatistics;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::statistics::Statistics;
use datafusion::scalar::ScalarValue;
use deltalake::DeltaTable;
use deltalake::kernel::LogDataHandler;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectMeta, ObjectStore};
use std::sync::Arc;

/// Default Delta Lake string prefix truncation length (`delta.dataSkippingStringPrefixLength`).
const DEFAULT_STRING_STATS_PREFIX_LEN: usize = 32;

/// Metadata for a single non-empty active Parquet file considered by the compaction planner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionFile {
    /// Relative path of the file within the Delta table.
    pub path: String,
    /// Size of the file in bytes.
    pub size: u64,
    /// Conservative inclusive lexicographical key range over `sort_columns`.
    ///
    /// Derived from per-column Delta/Parquet min/max statistics, so secondary sort columns may
    /// overestimate the true first/last row tuple.
    pub key_range: KeyRange,
    /// Total physical row count of the Parquet file, when known.
    pub total_rows: Option<u64>,
    /// Number of logically deleted rows recorded in this file's Delta Lake Deletion Vector.
    pub deleted_rows: u64,
}

impl CompactionFile {
    /// Creates a new [`CompactionFile`] with no recorded deletions.
    pub fn new(path: impl Into<String>, size: u64, key_range: KeyRange) -> Self {
        Self {
            path: path.into(),
            size,
            key_range,
            total_rows: None,
            deleted_rows: 0,
        }
    }

    /// Sets the file's total physical row count and logically deleted row count.
    pub fn with_row_counts(mut self, total_rows: u64, deleted_rows: u64) -> Self {
        self.total_rows = Some(total_rows);
        self.deleted_rows = deleted_rows;
        self
    }

    /// Returns the ratio of logically deleted rows to total physical rows (`0.0` if unknown or
    /// zero).
    pub fn deleted_rows_ratio(&self) -> f64 {
        match self.total_rows {
            Some(total) if total > 0 && self.deleted_rows > 0 => {
                self.deleted_rows as f64 / total as f64
            }
            _ => 0.0,
        }
    }
}

/// Extracts [`CompactionFile`] entries for all non-empty active files in `table`'s current
/// snapshot.
///
/// Empty (0-row) files are skipped. Column `minValues`/`maxValues` for `config.sort_columns()` are
/// first read from the Delta log via `deltalake`'s [`PruningStatistics`] implementation on
/// [`LogDataHandler`]. Whenever stats are missing or appear prefix-truncated for a sort column,
/// this falls back to reading the Parquet footer metadata via `table.object_store()` and
/// `parquet`'s [`StatisticsConverter`]. Returns an error if a non-empty file has no extractable
/// statistics for the configured `sort_columns`.
pub async fn extract_compaction_files(
    table: &DeltaTable,
    config: &SortedCompactionConfig,
) -> Result<Vec<CompactionFile>, DeltaQuadsStorageError> {
    let snapshot = table.snapshot()?;
    let schema = snapshot.snapshot().arrow_schema();
    let sort_fields = resolve_sort_fields(&schema, config.sort_columns())?;
    let object_store = table.object_store();

    let log_data = snapshot.log_data();
    let delta_stats = DeltaStatsColumns::extract(&log_data, &sort_fields);

    let file_metas: Vec<(String, u64, i64, u64)> = log_data
        .into_iter()
        .map(|fv| {
            let path = fv.path().into_owned();
            let size = u64::try_from(fv.size()).map_err(|_| {
                DeltaQuadsStorageError::Corruption(format!(
                    "Negative file size {} for file '{path}'",
                    fv.size()
                ))
            })?;
            let deleted_rows = fv
                .deletion_vector_descriptor()
                .map_or(0, |dv| u64::try_from(dv.cardinality).unwrap_or(0));
            Ok((path, size, fv.modification_time(), deleted_rows))
        })
        .collect::<Result<Vec<_>, DeltaQuadsStorageError>>()?;

    let mut files = Vec::with_capacity(file_metas.len());
    for (idx, (path, size, modification_time, deleted_rows)) in
        file_metas.into_iter().enumerate()
    {
        let (key_range, total_rows) = match delta_stats
            .extract_file_range(idx, &sort_fields)?
        {
            StatsExtraction::Exact(range, rows) => (range, rows),
            StatsExtraction::EmptyFile => continue,
            StatsExtraction::NeedsParquetFallback => {
                match extract_key_range_from_parquet(
                    Arc::clone(&object_store),
                    &path,
                    size,
                    modification_time,
                    &schema,
                    &sort_fields,
                )
                .await?
                {
                    ParquetExtraction::Range(range, rows) => (range, rows),
                    ParquetExtraction::EmptyFile => continue,
                    ParquetExtraction::MissingStats => {
                        return Err(DeltaQuadsStorageError::Other(format!(
                            "Cannot extract key range for file '{path}' over sort columns {:?}: \
                                 missing or unsupported Parquet statistics",
                            config.sort_columns()
                        )));
                    }
                }
            }
        };

        files.push(
            CompactionFile::new(path, size, key_range)
                .with_row_counts(total_rows, deleted_rows),
        );
    }

    Ok(files)
}

#[derive(Debug)]
struct SortField {
    name: String,
    data_type: DataType,
    nullable: bool,
}

fn resolve_sort_fields(
    schema: &SchemaRef,
    sort_columns: &[String],
) -> Result<Vec<SortField>, DeltaQuadsStorageError> {
    sort_columns
        .iter()
        .map(|name| {
            let field = schema.field_with_name(name).map_err(|e| {
                DeltaQuadsStorageError::InvalidArguments(format!(
                    "Sort column '{name}' not found in table schema: {e}"
                ))
            })?;
            Ok(SortField {
                name: name.clone(),
                data_type: field.data_type().clone(),
                nullable: field.is_nullable(),
            })
        })
        .collect()
}

/// Pre-extracted Arrow statistics arrays from `deltalake`'s [`LogDataHandler`].
struct DeltaStatsColumns {
    row_counts: Option<ArrayRef>,
    /// Per sort column: `(min_values, max_values, null_counts)`.
    columns: Vec<(Option<ArrayRef>, Option<ArrayRef>, Option<ArrayRef>)>,
}

impl DeltaStatsColumns {
    fn extract(log_data: &LogDataHandler<'_>, sort_fields: &[SortField]) -> Self {
        let row_counts = log_data.row_counts();
        let columns = sort_fields
            .iter()
            .map(|field| {
                // Struct columns have nested stats; fall back to Parquet footer for them.
                if matches!(field.data_type, DataType::Struct(_)) {
                    return (None, None, None);
                }
                let col = Column::from_name(&field.name);
                (
                    log_data.min_values(&col),
                    log_data.max_values(&col),
                    log_data.null_counts(&col),
                )
            })
            .collect();
        Self {
            row_counts,
            columns,
        }
    }

    fn extract_file_range(
        &self,
        file_idx: usize,
        sort_fields: &[SortField],
    ) -> Result<StatsExtraction, DeltaQuadsStorageError> {
        let Some(row_count) = extract_u64_at(self.row_counts.as_ref(), file_idx) else {
            return Ok(StatsExtraction::NeedsParquetFallback);
        };
        if row_count == 0 {
            return Ok(StatsExtraction::EmptyFile);
        }

        let mut min_values = Vec::with_capacity(sort_fields.len());
        let mut max_values = Vec::with_capacity(sort_fields.len());

        for (field, (mins, maxes, nulls)) in sort_fields.iter().zip(&self.columns) {
            let Some(null_count) = extract_u64_at(nulls.as_ref(), file_idx) else {
                return Ok(StatsExtraction::NeedsParquetFallback);
            };
            let typed_null =
                ScalarValue::try_from(&field.data_type).unwrap_or(ScalarValue::Null);

            if null_count == row_count {
                min_values.push(typed_null.clone());
                max_values.push(typed_null);
                continue;
            }

            let (Some(min_arr), Some(max_arr)) = (mins.as_ref(), maxes.as_ref()) else {
                return Ok(StatsExtraction::NeedsParquetFallback);
            };
            if min_arr.is_null(file_idx) || max_arr.is_null(file_idx) {
                return Ok(StatsExtraction::NeedsParquetFallback);
            }

            let parsed_min = ScalarValue::try_from_array(min_arr.as_ref(), file_idx)?;
            let parsed_max = ScalarValue::try_from_array(max_arr.as_ref(), file_idx)?;

            if is_possibly_truncated(&parsed_min) || is_possibly_truncated(&parsed_max) {
                return Ok(StatsExtraction::NeedsParquetFallback);
            }

            // With `nulls_first: true`, any present null makes NULL the true minimum.
            let effective_min = if null_count > 0 {
                typed_null
            } else {
                parsed_min
            };

            if effective_min.partial_cmp(&parsed_max) == Some(std::cmp::Ordering::Greater)
            {
                return Ok(StatsExtraction::NeedsParquetFallback);
            }

            min_values.push(effective_min);
            max_values.push(parsed_max);
        }

        Ok(StatsExtraction::Exact(
            KeyRange::new(KeyTuple::new(min_values), KeyTuple::new(max_values)),
            row_count,
        ))
    }
}

fn extract_u64_at(array: Option<&ArrayRef>, idx: usize) -> Option<u64> {
    let arr = array?;
    if arr.is_null(idx) {
        return None;
    }
    match ScalarValue::try_from_array(arr.as_ref(), idx).ok()? {
        ScalarValue::UInt64(Some(v)) => Some(v),
        ScalarValue::Int64(Some(v)) => u64::try_from(v).ok(),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum StatsExtraction {
    Exact(KeyRange, u64),
    EmptyFile,
    NeedsParquetFallback,
}

fn is_possibly_truncated(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => {
            s.chars().count() >= DEFAULT_STRING_STATS_PREFIX_LEN
        }
        ScalarValue::Binary(Some(b))
        | ScalarValue::LargeBinary(Some(b))
        | ScalarValue::BinaryView(Some(b))
        | ScalarValue::FixedSizeBinary(_, Some(b)) => {
            b.len() >= DEFAULT_STRING_STATS_PREFIX_LEN
        }
        _ => false,
    }
}

enum ParquetExtraction {
    Range(KeyRange, u64),
    EmptyFile,
    MissingStats,
}

async fn extract_key_range_from_parquet(
    object_store: Arc<dyn ObjectStore>,
    path: &str,
    size: u64,
    modification_time: i64,
    schema: &SchemaRef,
    sort_fields: &[SortField],
) -> Result<ParquetExtraction, DeltaQuadsStorageError> {
    let last_modified =
        DateTime::from_timestamp_millis(modification_time).unwrap_or_default();
    let meta = ObjectMeta {
        location: ObjectPath::from(path),
        last_modified,
        size,
        e_tag: None,
        version: None,
    };

    let metadata = DFParquetMetadata::new(object_store.as_ref(), &meta)
        .fetch_metadata()
        .await?;

    Ok(extract_key_range_from_parquet_metadata(
        metadata.as_ref(),
        schema,
        sort_fields,
    ))
}

fn extract_key_range_from_parquet_metadata(
    metadata: &ParquetMetaData,
    schema: &SchemaRef,
    sort_fields: &[SortField],
) -> ParquetExtraction {
    let total_rows: i64 = metadata.row_groups().iter().map(|rg| rg.num_rows()).sum();
    if total_rows == 0 {
        return ParquetExtraction::EmptyFile;
    }

    let mut min_values = Vec::with_capacity(sort_fields.len());
    let mut max_values = Vec::with_capacity(sort_fields.len());

    for field in sort_fields {
        let Some(bounds) = extract_field_bounds_from_parquet(
            metadata,
            schema,
            &[field.name.as_str()],
            &field.data_type,
            field.nullable,
        ) else {
            return ParquetExtraction::MissingStats;
        };
        min_values.push(bounds.min);
        max_values.push(bounds.max);
    }

    ParquetExtraction::Range(
        KeyRange::new(KeyTuple::new(min_values), KeyTuple::new(max_values)),
        total_rows as u64,
    )
}

struct FieldBounds {
    min: ScalarValue,
    max: ScalarValue,
    all_null: bool,
    has_nulls: bool,
}

fn extract_field_bounds_from_parquet(
    metadata: &ParquetMetaData,
    schema: &SchemaRef,
    path: &[&str],
    data_type: &DataType,
    nullable: bool,
) -> Option<FieldBounds> {
    if let DataType::Struct(fields) = data_type {
        return extract_struct_bounds_from_parquet(
            metadata, schema, path, fields, nullable,
        );
    }

    if path.len() > 1 {
        return extract_nested_leaf_bounds_from_parquet(metadata, path, data_type);
    }

    let parquet_schema = metadata.file_metadata().schema_descr();
    let converter =
        StatisticsConverter::try_new(path[0], schema.as_ref(), parquet_schema).ok()?;

    let non_empty_rgs: Vec<_> = metadata
        .row_groups()
        .iter()
        .filter(|rg| rg.num_rows() > 0)
        .collect();
    let mins = converter
        .row_group_mins(non_empty_rgs.iter().copied())
        .ok()?;
    let maxes = converter
        .row_group_maxes(non_empty_rgs.iter().copied())
        .ok()?;
    let null_counts: UInt64Array = converter
        .row_group_null_counts(non_empty_rgs.iter().copied())
        .ok()?;

    let mut col_min: Option<ScalarValue> = None;
    let mut col_max: Option<ScalarValue> = None;
    let mut has_nulls = false;

    for (idx, rg) in non_empty_rgs.iter().enumerate() {
        if null_counts.is_null(idx) {
            return None;
        }
        let nc = null_counts.value(idx);
        if nc > 0 {
            has_nulls = true;
        }
        if nc as i64 == rg.num_rows() {
            continue;
        }
        if mins.is_null(idx) || maxes.is_null(idx) {
            return None;
        }

        let rg_min = ScalarValue::try_from_array(mins.as_ref(), idx).ok()?;
        let rg_max = ScalarValue::try_from_array(maxes.as_ref(), idx).ok()?;
        col_min = Some(match col_min {
            Some(existing) if existing <= rg_min => existing,
            _ => rg_min,
        });
        col_max = Some(match col_max {
            Some(existing) if existing >= rg_max => existing,
            _ => rg_max,
        });
    }

    let typed_null = ScalarValue::try_from(data_type).unwrap_or(ScalarValue::Null);
    match (col_min, col_max, has_nulls) {
        (Some(_), Some(max), true) => Some(FieldBounds {
            min: typed_null,
            max,
            all_null: false,
            has_nulls: true,
        }),
        (Some(min), Some(max), false) => Some(FieldBounds {
            min,
            max,
            all_null: false,
            has_nulls: false,
        }),
        (None, None, true) => Some(FieldBounds {
            min: typed_null.clone(),
            max: typed_null,
            all_null: true,
            has_nulls: true,
        }),
        _ => None,
    }
}

fn extract_nested_leaf_bounds_from_parquet(
    metadata: &ParquetMetaData,
    path: &[&str],
    data_type: &DataType,
) -> Option<FieldBounds> {
    let mut col_min: Option<ScalarValue> = None;
    let mut col_max: Option<ScalarValue> = None;
    let mut has_nulls = false;

    for rg in metadata.row_groups() {
        if rg.num_rows() == 0 {
            continue;
        }
        let col_chunk = rg
            .columns()
            .iter()
            .find(|c| c.column_descr().path().parts() == path)?;
        let stats = col_chunk.statistics()?;
        let nc = stats.null_count_opt()?;
        if nc > 0 {
            has_nulls = true;
        }
        if nc as i64 == rg.num_rows() {
            continue;
        }
        let (rg_min, rg_max) = parse_leaf_parquet_stats(stats, data_type)?;
        col_min = Some(match col_min {
            Some(existing) if existing <= rg_min => existing,
            _ => rg_min,
        });
        col_max = Some(match col_max {
            Some(existing) if existing >= rg_max => existing,
            _ => rg_max,
        });
    }

    let typed_null = ScalarValue::try_from(data_type).unwrap_or(ScalarValue::Null);
    match (col_min, col_max, has_nulls) {
        (Some(_), Some(max), true) => Some(FieldBounds {
            min: typed_null,
            max,
            all_null: false,
            has_nulls: true,
        }),
        (Some(min), Some(max), false) => Some(FieldBounds {
            min,
            max,
            all_null: false,
            has_nulls: false,
        }),
        (None, None, true) => Some(FieldBounds {
            min: typed_null.clone(),
            max: typed_null,
            all_null: true,
            has_nulls: true,
        }),
        _ => None,
    }
}

fn parse_leaf_parquet_stats(
    stats: &Statistics,
    data_type: &DataType,
) -> Option<(ScalarValue, ScalarValue)> {
    match (stats, data_type) {
        (Statistics::Boolean(s), DataType::Boolean) => Some((
            ScalarValue::Boolean(Some(*s.min_opt()?)),
            ScalarValue::Boolean(Some(*s.max_opt()?)),
        )),
        (Statistics::Int32(s), DataType::Int8) => Some((
            ScalarValue::Int8(Some(*s.min_opt()? as i8)),
            ScalarValue::Int8(Some(*s.max_opt()? as i8)),
        )),
        (Statistics::Int32(s), DataType::Int16) => Some((
            ScalarValue::Int16(Some(*s.min_opt()? as i16)),
            ScalarValue::Int16(Some(*s.max_opt()? as i16)),
        )),
        (Statistics::Int32(s), DataType::Int32) => Some((
            ScalarValue::Int32(Some(*s.min_opt()?)),
            ScalarValue::Int32(Some(*s.max_opt()?)),
        )),
        (Statistics::Int64(s), DataType::Int64) => Some((
            ScalarValue::Int64(Some(*s.min_opt()?)),
            ScalarValue::Int64(Some(*s.max_opt()?)),
        )),
        (Statistics::ByteArray(s), DataType::Utf8) => Some((
            ScalarValue::Utf8(Some(
                std::str::from_utf8(s.min_opt()?.data()).ok()?.to_string(),
            )),
            ScalarValue::Utf8(Some(
                std::str::from_utf8(s.max_opt()?.data()).ok()?.to_string(),
            )),
        )),
        (Statistics::ByteArray(s), DataType::Utf8View) => Some((
            ScalarValue::Utf8View(Some(
                std::str::from_utf8(s.min_opt()?.data()).ok()?.to_string(),
            )),
            ScalarValue::Utf8View(Some(
                std::str::from_utf8(s.max_opt()?.data()).ok()?.to_string(),
            )),
        )),
        (Statistics::ByteArray(s), DataType::Binary) => Some((
            ScalarValue::Binary(Some(s.min_opt()?.data().to_vec())),
            ScalarValue::Binary(Some(s.max_opt()?.data().to_vec())),
        )),
        _ => None,
    }
}

fn extract_struct_bounds_from_parquet(
    metadata: &ParquetMetaData,
    schema: &SchemaRef,
    path: &[&str],
    fields: &Fields,
    nullable: bool,
) -> Option<FieldBounds> {
    let mut child_bounds = Vec::with_capacity(fields.len());
    let mut child_path = path.to_vec();
    for field in fields {
        child_path.push(field.name().as_str());
        let bounds = extract_field_bounds_from_parquet(
            metadata,
            schema,
            &child_path,
            field.data_type(),
            field.is_nullable(),
        )?;
        child_path.pop();
        child_bounds.push((field, bounds));
    }

    let struct_type = DataType::Struct(fields.clone());
    let typed_null = ScalarValue::try_from(&struct_type).ok()?;

    if child_bounds.iter().all(|(_, b)| b.all_null) {
        return Some(FieldBounds {
            min: typed_null.clone(),
            max: typed_null,
            all_null: true,
            has_nulls: true,
        });
    }

    let parent_has_nulls = if !nullable {
        false
    } else if child_bounds.iter().any(|(f, _)| !f.is_nullable()) {
        child_bounds
            .iter()
            .any(|(f, b)| !f.is_nullable() && b.has_nulls)
    } else {
        child_bounds.iter().all(|(_, b)| b.has_nulls)
    };

    let max_arrays: Vec<_> = child_bounds
        .iter()
        .map(|(_, b)| b.max.to_array_of_size(1).ok())
        .collect::<Option<Vec<_>>>()?;
    let max_struct = ScalarValue::Struct(Arc::new(
        StructArray::try_new(fields.clone(), max_arrays, None).ok()?,
    ));

    let min_struct = if parent_has_nulls {
        typed_null
    } else {
        let min_arrays: Vec<_> = child_bounds
            .iter()
            .map(|(_, b)| b.min.to_array_of_size(1).ok())
            .collect::<Option<Vec<_>>>()?;
        let min_fields: Vec<Arc<Field>> = fields
            .iter()
            .zip(child_bounds.iter())
            .map(|(f, (_, b))| {
                if b.min.is_null() && !f.is_nullable() {
                    Arc::new(f.as_ref().clone().with_nullable(true))
                } else {
                    Arc::clone(f)
                }
            })
            .collect();
        ScalarValue::Struct(Arc::new(
            StructArray::try_new(min_fields.into(), min_arrays, None).ok()?,
        ))
    };

    Some(FieldBounds {
        min: min_struct,
        max: max_struct,
        all_null: false,
        has_nulls: parent_has_nulls,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compaction::test_utils::{
        TEST_TABLE_SORT_COLS, TestTable, create_delta_table_without_stats,
    };
    use datafusion::arrow::array::{BinaryArray, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};

    #[tokio::test]
    async fn extracts_key_ranges_from_delta_stats_with_nulls() {
        let table = TestTable::in_memory()
            .with_file(&[(None, "alpha", 10), (Some(1), "beta", 20)])
            .with_file(&[(Some(2), "gamma", 30), (Some(3), "delta", 40)])
            .build()
            .await;

        let config =
            SortedCompactionConfig::for_table(&table, TEST_TABLE_SORT_COLS).unwrap();
        let mut files = extract_compaction_files(&table, &config).await.unwrap();
        files.sort_by(|a, b| a.key_range.min().cmp(b.key_range.min()));

        let ranges: Vec<String> = files.iter().map(|f| f.key_range.to_string()).collect();
        assert_eq!(
            ranges,
            vec![
                r#"[(NULL, "alpha", 10)..(1, "beta", 20)]"#,
                r#"[(2, "delta", 30)..(3, "gamma", 40)]"#,
            ]
        );
    }

    #[tokio::test]
    async fn falls_back_to_parquet_footer_when_delta_stats_missing_or_truncated() {
        // Custom schema to specifically exercise Binary + long-prefix Utf8 (> 32 chars).
        let schema = Arc::new(Schema::new(vec![
            Field::new("iri", DataType::Utf8, false),
            Field::new("payload", DataType::Binary, false),
        ]));
        let long_a = "https://example.org/very/long/namespace/prefix/resource_001";
        let long_b = "https://example.org/very/long/namespace/prefix/resource_009";
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![long_a, long_b])),
                Arc::new(BinaryArray::from_vec(vec![b"\x01\x02", b"\x03\x04"])),
            ],
        )
        .unwrap();

        let props = WriterProperties::builder()
            .set_statistics_truncate_length(None)
            .build();
        let (table, file_size) = create_delta_table_without_stats(
            "memory://",
            "part-missing-stats.parquet",
            &batch,
            props,
        )
        .await;

        let config =
            SortedCompactionConfig::for_table(&table, ["iri", "payload"]).unwrap();
        let files = extract_compaction_files(&table, &config).await.unwrap();

        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path, "part-missing-stats.parquet");
        assert_eq!(files[0].size, file_size);
        assert_eq!(
            files[0].key_range.to_string(),
            format!(r#"[({long_a:?}, 0x0102)..({long_b:?}, 0x0304)]"#)
        );
    }

    #[tokio::test]
    async fn errors_when_non_empty_file_has_no_statistics() {
        let batch = TestTable::batch(&[(Some(1), "a", 10), (Some(2), "b", 20)]);
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let (table, _) = create_delta_table_without_stats(
            "memory://",
            "part-no-stats.parquet",
            &batch,
            props,
        )
        .await;

        let config =
            SortedCompactionConfig::for_table(&table, TEST_TABLE_SORT_COLS).unwrap();
        let err = extract_compaction_files(&table, &config).await.unwrap_err();
        assert!(
            err.to_string().contains("part-no-stats.parquet"),
            "unexpected error: {err}"
        );
    }
}
