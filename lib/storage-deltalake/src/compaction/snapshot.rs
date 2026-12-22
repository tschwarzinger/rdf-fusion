use crate::compaction::config::SortedCompactionConfig;
use crate::compaction::key_range::{KeyRange, KeyTuple};
use crate::error::DeltaQuadsStorageError;
use chrono::DateTime;
use datafusion::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::statistics::Statistics;
use datafusion::scalar::ScalarValue;
use deltalake::DeltaTable;
use deltalake::kernel::Add;
use deltalake::protocol::{ColumnCountStat, Stats};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectMeta, ObjectStore};
use serde_json::Value as JsonValue;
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
}

impl CompactionFile {
    /// Creates a new [`CompactionFile`].
    pub fn new(path: impl Into<String>, size: u64, key_range: KeyRange) -> Self {
        Self {
            path: path.into(),
            size,
            key_range,
        }
    }
}

/// Extracts [`CompactionFile`] entries for all non-empty active `Add` actions in `table`'s
/// current snapshot.
///
/// Empty (0-row) files are skipped. Column `minValues`/`maxValues` for `config.sort_columns()` are
/// first read from the Delta log stats (`Add::get_stats()`). Whenever stats are missing or appear
/// truncated for a sort column, this falls back to reading the Parquet footer metadata via
/// `table.object_store()`. Returns an error if a non-empty file has no extractable statistics for
/// the configured `sort_columns`.
pub async fn extract_compaction_files(
    table: &DeltaTable,
    config: &SortedCompactionConfig,
) -> Result<Vec<CompactionFile>, DeltaQuadsStorageError> {
    let snapshot = table.snapshot()?;
    let schema = snapshot.snapshot().arrow_schema();
    let sort_fields = resolve_sort_fields(&schema, config.sort_columns())?;
    let object_store = table.object_store();

    let active_adds: Vec<Add> = snapshot
        .log_data()
        .into_iter()
        .map(|file| {
            #[allow(deprecated)]
            file.add_action().clone()
        })
        .collect();

    let mut files = Vec::with_capacity(active_adds.len());
    for add in active_adds {
        let size = u64::try_from(add.size).map_err(|_| {
            DeltaQuadsStorageError::Corruption(format!(
                "Negative file size {} for file '{}'",
                add.size, add.path
            ))
        })?;

        let key_range = match extract_key_range_from_add(&add, &sort_fields)? {
            StatsExtraction::Exact(range) => range,
            StatsExtraction::EmptyFile => continue,
            StatsExtraction::NeedsParquetFallback => {
                match extract_key_range_from_parquet(
                    Arc::clone(&object_store),
                    &add,
                    &sort_fields,
                )
                .await?
                {
                    ParquetExtraction::Range(range) => range,
                    ParquetExtraction::EmptyFile => continue,
                    ParquetExtraction::MissingStats => {
                        return Err(DeltaQuadsStorageError::Other(format!(
                            "Cannot extract key range for file '{}' over sort columns {:?}: \
                             missing or unsupported Parquet statistics",
                            add.path,
                            config.sort_columns()
                        )));
                    }
                }
            }
        };

        files.push(CompactionFile {
            path: add.path,
            size,
            key_range,
        });
    }

    Ok(files)
}

#[derive(Debug)]
struct SortField {
    name: String,
    data_type: DataType,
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
            })
        })
        .collect()
}

#[derive(Debug, PartialEq, Eq)]
enum StatsExtraction {
    Exact(KeyRange),
    EmptyFile,
    NeedsParquetFallback,
}

fn extract_key_range_from_add(
    add: &Add,
    sort_fields: &[SortField],
) -> Result<StatsExtraction, DeltaQuadsStorageError> {
    let parsed_stats = match add.get_stats() {
        Ok(Some(stats)) => stats,
        Ok(None) | Err(_) => return Ok(StatsExtraction::NeedsParquetFallback),
    };

    extract_key_range_from_delta_stats(&parsed_stats, sort_fields)
}

fn extract_key_range_from_delta_stats(
    stats: &Stats,
    sort_fields: &[SortField],
) -> Result<StatsExtraction, DeltaQuadsStorageError> {
    if stats.num_records == 0 {
        return Ok(StatsExtraction::EmptyFile);
    }

    let mut min_values = Vec::with_capacity(sort_fields.len());
    let mut max_values = Vec::with_capacity(sort_fields.len());

    for field in sort_fields {
        let null_count = match stats.null_count.get(&field.name) {
            Some(ColumnCountStat::Value(count)) => Some(*count),
            _ => None,
        };

        let typed_null =
            ScalarValue::try_from(&field.data_type).unwrap_or(ScalarValue::Null);

        if null_count == Some(stats.num_records) {
            min_values.push(typed_null.clone());
            max_values.push(typed_null);
            continue;
        }

        let Some(min_stat) = stats.min_values.get(&field.name) else {
            return Ok(StatsExtraction::NeedsParquetFallback);
        };
        let Some(max_stat) = stats.max_values.get(&field.name) else {
            return Ok(StatsExtraction::NeedsParquetFallback);
        };

        let (Some(min_json), Some(max_json)) = (min_stat.as_value(), max_stat.as_value())
        else {
            return Ok(StatsExtraction::NeedsParquetFallback);
        };

        let Some(parsed_min) = parse_json_scalar(min_json, &field.data_type) else {
            return Ok(StatsExtraction::NeedsParquetFallback);
        };
        let Some(parsed_max) = parse_json_scalar(max_json, &field.data_type) else {
            return Ok(StatsExtraction::NeedsParquetFallback);
        };

        if is_possibly_truncated(&parsed_min) || is_possibly_truncated(&parsed_max) {
            return Ok(StatsExtraction::NeedsParquetFallback);
        }

        // With `nulls_first: true`, any present null makes NULL the true minimum.
        let effective_min = match null_count {
            Some(count) if count > 0 => typed_null,
            Some(_) => parsed_min,
            None => return Ok(StatsExtraction::NeedsParquetFallback),
        };

        if effective_min.partial_cmp(&parsed_max) == Some(std::cmp::Ordering::Greater) {
            return Ok(StatsExtraction::NeedsParquetFallback);
        }

        min_values.push(effective_min);
        max_values.push(parsed_max);
    }

    Ok(StatsExtraction::Exact(KeyRange::new(
        KeyTuple::new(min_values),
        KeyTuple::new(max_values),
    )))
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

fn parse_json_scalar(value: &JsonValue, data_type: &DataType) -> Option<ScalarValue> {
    if value.is_null() {
        return ScalarValue::try_from(data_type).ok();
    }

    match data_type {
        DataType::Boolean => Some(ScalarValue::Boolean(Some(value.as_bool()?))),
        DataType::Int8 => {
            Some(ScalarValue::Int8(Some(i8::try_from(value.as_i64()?).ok()?)))
        }
        DataType::Int16 => Some(ScalarValue::Int16(Some(
            i16::try_from(value.as_i64()?).ok()?,
        ))),
        DataType::Int32 => Some(ScalarValue::Int32(Some(
            i32::try_from(value.as_i64()?).ok()?,
        ))),
        DataType::Int64 => Some(ScalarValue::Int64(Some(value.as_i64()?))),
        DataType::UInt8 => Some(ScalarValue::UInt8(Some(
            u8::try_from(value.as_u64()?).ok()?,
        ))),
        DataType::UInt16 => Some(ScalarValue::UInt16(Some(
            u16::try_from(value.as_u64()?).ok()?,
        ))),
        DataType::UInt32 => Some(ScalarValue::UInt32(Some(
            u32::try_from(value.as_u64()?).ok()?,
        ))),
        DataType::UInt64 => Some(ScalarValue::UInt64(Some(value.as_u64()?))),
        DataType::Float32 => Some(ScalarValue::Float32(Some(value.as_f64()? as f32))),
        DataType::Float64 => Some(ScalarValue::Float64(Some(value.as_f64()?))),
        DataType::Utf8 => Some(ScalarValue::Utf8(Some(value.as_str()?.to_string()))),
        DataType::LargeUtf8 => {
            Some(ScalarValue::LargeUtf8(Some(value.as_str()?.to_string())))
        }
        DataType::Utf8View => {
            Some(ScalarValue::Utf8View(Some(value.as_str()?.to_string())))
        }
        // Binary, temporal, decimal, etc.: fall back to Parquet footer to avoid JSON encoding
        // ambiguity.
        _ => None,
    }
}

enum ParquetExtraction {
    Range(KeyRange),
    EmptyFile,
    MissingStats,
}

async fn extract_key_range_from_parquet(
    object_store: Arc<dyn ObjectStore>,
    add: &Add,
    sort_fields: &[SortField],
) -> Result<ParquetExtraction, DeltaQuadsStorageError> {
    let last_modified =
        DateTime::from_timestamp_millis(add.modification_time).unwrap_or_default();
    let meta = ObjectMeta {
        location: ObjectPath::from(add.path.as_str()),
        last_modified,
        size: add.size as u64,
        e_tag: None,
        version: None,
    };

    let metadata = DFParquetMetadata::new(object_store.as_ref(), &meta)
        .fetch_metadata()
        .await?;

    Ok(extract_key_range_from_parquet_metadata(
        metadata.as_ref(),
        sort_fields,
    ))
}

fn extract_key_range_from_parquet_metadata(
    metadata: &ParquetMetaData,
    sort_fields: &[SortField],
) -> ParquetExtraction {
    let total_rows: i64 = metadata.row_groups().iter().map(|rg| rg.num_rows()).sum();
    if total_rows == 0 {
        return ParquetExtraction::EmptyFile;
    }

    let mut min_values = Vec::with_capacity(sort_fields.len());
    let mut max_values = Vec::with_capacity(sort_fields.len());

    for field in sort_fields {
        let mut col_min: Option<ScalarValue> = None;
        let mut col_max: Option<ScalarValue> = None;
        let mut has_nulls = false;

        for rg in metadata.row_groups() {
            if rg.num_rows() == 0 {
                continue;
            }

            let Some(col_chunk) = rg
                .columns()
                .iter()
                .find(|c| c.column_descr().name() == field.name)
            else {
                return ParquetExtraction::MissingStats;
            };
            let Some(stats) = col_chunk.statistics() else {
                return ParquetExtraction::MissingStats;
            };

            let Some(null_count) = stats.null_count_opt() else {
                return ParquetExtraction::MissingStats;
            };
            if null_count > 0 {
                has_nulls = true;
            }
            if null_count as i64 == rg.num_rows() {
                continue;
            }

            let Some((rg_min, rg_max)) =
                parse_parquet_statistics(stats, &field.data_type)
            else {
                return ParquetExtraction::MissingStats;
            };
            col_min = Some(match col_min {
                Some(existing) if existing <= rg_min => existing,
                _ => rg_min,
            });
            col_max = Some(match col_max {
                Some(existing) if existing >= rg_max => existing,
                _ => rg_max,
            });
        }

        let typed_null =
            ScalarValue::try_from(&field.data_type).unwrap_or(ScalarValue::Null);
        let (effective_min, effective_max) = match (col_min, col_max, has_nulls) {
            (Some(_), Some(max), true) => (typed_null, max),
            (Some(min), Some(max), false) => (min, max),
            (None, None, true) => (typed_null.clone(), typed_null),
            _ => return ParquetExtraction::MissingStats,
        };

        min_values.push(effective_min);
        max_values.push(effective_max);
    }

    ParquetExtraction::Range(KeyRange::new(
        KeyTuple::new(min_values),
        KeyTuple::new(max_values),
    ))
}

fn parse_parquet_statistics(
    stats: &Statistics,
    data_type: &DataType,
) -> Option<(ScalarValue, ScalarValue)> {
    match stats {
        Statistics::Boolean(s) => Some((
            ScalarValue::Boolean(Some(*s.min_opt()?)),
            ScalarValue::Boolean(Some(*s.max_opt()?)),
        )),
        Statistics::Int32(s) => {
            let (min, max) = (*s.min_opt()?, *s.max_opt()?);
            match data_type {
                DataType::Int8 => Some((
                    ScalarValue::Int8(Some(min as i8)),
                    ScalarValue::Int8(Some(max as i8)),
                )),
                DataType::Int16 => Some((
                    ScalarValue::Int16(Some(min as i16)),
                    ScalarValue::Int16(Some(max as i16)),
                )),
                DataType::Int32 => {
                    Some((ScalarValue::Int32(Some(min)), ScalarValue::Int32(Some(max))))
                }
                DataType::UInt8 => Some((
                    ScalarValue::UInt8(Some(min as u8)),
                    ScalarValue::UInt8(Some(max as u8)),
                )),
                DataType::UInt16 => Some((
                    ScalarValue::UInt16(Some(min as u16)),
                    ScalarValue::UInt16(Some(max as u16)),
                )),
                DataType::UInt32 => Some((
                    ScalarValue::UInt32(Some(min as u32)),
                    ScalarValue::UInt32(Some(max as u32)),
                )),
                DataType::Date32 => Some((
                    ScalarValue::Date32(Some(min)),
                    ScalarValue::Date32(Some(max)),
                )),
                _ => None,
            }
        }
        Statistics::Int64(s) => {
            let (min, max) = (*s.min_opt()?, *s.max_opt()?);
            match data_type {
                DataType::Int64 => {
                    Some((ScalarValue::Int64(Some(min)), ScalarValue::Int64(Some(max))))
                }
                DataType::UInt64 => Some((
                    ScalarValue::UInt64(Some(min as u64)),
                    ScalarValue::UInt64(Some(max as u64)),
                )),
                DataType::Date64 => Some((
                    ScalarValue::Date64(Some(min)),
                    ScalarValue::Date64(Some(max)),
                )),
                DataType::Timestamp(unit, tz) => Some((
                    timestamp_scalar(*unit, min, tz.clone()),
                    timestamp_scalar(*unit, max, tz.clone()),
                )),
                _ => None,
            }
        }
        Statistics::Float(s) => Some((
            ScalarValue::Float32(Some(*s.min_opt()?)),
            ScalarValue::Float32(Some(*s.max_opt()?)),
        )),
        Statistics::Double(s) => Some((
            ScalarValue::Float64(Some(*s.min_opt()?)),
            ScalarValue::Float64(Some(*s.max_opt()?)),
        )),
        Statistics::ByteArray(s) => {
            let (min_bytes, max_bytes) = (s.min_opt()?.data(), s.max_opt()?.data());
            parse_bytes_scalar(min_bytes, max_bytes, data_type)
        }
        Statistics::FixedLenByteArray(s) => {
            let (min_bytes, max_bytes) = (s.min_opt()?.data(), s.max_opt()?.data());
            parse_bytes_scalar(min_bytes, max_bytes, data_type)
        }
        Statistics::Int96(_) => None,
    }
}

fn parse_bytes_scalar(
    min_bytes: &[u8],
    max_bytes: &[u8],
    data_type: &DataType,
) -> Option<(ScalarValue, ScalarValue)> {
    match data_type {
        DataType::Utf8 => Some((
            ScalarValue::Utf8(Some(std::str::from_utf8(min_bytes).ok()?.to_string())),
            ScalarValue::Utf8(Some(std::str::from_utf8(max_bytes).ok()?.to_string())),
        )),
        DataType::LargeUtf8 => Some((
            ScalarValue::LargeUtf8(Some(
                std::str::from_utf8(min_bytes).ok()?.to_string(),
            )),
            ScalarValue::LargeUtf8(Some(
                std::str::from_utf8(max_bytes).ok()?.to_string(),
            )),
        )),
        DataType::Utf8View => Some((
            ScalarValue::Utf8View(Some(std::str::from_utf8(min_bytes).ok()?.to_string())),
            ScalarValue::Utf8View(Some(std::str::from_utf8(max_bytes).ok()?.to_string())),
        )),
        DataType::Binary => Some((
            ScalarValue::Binary(Some(min_bytes.to_vec())),
            ScalarValue::Binary(Some(max_bytes.to_vec())),
        )),
        DataType::LargeBinary => Some((
            ScalarValue::LargeBinary(Some(min_bytes.to_vec())),
            ScalarValue::LargeBinary(Some(max_bytes.to_vec())),
        )),
        DataType::BinaryView => Some((
            ScalarValue::BinaryView(Some(min_bytes.to_vec())),
            ScalarValue::BinaryView(Some(max_bytes.to_vec())),
        )),
        DataType::FixedSizeBinary(len) => Some((
            ScalarValue::FixedSizeBinary(*len, Some(min_bytes.to_vec())),
            ScalarValue::FixedSizeBinary(*len, Some(max_bytes.to_vec())),
        )),
        _ => None,
    }
}

fn timestamp_scalar(unit: TimeUnit, value: i64, tz: Option<Arc<str>>) -> ScalarValue {
    match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(value), tz),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(value), tz),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(value), tz),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(value), tz),
    }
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
