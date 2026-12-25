use crate::error::DeltaQuadsStorageError;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::config::TableParquetOptions;
use datafusion::execution::SessionState;
use datafusion::parquet::basic::Compression;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::file::statistics::Statistics;
use datafusion::parquet::schema::types::ColumnPath;
use deltalake::DeltaTable;
use deltalake::kernel::Add;
use deltalake::operations::write::writer::{DeltaWriter, WriterConfig};
use deltalake::table::config::TablePropertiesExt;
use object_store::ObjectStore;
use object_store::path::Path;
use rdf_fusion_common::config::RdfFusionSessionConfigExt;
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_storage_parquet::{
    QuadParquetFileWriter, RdfParquetWriterOptions, WrittenQuadFile,
};
use serde_json::{Map, Value, json};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// Creates a [`DeltaWriter`] for appending data with the given `schema` to `table`.
///
/// Use a [`QuadTableWriter`] for quad tables, as the [`DeltaWriter`] cannot store statistics about
/// the quads.
///
/// The Parquet writer properties are derived from the session's `parquet_options` (see
/// [`RdfParquetWriterOptions`]). The writer starts a new file once the table's target file size
/// is reached, while preserving the order of the written batches.
pub(crate) fn create_delta_writer(
    table: &DeltaTable,
    schema: SchemaRef,
    parquet_options: &TableParquetOptions,
    sort_columns: &[&str],
) -> Result<DeltaWriter, DeltaQuadsStorageError> {
    let writer_properties =
        RdfParquetWriterOptions::try_new(parquet_options, &schema, sort_columns)?
            .to_writer_properties()?;

    let table_state = table.snapshot()?;
    let table_properties = table_state.table_config();
    let config = WriterConfig::new(
        schema,
        table_state.metadata().partition_columns().to_vec(),
        Some(writer_properties),
        Some(table_properties.target_file_size()),
        None,
        table_properties.num_indexed_cols(),
        table_properties
            .data_skipping_stats_columns
            .as_ref()
            .map(|c| c.iter().map(|c| c.to_string()).collect()),
    );
    Ok(DeltaWriter::new(table.object_store(), config))
}

/// Returns the part of the file name that contains the compression, like in the [`DeltaWriter`].
fn compression_extension(properties: &WriterProperties) -> &'static str {
    match properties.compression(&ColumnPath::new(vec![])) {
        Compression::UNCOMPRESSED => "",
        Compression::SNAPPY => ".snappy",
        Compression::GZIP(_) => ".gz",
        Compression::LZO => ".lzo",
        Compression::BROTLI(_) => ".br",
        Compression::LZ4 => ".lz4",
        Compression::ZSTD(_) => ".zstd",
        Compression::LZ4_RAW => ".lz4raw",
    }
}

/// The assumed minimum size of an encoded row, which limits how much a file may exceed the target
/// file size.
const MIN_ROW_SIZE: usize = 2;

/// Writes the files of a quad table.
///
/// In contrast to the [`DeltaWriter`], the files contain statistics about their quads (see
/// [`QuadParquetFileWriter`]). Otherwise, it behaves the same: it starts a new file once the
/// table's target file size is reached, and preserves the order of the written batches.
pub(crate) struct QuadTableWriter {
    object_store: Arc<dyn ObjectStore>,
    schema: SchemaRef,
    options: RdfParquetWriterOptions,
    target_file_size: usize,
    id: Uuid,
    current: Option<(Path, QuadParquetFileWriter)>,
    adds: Vec<Add>,
}

impl QuadTableWriter {
    /// Creates a new [`QuadTableWriter`] for appending quads with the given `schema` to `table`.
    pub(crate) fn try_new(
        table: &DeltaTable,
        schema: SchemaRef,
        state: &SessionState,
        sort_columns: &[&str],
    ) -> Result<Self, DeltaQuadsStorageError> {
        let quad_statistics = state
            .config()
            .rdf_fusion_options_or_default()
            .storage
            .parquet
            .quad_statistics;
        let has_quads = [COL_GRAPH, COL_SUBJECT, COL_PREDICATE, COL_OBJECT]
            .iter()
            .all(|name| schema.index_of(name).is_ok());
        let options = RdfParquetWriterOptions::try_new(
            &state.default_table_options().parquet,
            &schema,
            sort_columns,
        )?
        .with_quad_statistics(quad_statistics && has_quads);
        let target_file_size = table.snapshot()?.table_config().target_file_size();
        Ok(Self {
            object_store: table.object_store(),
            schema,
            options,
            target_file_size: u64::from(target_file_size) as usize,
            id: Uuid::new_v4(),
            current: None,
            adds: Vec::new(),
        })
    }

    /// Appends the rows in `batch`.
    pub(crate) async fn write(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(), DeltaQuadsStorageError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let (_, writer) = match &mut self.current {
            Some(current) => current,
            None => {
                let path = Path::from(format!(
                    "part-{:05}-{}-c000{}.parquet",
                    self.adds.len(),
                    self.id,
                    compression_extension(&self.options.to_writer_properties()?)
                ));
                let writer = QuadParquetFileWriter::try_new(
                    Arc::clone(&self.object_store),
                    path.clone(),
                    Arc::clone(&self.schema),
                    &self.options,
                )?
                .with_chunk_rows(self.target_file_size / MIN_ROW_SIZE);
                self.current.insert((path, writer))
            }
        };
        writer.write(batch).await?;
        if writer.size() >= self.target_file_size {
            self.finish_file().await?;
        }
        Ok(())
    }

    async fn finish_file(&mut self) -> Result<(), DeltaQuadsStorageError> {
        if let Some((path, writer)) = self.current.take() {
            let file = Box::pin(writer.finish()).await?;
            self.adds.push(create_add(&path, &file)?);
        }
        Ok(())
    }

    /// Finishes the current file and returns the actions that add the written files to the table.
    pub(crate) async fn close(mut self) -> Result<Vec<Add>, DeltaQuadsStorageError> {
        self.finish_file().await?;
        Ok(self.adds)
    }
}

fn create_add(
    path: &Path,
    file: &WrittenQuadFile,
) -> Result<Add, DeltaQuadsStorageError> {
    let modification_time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| DeltaQuadsStorageError::Other(e.to_string()))?;
    Ok(Add {
        path: path.to_string(),
        size: file.size as i64,
        modification_time: modification_time.as_millis() as i64,
        data_change: true,
        stats: Some(delta_statistics(&file.metadata).to_string()),
        ..Add::default()
    })
}

/// Creates the statistics of the Delta protocol, which are used for data skipping.
fn delta_statistics(metadata: &ParquetMetaData) -> Value {
    let mut min_values = Map::new();
    let mut max_values = Map::new();
    let mut null_count = Map::new();
    for (index, column) in metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .enumerate()
    {
        let path = column.path().parts();
        let bounds = column_bounds(metadata, index);
        insert_nested(&mut null_count, path, bounds.null_count.into());
        if let Some((min, max)) = bounds.min_max {
            insert_nested(&mut min_values, path, min.into_json());
            insert_nested(&mut max_values, path, max.into_json());
        }
    }
    json!({
        "numRecords": metadata.file_metadata().num_rows(),
        "minValues": min_values,
        "maxValues": max_values,
        "nullCount": null_count,
    })
}

/// A lower or upper bound of the values in a column. All bounds of a column have the same variant.
#[derive(Debug, Clone, PartialEq, PartialOrd)]
enum Bound {
    Int(i64),
    String(String),
}

impl Bound {
    fn into_json(self) -> Value {
        match self {
            Bound::Int(value) => value.into(),
            Bound::String(value) => value.into(),
        }
    }
}

struct ColumnBounds {
    null_count: u64,
    /// [`None`] if all values are null or if the bounds are unknown.
    min_max: Option<(Bound, Bound)>,
}

fn column_bounds(metadata: &ParquetMetaData, column: usize) -> ColumnBounds {
    let mut result = ColumnBounds {
        null_count: 0,
        min_max: None,
    };
    let mut is_unknown = false;
    for row_group in metadata.row_groups() {
        let statistics = row_group.column(column).statistics();
        let null_count = statistics.and_then(Statistics::null_count_opt).unwrap_or(0);
        result.null_count += null_count;
        match statistics.and_then(row_group_bounds) {
            Some((min, max)) => {
                result.min_max = Some(match result.min_max.take() {
                    None => (min, max),
                    Some((current_min, current_max)) => (
                        if min < current_min { min } else { current_min },
                        if max > current_max { max } else { current_max },
                    ),
                });
            }
            None => is_unknown |= null_count != row_group.num_rows() as u64,
        }
    }
    if is_unknown {
        result.min_max = None;
    }
    result
}

fn row_group_bounds(statistics: &Statistics) -> Option<(Bound, Bound)> {
    let string =
        |bytes: &[u8]| Some(Bound::String(std::str::from_utf8(bytes).ok()?.to_owned()));
    match statistics {
        Statistics::Int32(s) => Some((
            Bound::Int((*s.min_opt()?).into()),
            Bound::Int((*s.max_opt()?).into()),
        )),
        Statistics::Int64(s) => {
            Some((Bound::Int(*s.min_opt()?), Bound::Int(*s.max_opt()?)))
        }
        Statistics::ByteArray(s) => {
            Some((string(s.min_bytes_opt()?)?, string(s.max_bytes_opt()?)?))
        }
        _ => None,
    }
}

fn insert_nested(object: &mut Map<String, Value>, path: &[String], value: Value) {
    match path {
        [] => {}
        [name] => {
            object.insert(name.clone(), value);
        }
        [name, rest @ ..] => {
            let child = object
                .entry(name.clone())
                .or_insert_with(|| Value::Object(Map::new()));
            if let Value::Object(child) = child {
                insert_nested(child, rest, value);
            }
        }
    }
}
