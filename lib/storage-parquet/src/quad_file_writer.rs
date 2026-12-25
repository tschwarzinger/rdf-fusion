use crate::RdfParquetWriterOptions;
use crate::quad_statistics::{MAX_QUAD_STATISTICS_SIZE, quad_statistics_entry};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{FieldRef, SchemaRef};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::{Result as DFResult, internal_datafusion_err};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, ArrowWriterOptions,
    compute_leaves,
};
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::writer::SerializedFileWriter;
use object_store::ObjectStore;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use rdf_fusion_extensions::storage::statistics::QuadStatisticsCollector;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tracing::warn;

/// The maximum number of rows that are encoded at once.
const MAX_CHUNK_ROWS: usize = 64 * 1024;

/// Smaller chunks are encoded without spawning tasks.
const MIN_PARALLEL_ROWS: usize = 8 * 1024;

/// Writes quads to a Parquet file, and stores their
/// [`QuadStatistics`](rdf_fusion_extensions::storage::statistics::QuadStatistics) in this file.
///
/// The statistics are only known after the last quad has been written. The writers of DataFusion
/// and Delta Lake expect the entire metadata upfront. Therefore, this writer uses the lower-level
/// API of parquet-rs.
///
/// The rows are encoded in chunks. The columns of a chunk are encoded in parallel, while the
/// caller prepares the next chunk. In contrast to feeding the columns via channels, the
/// [size](Self::size) of the file is deterministic after each write.
pub struct QuadParquetFileWriter {
    output: BufWriter,
    /// Writes into a buffer, which is moved to the `output` after each row group.
    file: SerializedFileWriter<Vec<u8>>,
    column_writer_factory: ArrowRowGroupWriterFactory,
    schema: SchemaRef,
    encoders: Encoders,
    buffer: Vec<RecordBatch>,
    buffered_rows: usize,
    chunk_rows: usize,
    max_row_group_rows: usize,
    /// The rows in the current row group, including the ones in the `buffer`.
    row_group_rows: usize,
    /// The size of the current row group without chunks that are still being encoded.
    row_group_size: usize,
}

/// The state for encoding the current row group.
#[derive(Default)]
struct Encoders {
    /// The writers for each column, or empty if no row group has been started.
    columns: Vec<ColumnEncoder>,
    statistics: Option<QuadStatisticsCollector>,
    /// The tasks that currently hold the state.
    column_tasks: Vec<SpawnedTask<DFResult<ColumnEncoder>>>,
    statistics_task: Option<SpawnedTask<Option<QuadStatisticsCollector>>>,
}

struct ColumnEncoder {
    index: usize,
    field: FieldRef,
    /// The writers of the leaf columns.
    writers: Vec<ArrowColumnWriter>,
}

/// The result of [`QuadParquetFileWriter::finish`].
#[derive(Debug, Clone)]
pub struct WrittenQuadFile {
    /// The metadata of the file.
    pub metadata: ParquetMetaData,
    /// The size of the file in bytes.
    pub size: u64,
}

impl QuadParquetFileWriter {
    /// Creates a new [`QuadParquetFileWriter`] that writes to `path`.
    ///
    /// The `schema` must have the columns of a quad if the `options` request statistics.
    pub fn try_new(
        object_store: Arc<dyn ObjectStore>,
        path: Path,
        schema: SchemaRef,
        options: &RdfParquetWriterOptions,
    ) -> DFResult<Self> {
        let properties = options.to_writer_properties()?;
        let max_row_group_rows = properties
            .max_row_group_row_count()
            .unwrap_or(usize::MAX)
            .max(1);
        let arrow_options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_skip_arrow_metadata(
                options.table_parquet_options().global.skip_arrow_metadata,
            );
        let (file, column_writer_factory) = ArrowWriter::try_new_with_options(
            Vec::new(),
            Arc::clone(&schema),
            arrow_options,
        )?
        .into_serialized_writer()?;

        Ok(Self {
            output: BufWriter::new(object_store, path),
            file,
            column_writer_factory,
            schema,
            encoders: Encoders {
                statistics: options.quad_statistics().then(QuadStatisticsCollector::new),
                ..Encoders::default()
            },
            buffer: Vec::new(),
            buffered_rows: 0,
            chunk_rows: MAX_CHUNK_ROWS,
            max_row_group_rows,
            row_group_rows: 0,
            row_group_size: 0,
        })
    }

    /// Limits the number of rows that are encoded at once. The [size](Self::size) is only updated
    /// after each chunk.
    pub fn with_chunk_rows(mut self, chunk_rows: usize) -> Self {
        self.chunk_rows = chunk_rows.clamp(1, MAX_CHUNK_ROWS);
        self
    }

    /// The estimated size of the file if it were finished now. Up to two chunks of rows are not
    /// included.
    pub fn size(&self) -> usize {
        self.file.bytes_written() + self.row_group_size
    }

    /// An estimate of the buffered bytes.
    pub fn memory_size(&self) -> usize {
        let buffer = self
            .buffer
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum::<usize>();
        buffer + self.row_group_size
    }

    /// Appends the rows of `batch`.
    pub async fn write(&mut self, batch: &RecordBatch) -> DFResult<()> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let length = (batch.num_rows() - offset)
                .min(self.chunk_rows - self.buffered_rows)
                .min(self.max_row_group_rows - self.row_group_rows);
            self.buffer.push(batch.slice(offset, length));
            self.buffered_rows += length;
            self.row_group_rows += length;
            offset += length;

            if self.row_group_rows == self.max_row_group_rows {
                self.finish_row_group().await?;
            } else if self.buffered_rows == self.chunk_rows {
                self.encode_buffer().await?;
            }
        }
        Ok(())
    }

    /// Writes the remaining rows, the statistics, and the footer.
    pub async fn finish(mut self) -> DFResult<WrittenQuadFile> {
        self.finish_row_group().await?;

        if let Some(statistics) = self.encoders.statistics.take() {
            let statistics = statistics.finish();
            if let Some(bytes) = statistics.to_bytes(MAX_QUAD_STATISTICS_SIZE) {
                let offset = self.file.bytes_written() as u64;
                self.file.write_all(&bytes)?;
                self.file
                    .append_key_value_metadata(quad_statistics_entry(offset, &bytes));
            }
        }

        let metadata = self.file.finish()?;
        let size = self.file.bytes_written() as u64;
        self.flush_file_buffer().await?;
        self.output.shutdown().await?;
        Ok(WrittenQuadFile { metadata, size })
    }

    /// Starts encoding the buffered rows after the previous chunk is encoded.
    async fn encode_buffer(&mut self) -> DFResult<()> {
        self.join_encoders().await?;
        if self.buffered_rows == 0 {
            return Ok(());
        }
        if self.encoders.columns.is_empty() {
            self.start_row_group()?;
        }

        let is_parallel = self.buffered_rows >= MIN_PARALLEL_ROWS;
        let batches = Arc::new(std::mem::take(&mut self.buffer));
        self.buffered_rows = 0;

        if !is_parallel {
            for column in &mut self.encoders.columns {
                column.write(&batches)?;
            }
            self.encoders.statistics = self
                .encoders
                .statistics
                .take()
                .and_then(|statistics| update_statistics(statistics, &batches));
            self.update_row_group_size();
            return Ok(());
        }

        for mut column in std::mem::take(&mut self.encoders.columns) {
            let batches = Arc::clone(&batches);
            self.encoders
                .column_tasks
                .push(SpawnedTask::spawn(async move {
                    column.write(&batches)?;
                    Ok(column)
                }));
        }
        if let Some(statistics) = self.encoders.statistics.take() {
            self.encoders.statistics_task = Some(SpawnedTask::spawn(async move {
                update_statistics(statistics, &batches)
            }));
        }
        Ok(())
    }

    /// Waits until the current chunk is encoded.
    async fn join_encoders(&mut self) -> DFResult<()> {
        if self.encoders.column_tasks.is_empty() {
            return Ok(());
        }
        for task in std::mem::take(&mut self.encoders.column_tasks) {
            let column = task.join_unwind().await.map_err(|_| cancelled())??;
            self.encoders.columns.push(column);
        }
        if let Some(task) = self.encoders.statistics_task.take() {
            self.encoders.statistics =
                task.join_unwind().await.map_err(|_| cancelled())?;
        }
        self.update_row_group_size();
        Ok(())
    }

    fn update_row_group_size(&mut self) {
        self.row_group_size = self
            .encoders
            .columns
            .iter()
            .flat_map(|column| &column.writers)
            .map(ArrowColumnWriter::get_estimated_total_bytes)
            .sum();
    }

    fn start_row_group(&mut self) -> DFResult<()> {
        let row_group = self.file.flushed_row_groups().len();
        let mut writers = self
            .column_writer_factory
            .create_column_writers(row_group)?
            .into_iter();
        // The writers are in the order of the leaf columns. Hence, each top-level column has a
        // contiguous range.
        let schema = self.file.schema_descr();
        let mut num_leaves = vec![0; self.schema.fields().len()];
        for leaf in 0..schema.num_columns() {
            num_leaves[schema.get_column_root_idx(leaf)] += 1;
        }
        self.encoders.columns = self
            .schema
            .fields()
            .iter()
            .zip(num_leaves)
            .enumerate()
            .map(|(index, (field, num_leaves))| ColumnEncoder {
                index,
                field: Arc::clone(field),
                writers: writers.by_ref().take(num_leaves).collect(),
            })
            .collect();
        Ok(())
    }

    async fn finish_row_group(&mut self) -> DFResult<()> {
        self.encode_buffer().await?;
        self.join_encoders().await?;
        self.row_group_rows = 0;
        self.row_group_size = 0;
        if self.encoders.columns.is_empty() {
            return Ok(());
        }

        let mut row_group = self.file.next_row_group()?;
        for column in std::mem::take(&mut self.encoders.columns) {
            for chunk in column.finish()? {
                chunk.append_to_row_group(&mut row_group)?;
            }
        }
        row_group.close()?;
        self.flush_file_buffer().await
    }

    async fn flush_file_buffer(&mut self) -> DFResult<()> {
        let buffer = std::mem::take(self.file.inner_mut());
        self.output.put(buffer.into()).await?;
        Ok(())
    }
}

impl ColumnEncoder {
    fn write(&mut self, batches: &[RecordBatch]) -> DFResult<()> {
        for batch in batches {
            let leaves = compute_leaves(&self.field, batch.column(self.index))?;
            for (writer, leaf) in self.writers.iter_mut().zip(&leaves) {
                writer.write(leaf)?;
            }
        }
        Ok(())
    }

    fn finish(self) -> DFResult<Vec<ArrowColumnChunk>> {
        let chunks = self.writers.into_iter().map(ArrowColumnWriter::close);
        Ok(chunks.collect::<Result<_, _>>()?)
    }
}

/// Statistics are optional. Hence, errors do not fail the write.
fn update_statistics(
    mut statistics: QuadStatisticsCollector,
    batches: &[RecordBatch],
) -> Option<QuadStatisticsCollector> {
    for batch in batches {
        if let Err(error) = statistics.update(batch) {
            warn!("Writing a file without quad statistics: {error}");
            return None;
        }
    }
    Some(statistics)
}

fn cancelled() -> datafusion::common::DataFusionError {
    internal_datafusion_err!("Encoding a Parquet column was cancelled.")
}
