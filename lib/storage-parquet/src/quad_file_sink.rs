use crate::{QuadParquetFileWriter, RdfParquetWriterOptions};
use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::{Result as DFResult, internal_datafusion_err};
use datafusion::datasource::physical_plan::{FileSink, FileSinkConfig};
use datafusion::datasource::sink::DataSink;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use object_store::ObjectStore;
use object_store::path::Path;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::Receiver;

/// A [`FileSink`] that splits quads into multiple files with a [`QuadParquetFileWriter`].
///
/// This is the counterpart of DataFusion's `ParquetSink`, which cannot store data that is only
/// known after writing the rows.
pub(crate) struct QuadFileSink {
    config: FileSinkConfig,
    options: RdfParquetWriterOptions,
    written: Mutex<Vec<(Path, ParquetMetaData)>>,
}

impl QuadFileSink {
    pub(crate) fn new(config: FileSinkConfig, options: RdfParquetWriterOptions) -> Self {
        Self {
            config,
            options,
            written: Mutex::new(Vec::new()),
        }
    }

    /// Takes the written files and their metadata, ordered by their path.
    pub(crate) fn take_written(&self) -> Vec<(Path, ParquetMetaData)> {
        let mut written = std::mem::take(&mut *self.written.lock().expect("Poisoned"));
        written.sort_by(|(a, _), (b, _)| a.cmp(b));
        written
    }
}

impl Debug for QuadFileSink {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuadFileSink").finish_non_exhaustive()
    }
}

impl DisplayAs for QuadFileSink {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "QuadFileSink(url={})", self.config.original_url)
    }
}

#[async_trait]
impl FileSink for QuadFileSink {
    fn config(&self) -> &FileSinkConfig {
        &self.config
    }

    async fn spawn_writer_tasks_and_join(
        &self,
        context: &Arc<TaskContext>,
        demux_task: SpawnedTask<DFResult<()>>,
        mut file_stream_rx: DemuxedStreamReceiver,
        object_store: Arc<dyn ObjectStore>,
    ) -> DFResult<u64> {
        let mut tasks = Vec::new();
        while let Some((path, batches)) = file_stream_rx.recv().await {
            let writer = QuadParquetFileWriter::try_new(
                Arc::clone(&object_store),
                path.clone(),
                Arc::clone(self.config.output_schema()),
                &self.options,
            )?;
            let context = Arc::clone(context);
            tasks.push((
                path,
                SpawnedTask::spawn(Box::pin(write_file(writer, batches, context))),
            ));
        }

        let mut num_rows = 0;
        for (path, task) in tasks {
            let metadata = task
                .join_unwind()
                .await
                .map_err(|e| internal_datafusion_err!("Writing {path} failed: {e}"))??;
            num_rows += metadata.file_metadata().num_rows() as u64;
            self.written
                .lock()
                .expect("Poisoned")
                .push((path, metadata));
        }
        demux_task
            .join_unwind()
            .await
            .map_err(|e| internal_datafusion_err!("Splitting the files failed: {e}"))??;
        Ok(num_rows)
    }
}

async fn write_file(
    mut writer: QuadParquetFileWriter,
    mut batches: Receiver<RecordBatch>,
    context: Arc<TaskContext>,
) -> DFResult<ParquetMetaData> {
    let reservation = MemoryConsumer::new("QuadFileSink").register(context.memory_pool());
    while let Some(batch) = batches.recv().await {
        writer.write(&batch).await?;
        reservation.try_resize(writer.memory_size())?;
    }
    Ok(writer.finish().await?.metadata)
}

#[async_trait]
impl DataSink for QuadFileSink {
    fn schema(&self) -> &SchemaRef {
        self.config.output_schema()
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> DFResult<u64> {
        FileSink::write_all(self, data, context).await
    }
}
