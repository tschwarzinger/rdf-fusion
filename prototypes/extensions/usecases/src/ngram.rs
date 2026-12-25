//! Use case 9: a trigram index that is embedded in the Parquet files of a quad table.
//!
//! For each row group, the index stores a bitmap of the trigrams of all objects. It is written
//! between the last row group and the footer, and an entry in the metadata of the file contains its
//! position. Readers that do not know the index ignore it.
//!
//! `FILTER(CONTAINS(?o, "text"))` is answered by a scan of the files that skips row groups. The
//! filter stays in the plan, so the index only affects the performance.

use crate::geometry_index::literal;
use crate::index::simple_patterns;
use arrow::array::{ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, SchemaRef};
use async_trait::async_trait;
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Statistics, exec_datafusion_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::arrow::arrow_reader::{ArrowPredicateFn, RowFilter};
use datafusion::parquet::arrow::arrow_reader::{
    ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use datafusion::parquet::file::metadata::KeyValue;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use datafusion::parquet::file::writer::SerializedFileWriter;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::scalar::ScalarValue;
use rdf_fusion_common::DFResult;
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::rules::{BgpReplacement, BgpRule, BgpView, FilterKind};
use rdf_fusion_ext_sdk::scan::{BoundScan, Pushdown, Scan, ScanRequest, ScanSource};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The directory with the Parquet files of one quad table with the string encoding.
pub const DIRECTORY_VARIABLE: &str = "RDF_FUSION_EXT_NGRAM_DIRECTORY";

/// The version is part of the key: a reader ignores indexes in other formats.
const METADATA_KEY: &str = "example.trigram-index.v1";
const BITS: usize = 1 << 16;

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    let Ok(directory) = std::env::var(DIRECTORY_VARIABLE) else {
        return Ok(());
    };
    registrar
        .bgp_rules
        .push(("ngram".to_owned(), Arc::new(NgramRule)));
    let source = NgramSource {
        directory: directory.into(),
    };
    registrar
        .scan_sources
        .push(("ngram".to_owned(), Arc::new(source)));
    Ok(())
}

//
// Index
//

fn trigrams(text: &str) -> impl Iterator<Item = usize> + '_ {
    text.as_bytes().windows(3).map(|gram| {
        let gram = u32::from_be_bytes([0, gram[0], gram[1], gram[2]]);
        (gram.wrapping_mul(0x9E37_79B1) >> 16) as usize % BITS
    })
}

fn build_bitmap(objects: &ArrayRef, bitmap: &mut [u8]) {
    // Escape sequences are the same in the data and the search text (see `NgramScan`).
    for object in objects.as_string::<i32>().iter().flatten() {
        for gram in trigrams(object) {
            bitmap[gram / 8] |= 1 << (gram % 8);
        }
    }
}

fn may_contain(bitmap: &[u8], text: &str) -> bool {
    trigrams(text).all(|gram| bitmap[gram / 8] & (1 << (gram % 8)) != 0)
}

#[derive(Serialize, Deserialize)]
struct IndexLocation {
    offset: u64,
    length: u64,
}

/// Copies `input` and adds the index. The row groups are copied without decoding them.
///
/// The quad storages do not have a hook for this. With a hook, the writer would pass each batch to
/// the extension and append the result before it writes the footer.
pub fn write_index(input: &Path, output: &Path) -> DFResult<()> {
    let file = File::open(input)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file.try_clone()?)?;
    let metadata = Arc::clone(builder.metadata());
    let object = builder.schema().index_of(COL_OBJECT)?;
    let mut index = Vec::new();
    for row_group in 0..metadata.num_row_groups() {
        let builder = ParquetRecordBatchReaderBuilder::try_new(file.try_clone()?)?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), [object]);
        let reader = builder
            .with_row_groups(vec![row_group])
            .with_projection(mask)
            .build()?;
        let mut bitmap = vec![0; BITS / 8];
        for batch in reader {
            build_bitmap(batch?.column(0), &mut bitmap);
        }
        index.extend(bitmap);
    }

    let reader = SerializedFileReader::new(file.try_clone()?)?;
    let file_metadata = metadata.file_metadata();
    let mut entries = file_metadata
        .key_value_metadata()
        .cloned()
        .unwrap_or_default();
    entries.retain(|entry| entry.key != METADATA_KEY);
    let properties = WriterProperties::builder()
        .set_key_value_metadata(Some(entries))
        .build();
    let mut writer = SerializedFileWriter::new(
        File::create(output)?,
        file_metadata.schema_descr().root_schema_ptr(),
        Arc::new(properties),
    )?;
    let page_index = metadata.column_index().zip(metadata.offset_index());
    for (idx, row_group) in metadata.row_groups().iter().enumerate() {
        let mut group = writer.next_row_group()?;
        for (column, chunk) in row_group.columns().iter().enumerate() {
            let result = datafusion::parquet::column::writer::ColumnCloseResult {
                bytes_written: chunk.compressed_size() as u64,
                rows_written: chunk.num_values() as u64,
                metadata: chunk.clone(),
                bloom_filter: None,
                column_index: page_index.map(|(index, _)| index[idx][column].clone()),
                offset_index: page_index.map(|(_, index)| index[idx][column].clone()),
            };
            group.append_column(&file, result)?;
        }
        group.close()?;
    }
    drop(reader);
    let location = IndexLocation {
        offset: writer.bytes_written() as u64,
        length: index.len() as u64,
    };
    writer.write_all(&index)?;
    let location = serde_json::to_string(&location)
        .map_err(|error| exec_datafusion_err!("{error}"))?;
    writer.append_key_value_metadata(KeyValue::new(METADATA_KEY.to_owned(), location));
    writer.close()?;
    Ok(())
}

/// Returns `None` if the file has no usable index.
fn read_index(file: &File) -> DFResult<Option<Vec<u8>>> {
    let reader = SerializedFileReader::new(file.try_clone()?)?;
    let metadata = reader.metadata();
    let entry = metadata
        .file_metadata()
        .key_value_metadata()
        .and_then(|entries| {
            let entry = entries.iter().find(|entry| entry.key == METADATA_KEY)?;
            serde_json::from_str::<IndexLocation>(entry.value.as_ref()?).ok()
        });
    let Some(location) = entry else {
        return Ok(None);
    };
    if location.length as usize != metadata.num_row_groups() * BITS / 8 {
        return Ok(None);
    }
    let mut file = file.try_clone()?;
    let mut index = vec![0; location.length as usize];
    file.seek(SeekFrom::Start(location.offset))?;
    file.read_exact(&mut index)?;
    Ok(Some(index))
}

//
// Rule
//

#[derive(Debug)]
struct NgramRule;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct NgramRequest {
    predicate: String,
    text: String,
    variables: Vec<String>,
}

impl BgpRule for NgramRule {
    fn rewrite(&self, bgp: &BgpView) -> DFResult<Vec<BgpReplacement>> {
        let mut result = Vec::new();
        for pattern in simple_patterns(bgp) {
            if !pattern.subject.starts_with('?') || !pattern.object.starts_with('?') {
                continue;
            }
            let text = bgp.filters.iter().find_map(|filter| {
                let Some(FilterKind::Call(call)) = &filter.kind else {
                    return None;
                };
                let [value, text] = call.args.as_slice() else {
                    return None;
                };
                match (&value.kind, &text.kind) {
                    (Some(FilterKind::Variable(name)), Some(FilterKind::Term(text)))
                        if call.function.eq_ignore_ascii_case("CONTAINS")
                            && *name == pattern.object[1..] =>
                    {
                        literal(text)
                    }
                    _ => None,
                }
            });
            let Some(text) = text else {
                continue;
            };
            // Escaped characters would have to be handled for longer texts.
            if text.len() < 3 || text.contains(['"', '\\', '\n', '\r', '\t']) {
                continue;
            }
            let variables = vec![
                pattern.subject[1..].to_owned(),
                pattern.object[1..].to_owned(),
            ];
            let request = NgramRequest {
                predicate: pattern.predicate.clone(),
                text,
                variables: variables.clone(),
            };
            result.push(BgpReplacement {
                patterns: vec![pattern.idx],
                // The index is only used for pruning, so the host still evaluates the filter.
                filters: Vec::new(),
                source: "ngram".to_owned(),
                payload: serde_json::to_vec(&request).unwrap_or_default(),
                variables,
                required: false,
            });
        }
        Ok(result)
    }
}

//
// Scan
//

#[derive(Debug)]
struct NgramSource {
    directory: PathBuf,
}

#[async_trait]
impl ScanSource for NgramSource {
    async fn plan(&self, request: ScanRequest) -> DFResult<Option<Arc<dyn Scan>>> {
        let ngram: NgramRequest = serde_json::from_slice(&request.payload)
            .map_err(|error| exec_datafusion_err!("{error}"))?;
        let mut files = Vec::new();
        let mut entries = tokio::fs::read_dir(&self.directory).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if path
                .extension()
                .is_some_and(|extension| extension == "parquet")
            {
                files.push(path);
            }
        }
        files.sort();

        let mut scan = NgramScan {
            batch_size: request.batch_size,
            schema: Arc::new(arrow::datatypes::Schema::new(
                ngram
                    .variables
                    .iter()
                    .map(|name| arrow::datatypes::Field::new(name, DataType::Utf8, false))
                    .collect::<Vec<_>>(),
            )),
            files: Vec::new(),
            rows: 0,
            row_groups: 0,
            unindexed_files: 0,
            request: ngram,
        };
        for path in files {
            let file = File::open(&path)?;
            let index = read_index(&file)?;
            let reader = SerializedFileReader::new(file)?;
            let mut selected = Vec::new();
            for (idx, group) in reader.metadata().row_groups().iter().enumerate() {
                scan.row_groups += 1;
                let bitmap = index.as_ref().map(|index| {
                    let size = BITS / 8;
                    &index[idx * size..(idx + 1) * size]
                });
                if bitmap.is_none_or(|bitmap| may_contain(bitmap, &scan.request.text)) {
                    selected.push(idx);
                    scan.rows += group.num_rows() as usize;
                }
            }
            scan.unindexed_files += usize::from(index.is_none());
            scan.files.push((path, selected));
        }
        Ok(Some(Arc::new(scan)))
    }
}

#[derive(Clone, Debug)]
struct NgramScan {
    request: NgramRequest,
    schema: SchemaRef,
    batch_size: usize,
    /// The files with the row groups that may contain the text.
    files: Vec<(PathBuf, Vec<usize>)>,
    rows: usize,
    row_groups: usize,
    unindexed_files: usize,
}

#[async_trait]
impl Scan for NgramScan {
    fn description(&self) -> String {
        let selected = self.files.iter().map(|(_, groups)| groups.len());
        format!(
            "NgramScan: text={:?}, row_groups={}/{}, files_without_index={}",
            self.request.text,
            selected.sum::<usize>(),
            self.row_groups,
            self.unindexed_files
        )
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn statistics(&self) -> DFResult<Statistics> {
        Ok(Statistics {
            num_rows: Precision::Inexact(self.rows / 10),
            total_byte_size: Precision::Inexact(self.rows * 10),
            column_statistics: vec![ColumnStatistics::new_unknown(); 2],
        })
    }

    async fn bind(&self, _: Pushdown) -> DFResult<Arc<dyn BoundScan>> {
        Ok(Arc::new(BoundNgramScan(self.clone())))
    }
}

#[derive(Debug)]
struct BoundNgramScan(NgramScan);

impl BoundScan for BoundNgramScan {
    fn execute(&self, _: usize) -> DFResult<SendableRecordBatchStream> {
        let scan = self.0.clone();
        let schema = Arc::clone(&scan.schema);
        let batches = self
            .0
            .files
            .clone()
            .into_iter()
            .map(move |(path, groups)| read_file(&scan, &path, groups))
            .flat_map(|reader| match reader {
                Ok(reader) => reader,
                Err(error) => Box::new(std::iter::once(Err(error))),
            });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        )))
    }

    fn metrics(&self) -> Vec<(String, u64)> {
        vec![("scanned_rows".to_owned(), self.0.rows as u64)]
    }
}

type Reader = Box<dyn Iterator<Item = DFResult<RecordBatch>> + Send>;

fn read_file(scan: &NgramScan, path: &Path, groups: Vec<usize>) -> DFResult<Reader> {
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
        File::open(path)?,
        ArrowReaderOptions::new(),
    )?;
    let column = |name: &str| builder.schema().index_of(name);
    let descriptor = builder.parquet_schema();
    let filter_mask =
        ProjectionMask::roots(descriptor, [column(COL_GRAPH)?, column(COL_PREDICATE)?]);
    let mask =
        ProjectionMask::roots(descriptor, [column(COL_SUBJECT)?, column(COL_OBJECT)?]);
    let predicate = ScalarValue::Utf8(Some(scan.request.predicate.clone()));
    let filter = ArrowPredicateFn::new(filter_mask, move |batch| {
        let column = |name: &str| {
            batch.column_by_name(name).ok_or_else(|| {
                arrow::error::ArrowError::SchemaError(format!("{name} is missing"))
            })
        };
        let graph = arrow::compute::is_null(column(COL_GRAPH)?)?;
        let predicates = arrow::compute::cast(column(COL_PREDICATE)?, &DataType::Utf8)?;
        let value = predicate
            .to_scalar()
            .map_err(|error| arrow::error::ArrowError::ExternalError(error.into()))?;
        let predicate = arrow::compute::kernels::cmp::eq(&predicates, &value)?;
        arrow::compute::and(&graph, &predicate)
    });
    let schema = Arc::clone(&scan.schema);
    let reader = builder
        .with_row_groups(groups)
        .with_batch_size(scan.batch_size)
        .with_projection(mask)
        .with_row_filter(RowFilter::new(vec![Box::new(filter)]))
        .build()?;
    Ok(Box::new(reader.map(move |batch| {
        let batch = batch?;
        let columns = [COL_SUBJECT, COL_OBJECT]
            .into_iter()
            .map(|name| {
                let column = batch.column_by_name(name).expect("Is projected");
                arrow::compute::cast(column, &DataType::Utf8)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
    })))
}
