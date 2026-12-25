//! Shared parts of the index tables: versions, conversion of terms, and scans of in-memory tables.

use arrow::array::{Array, ArrayRef, RecordBatch};
use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::row::{OwnedRow, RowConverter, SortField};
use async_trait::async_trait;
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Statistics, exec_datafusion_err, exec_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::scalar::ScalarValue;
use futures::TryStreamExt;
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_common::{ActiveGraph, DFResult, QuadPattern, Term};
use rdf_fusion_encoding::plain_term::{PLAIN_TERM_ENCODING, PlainTermArray};
use rdf_fusion_encoding::string::STRING_ENCODING;
use rdf_fusion_encoding::{
    EncodingArray, EncodingDatum, QuadStorageEncoding, TermEncoding,
};
use rdf_fusion_ext_sdk::filter::{ColumnFilter, ColumnFilters, FilterSupport};
use rdf_fusion_ext_sdk::index::IndexMaintainer;
use rdf_fusion_ext_sdk::rules::BgpView;
use rdf_fusion_ext_sdk::scan::{BoundScan, Pushdown, Scan, ScanRequest, ScanSource};
use std::fmt::{Debug, Formatter};
use std::str::FromStr;
use std::sync::{Arc, RwLock};

/// Converts terms to comparable rows and between encodings.
#[derive(Clone, Debug)]
pub struct Terms {
    pub encoding: QuadStorageEncoding,
    converter: Arc<RowConverter>,
}

/// The quads of the default graph as rows.
pub struct Triples {
    pub subjects: Vec<OwnedRow>,
    pub predicates: Vec<OwnedRow>,
    pub objects: Vec<OwnedRow>,
}

impl Terms {
    pub fn try_new(encoding: QuadStorageEncoding) -> DFResult<Self> {
        let converter =
            RowConverter::new(vec![SortField::new(encoding.term_type().clone())])?;
        Ok(Self {
            encoding,
            converter: Arc::new(converter),
        })
    }

    /// Converts terms in any encoding to the encoding of the storage.
    pub async fn to_storage(&self, array: &ArrayRef) -> DFResult<ArrayRef> {
        if array.data_type() == self.encoding.term_type() {
            return Ok(Arc::clone(array));
        }
        let plain = match array.data_type() == STRING_ENCODING.data_type() {
            true => STRING_ENCODING
                .try_new_array(Arc::clone(array))?
                .as_plain_term_array()?,
            false => PLAIN_TERM_ENCODING.try_new_array(Arc::clone(array))?,
        };
        match &self.encoding {
            QuadStorageEncoding::PlainTerm => Ok(plain.into_array_ref()),
            QuadStorageEncoding::String => {
                let datum = EncodingDatum::Array(plain);
                let array =
                    rdf_fusion_encoding::compute::with_string_encoding_from_plain_term(
                        &datum,
                    )?;
                Ok(array.into_array_ref())
            }
            QuadStorageEncoding::ObjectId(encoding) => {
                let null = self.encoding.create_null_scalar()?;
                let mut ids = Vec::with_capacity(array.len());
                for row in 0..array.len() {
                    if array.is_null(row) {
                        ids.push(null.clone());
                        continue;
                    }
                    let term = plain.try_as_scalar(row)?;
                    let id = encoding.mapping().try_get_object_id(&term).await?;
                    ids.push(id.unwrap_or_else(|| null.clone()));
                }
                if ids.is_empty() {
                    return Ok(arrow::array::new_empty_array(self.encoding.term_type()));
                }
                ScalarValue::iter_to_array(ids)
            }
        }
    }

    pub async fn to_plain(&self, array: &ArrayRef) -> DFResult<PlainTermArray> {
        Ok(match &self.encoding {
            QuadStorageEncoding::PlainTerm => {
                PLAIN_TERM_ENCODING.try_new_array(Arc::clone(array))?
            }
            QuadStorageEncoding::String => STRING_ENCODING
                .try_new_array(Arc::clone(array))?
                .as_plain_term_array()?,
            QuadStorageEncoding::ObjectId(encoding) => {
                encoding.mapping().decode_array(array).await?
            }
        })
    }

    pub fn rows(&self, array: &ArrayRef) -> DFResult<Vec<OwnedRow>> {
        let rows = self.converter.convert_columns(&[Arc::clone(array)])?;
        Ok(rows.iter().map(|row| row.owned()).collect())
    }

    pub fn to_array<'a>(
        &self,
        rows: impl IntoIterator<Item = &'a OwnedRow>,
    ) -> DFResult<ArrayRef> {
        let rows = rows.into_iter().map(OwnedRow::row);
        Ok(self.converter.convert_rows(rows)?.remove(0))
    }

    /// Returns `None` if the storage does not contain the term.
    pub async fn constant(&self, term: &str) -> DFResult<Option<OwnedRow>> {
        let term = Term::from_str(term)
            .map_err(|error| exec_datafusion_err!("Invalid term {term}: {error}"))?;
        let Some(value) = self.encoding.try_encode_term(term.as_ref()).await? else {
            return Ok(None);
        };
        Ok(Some(self.rows(&value.to_array()?)?.remove(0)))
    }

    /// Reads all triples of the default graph.
    pub async fn read(&self, quads: SendableRecordBatchStream) -> DFResult<Vec<Triples>> {
        let batches = quads.try_collect::<Vec<_>>().await?;
        let mut result = Vec::with_capacity(batches.len());
        for batch in batches {
            let column = |name: &str| {
                batch
                    .column_by_name(name)
                    .ok_or_else(|| exec_datafusion_err!("The column {name} is missing"))
            };
            let mask = arrow::compute::is_null(column(COL_GRAPH)?)?;
            let read = async |name: &str| {
                let array = arrow::compute::filter(column(name)?, &mask)?;
                self.rows(&self.to_storage(&array).await?)
            };
            result.push(Triples {
                subjects: read(COL_SUBJECT).await?,
                predicates: read(COL_PREDICATE).await?,
                objects: read(COL_OBJECT).await?,
            });
        }
        Ok(result)
    }

    pub fn schema<'a>(&self, names: impl IntoIterator<Item = &'a String>) -> SchemaRef {
        let data_type = self.encoding.term_type();
        let fields = names
            .into_iter()
            .map(|name| Field::new(name, data_type.clone(), false))
            .collect::<Vec<_>>();
        Arc::new(Schema::new(fields))
    }
}

/// An immutable version of an index. The methods get all state via their arguments.
#[async_trait]
pub trait Table: Sized + Send + Sync + 'static {
    const NAME: &'static str;

    async fn build(terms: &Terms, config: &str, quads: Vec<Triples>) -> DFResult<Self>;

    /// Returns `None` if the table has to be rebuilt.
    async fn update(
        &self,
        terms: &Terms,
        config: &str,
        removed: Vec<Triples>,
        inserted: Vec<Triples>,
    ) -> DFResult<Option<Self>>;

    async fn scan(self: Arc<Self>, terms: &Terms, payload: &[u8]) -> DFResult<TableScan>;
}

/// Keeps the two latest versions of a table, such that queries on the previous snapshot can finish
/// their planning while the index is updated.
pub struct Versions<T> {
    pub terms: Terms,
    pub config: String,
    versions: RwLock<Vec<(u64, Arc<T>)>>,
}

impl<T: Table> Debug for Versions<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}({})", T::NAME, self.config)
    }
}

impl<T: Table> Versions<T> {
    pub fn try_new(encoding: QuadStorageEncoding, config: &str) -> DFResult<Self> {
        Ok(Self {
            terms: Terms::try_new(encoding)?,
            config: config.to_owned(),
            versions: RwLock::new(Vec::new()),
        })
    }

    fn latest(&self) -> Option<(u64, Arc<T>)> {
        self.versions.read().expect("Not poisoned").last().cloned()
    }

    fn publish(&self, version: u64, table: T) {
        let mut versions = self.versions.write().expect("Not poisoned");
        versions.push((version, Arc::new(table)));
        if versions.len() > 2 {
            versions.remove(0);
        }
    }
}

#[async_trait]
impl<T: Table> IndexMaintainer for Versions<T> {
    fn version(&self) -> Option<u64> {
        self.latest().map(|(version, _)| version)
    }

    async fn apply(
        &self,
        version: u64,
        removed: SendableRecordBatchStream,
        inserted: SendableRecordBatchStream,
    ) -> DFResult<bool> {
        let Some((_, table)) = self.latest() else {
            return Ok(false);
        };
        let removed = self.terms.read(removed).await?;
        let inserted = self.terms.read(inserted).await?;
        let table = table
            .update(&self.terms, &self.config, removed, inserted)
            .await?;
        let Some(table) = table else {
            return Ok(false);
        };
        self.publish(version, table);
        Ok(true)
    }

    async fn rebuild(
        &self,
        version: u64,
        quads: SendableRecordBatchStream,
    ) -> DFResult<()> {
        let quads = self.terms.read(quads).await?;
        let table = T::build(&self.terms, &self.config, quads).await?;
        self.publish(version, table);
        Ok(())
    }
}

#[async_trait]
impl<T: Table> ScanSource for Versions<T> {
    async fn plan(&self, request: ScanRequest) -> DFResult<Option<Arc<dyn Scan>>> {
        // Only a table of exactly the queried version returns correct results.
        let table = {
            let versions = self.versions.read().expect("Not poisoned");
            versions
                .iter()
                .find(|(version, _)| Some(*version) == request.snapshot_version)
                .map(|(_, table)| Arc::clone(table))
        };
        let Some(table) = table else {
            return Ok(None);
        };
        let mut scan = table.scan(&self.terms, &request.payload).await?;
        scan.batch_size = request.batch_size;
        Ok(Some(Arc::new(scan)))
    }
}

type Batches = Box<dyn Iterator<Item = DFResult<RecordBatch>> + Send>;
type Run = Arc<dyn Fn(usize, Option<ArrayRef>) -> DFResult<Batches> + Send + Sync>;

/// A scan of a table in memory.
#[derive(Clone)]
pub struct TableScan {
    pub description: String,
    pub schema: SchemaRef,
    pub rows: usize,
    pub batch_size: usize,
    /// The column for which the scan can look up the values of an IN list.
    pub lookup_column: Option<usize>,
    /// Gets the batch size and the values of the lookup column.
    pub run: Run,
}

impl Debug for TableScan {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.description)
    }
}

#[async_trait]
impl Scan for TableScan {
    fn description(&self) -> String {
        self.description.clone()
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn statistics(&self) -> DFResult<Statistics> {
        let columns = self.schema.fields().len();
        Ok(Statistics {
            num_rows: Precision::Inexact(self.rows),
            total_byte_size: Precision::Inexact(self.rows * columns * 64),
            column_statistics: vec![ColumnStatistics::new_unknown(); columns],
        })
    }

    fn filter_support(&self, _: &Arc<dyn PhysicalExpr>) -> FilterSupport {
        FilterSupport::Pruning
    }

    async fn bind(&self, pushdown: Pushdown) -> DFResult<Arc<dyn BoundScan>> {
        let mut values = None;
        for filter in &pushdown.filters {
            for condition in ColumnFilters::from_expr(&filter.expr)?.conditions {
                if let ColumnFilter::In {
                    columns,
                    values: list,
                } = condition
                    && let [column] = columns.as_slice()
                    && Some(*column) == self.lookup_column
                {
                    values = Some(Arc::clone(list.column(0)));
                }
            }
        }
        Ok(Arc::new(BoundTableScan {
            scan: self.clone(),
            values,
        }))
    }
}

#[derive(Debug)]
struct BoundTableScan {
    scan: TableScan,
    values: Option<ArrayRef>,
}

impl BoundScan for BoundTableScan {
    fn execute(&self, _: usize) -> DFResult<SendableRecordBatchStream> {
        let batches = (self.scan.run)(self.scan.batch_size, self.values.clone())?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.scan.schema),
            futures::stream::iter(batches),
        )))
    }

    fn metrics(&self) -> Vec<(String, u64)> {
        let values = self.values.as_ref().map_or(0, |values| values.len());
        vec![("lookup_values".to_owned(), values as u64)]
    }
}

/// Splits `len` rows into batches.
pub fn batches(
    len: usize,
    batch_size: usize,
    create: impl Fn(std::ops::Range<usize>) -> DFResult<RecordBatch> + Send + 'static,
) -> Batches {
    let batch_size = batch_size.max(1);
    let ranges = (0..len.div_ceil(batch_size))
        .map(move |batch| batch * batch_size..((batch + 1) * batch_size).min(len));
    Box::new(ranges.map(create))
}

/// A quad pattern that only refers to the default graph and has a constant predicate.
#[derive(Clone, Debug)]
pub struct SimplePattern {
    pub idx: u32,
    /// Variables start with a question mark.
    pub subject: String,
    pub predicate: String,
    pub object: String,
}

/// The patterns that an index on the default graph can answer.
pub fn simple_patterns(bgp: &BgpView) -> Vec<SimplePattern> {
    let is_constant = |term: &str| !term.starts_with('?') && !term.starts_with("_:");
    bgp.patterns
        .iter()
        .enumerate()
        .filter_map(|(idx, pattern)| {
            let message = pattern.pattern.as_ref()?;
            let pattern = QuadPattern::try_from(message).ok()?;
            let is_simple = matches!(pattern.active_graph, ActiveGraph::DefaultGraph)
                && pattern.graph_variable.is_none()
                && is_constant(&message.predicate)
                && message.subject != message.object
                && !message.subject.starts_with("_:")
                && !message.object.starts_with("_:");
            is_simple.then(|| SimplePattern {
                idx: idx as u32,
                subject: message.subject.clone(),
                predicate: message.predicate.clone(),
                object: message.object.clone(),
            })
        })
        .collect()
}

pub fn literal_values(terms: &PlainTermArray) -> DFResult<Vec<Option<String>>> {
    let parts = terms.as_parts();
    if parts.struct_array.columns().is_empty() {
        return exec_err!("Invalid terms");
    }
    let nulls = parts.struct_array.nulls();
    Ok(parts
        .value
        .iter()
        .enumerate()
        .map(|(row, value)| {
            value
                .filter(|_| nulls.is_none_or(|nulls| nulls.is_valid(row)))
                .map(str::to_owned)
        })
        .collect())
}
