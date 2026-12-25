//! Use case 8: a read-only store with a dictionary, similar to HDT.
//!
//! A file contains the sorted terms, whose positions are the object ids, and the sorted triples. The
//! store keeps three orders of the triples in memory and chooses one of them once the filters of a
//! query are known.

use arrow::array::{
    Array, ArrayRef, AsArray, Int32Array, RecordBatch, RecordBatchOptions, UInt32Array,
};
use arrow::compute::take;
use arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Statistics, exec_datafusion_err, exec_err};
use datafusion::execution::{SendableRecordBatchStream, SessionState};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use datafusion::scalar::ScalarValue;
use rdf_fusion_common::{
    ActiveGraph, BlankNodeMatchingMode, DFResult, GraphName, QuadPattern, StorageError,
    Term, TermPattern,
};
use rdf_fusion_encoding::object_id::{
    ObjectIdDataType, ObjectIdDictionary, ObjectIdDictionaryError, ObjectIdEncoding,
};
use rdf_fusion_encoding::plain_term::{
    PLAIN_TERM_ENCODING, PlainTermArray, PlainTermArrayElementBuilder, PlainTermScalar,
};
use rdf_fusion_encoding::typed_family::{TypedFamilyArray, TypedFamilyEncodingRef};
use rdf_fusion_encoding::{EncodingArray, QuadStorageEncoding, TermEncoding};
use rdf_fusion_ext_sdk::context::{Environment, HostServices};
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::filter::{ColumnFilter, ColumnFilters, FilterSupport};
use rdf_fusion_ext_sdk::object::storage_error;
use rdf_fusion_ext_sdk::scan::{BoundScan, Pushdown, Scan, SortKey};
use rdf_fusion_ext_sdk::scan_exec::{ExtensionScanExec, ScanOptions};
use rdf_fusion_ext_sdk::storage::StorageFactory;
use rdf_fusion_extensions::storage::{
    QuadStorage, QuadStorageSnapshot, QuadStorageTransaction,
};
use std::fmt::{Debug, Formatter, Write as _};
use std::io::Write;
use std::ops::Range;
use std::str::FromStr;
use std::sync::Arc;

const HEADER: &str = "HDT-LITE 1";

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    registrar
        .storages
        .push(("hdt-lite".to_owned(), Arc::new(HdtFactory)));
    Ok(())
}

/// Writes the triples to a file. The terms use the syntax of N-Triples.
pub fn write_file(
    path: &std::path::Path,
    triples: impl IntoIterator<Item = [String; 3]>,
) -> std::io::Result<()> {
    let triples = triples.into_iter().collect::<Vec<_>>();
    let mut terms = triples.iter().flatten().collect::<Vec<_>>();
    terms.sort_unstable();
    terms.dedup();
    let id = |term: &String| terms.binary_search(&term).unwrap_or_default() as u32;
    let mut ids = triples
        .iter()
        .map(|[s, p, o]| [id(s), id(p), id(o)])
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids.dedup();

    let mut file = std::io::BufWriter::new(std::fs::File::create(path)?);
    writeln!(file, "{HEADER} {} {}", terms.len(), ids.len())?;
    for term in terms {
        writeln!(file, "{term}")?;
    }
    for id in ids.iter().flatten() {
        file.write_all(&id.to_le_bytes())?;
    }
    file.flush()
}

struct HdtFactory;

#[async_trait]
impl StorageFactory for HdtFactory {
    async fn create(&self, _: Environment, url: &str) -> DFResult<Arc<dyn QuadStorage>> {
        let path = url.strip_prefix("file://").unwrap_or(url);
        let content = tokio::fs::read(path)
            .await
            .map_err(|error| exec_datafusion_err!("Cannot read {path}: {error}"))?;
        let data = parse(&content).ok_or_else(|| {
            exec_datafusion_err!("{path} is not a valid {HEADER} file")
        })??;
        let data = Arc::new(data);
        let dictionary = Arc::new(Dictionary(Arc::clone(&data)));
        let encoding = Arc::new(ObjectIdEncoding::new(dictionary));
        Ok(Arc::new(HdtStorage {
            data,
            encoding: QuadStorageEncoding::ObjectId(encoding),
        }))
    }
}

struct Data {
    terms: Vec<String>,
    plain_terms: ArrayRef,
    /// The triples in the orders of [`ORDERS`].
    orders: [Vec<[i32; 3]>; 3],
}

/// The positions (subject, predicate, object) in each order.
const ORDERS: [[usize; 3]; 3] = [[0, 1, 2], [1, 2, 0], [2, 0, 1]];

fn parse(content: &[u8]) -> Option<DFResult<Data>> {
    let mut rest = content;
    let mut line = || {
        let end = rest.iter().position(|byte| *byte == b'\n')?;
        let line = std::str::from_utf8(&rest[..end]).ok()?;
        rest = &rest[end + 1..];
        Some(line)
    };
    let mut counts = line()?.strip_prefix(HEADER)?.split_whitespace();
    let num_terms: usize = counts.next()?.parse().ok()?;
    let num_triples: usize = counts.next()?.parse().ok()?;
    let terms = (0..num_terms)
        .map(|_| line().map(str::to_owned))
        .collect::<Option<Vec<_>>>()?;
    if rest.len() != num_triples * 12 {
        return None;
    }
    let ids = rest
        .as_chunks::<4>()
        .0
        .iter()
        .map(|bytes| i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
        .collect::<Vec<_>>();
    if ids.iter().any(|id| *id < 0 || *id as usize >= num_terms) {
        return None;
    }

    let mut builder = PlainTermArrayElementBuilder::with_capacity(num_terms);
    for term in &terms {
        match Term::from_str(term) {
            Ok(term) => builder.append_term(term.as_ref()),
            Err(error) => return Some(exec_err!("Invalid term {term}: {error}")),
        }
    }
    let orders = ORDERS.map(|order| {
        let mut triples = ids
            .as_chunks::<3>()
            .0
            .iter()
            .map(|triple| order.map(|position| triple[position]))
            .collect::<Vec<_>>();
        triples.sort_unstable();
        triples
    });
    Some(Ok(Data {
        terms,
        plain_terms: builder.finish().into_array_ref(),
        orders,
    }))
}

impl Data {
    fn id(&self, term: &str) -> Option<i32> {
        let term = |other: &String| other.as_str().cmp(term);
        self.terms.binary_search_by(term).ok().map(|id| id as i32)
    }

    /// The rows of the order that start with `prefix`.
    fn range(&self, order: usize, prefix: &[i32]) -> Range<usize> {
        let triples = &self.orders[order];
        let start = triples.partition_point(|triple| &triple[..prefix.len()] < prefix);
        let end = triples.partition_point(|triple| &triple[..prefix.len()] <= prefix);
        start..end
    }
}

#[derive(Clone)]
struct Dictionary(Arc<Data>);

impl Debug for Dictionary {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Dictionary({} terms)", self.0.terms.len())
    }
}

#[async_trait]
impl ObjectIdDictionary for Dictionary {
    fn object_id_data_type(&self) -> ObjectIdDataType {
        ObjectIdDataType::Int32
    }

    async fn try_get_object_id(
        &self,
        term: &PlainTermScalar,
    ) -> Result<Option<ScalarValue>, ObjectIdDictionaryError> {
        let Ok(term) = term.as_term() else {
            return Ok(None);
        };
        let id = self.0.id(&term.to_string());
        Ok(id.map(|id| ScalarValue::Int32(Some(id))))
    }

    async fn decode_array(
        &self,
        array: &ArrayRef,
    ) -> Result<PlainTermArray, ObjectIdDictionaryError> {
        let ids = array.as_primitive::<Int32Type>();
        let indices = UInt32Array::from_iter(ids.iter().map(|id| id.map(|id| id as u32)));
        let terms = take(&self.0.plain_terms, &indices, None)?;
        Ok(PLAIN_TERM_ENCODING.try_new_array(terms)?)
    }

    async fn decode_array_to_typed_family(
        &self,
        encoding: &TypedFamilyEncodingRef,
        array: &ArrayRef,
    ) -> Result<TypedFamilyArray, ObjectIdDictionaryError> {
        let terms = self.decode_array(array).await?;
        Ok(encoding.cast_from_plain_term_array(&terms)?)
    }
}

#[derive(Clone)]
struct HdtStorage {
    data: Arc<Data>,
    encoding: QuadStorageEncoding,
}

fn read_only() -> StorageError {
    storage_error(exec_datafusion_err!("The storage is read-only"))
}

#[async_trait]
impl QuadStorage for HdtStorage {
    fn encoding(&self) -> QuadStorageEncoding {
        self.encoding.clone()
    }

    fn object_id_mapping(&self) -> Option<Arc<dyn ObjectIdDictionary>> {
        let encoding = self.encoding.object_id_encoding()?;
        Some(Arc::clone(encoding.mapping()))
    }

    async fn snapshot(&self) -> Result<Arc<dyn QuadStorageSnapshot>, StorageError> {
        // The data never changes.
        Ok(Arc::new(self.clone()))
    }

    async fn begin_transaction(
        &self,
        _: &SessionState,
    ) -> Result<Box<dyn QuadStorageTransaction>, StorageError> {
        Err(read_only())
    }

    async fn optimize(&self, _: &SessionState) -> Result<(), StorageError> {
        Err(read_only())
    }

    async fn validate(&self, _: &SessionState) -> Result<(), StorageError> {
        Ok(())
    }
}

#[async_trait]
impl QuadStorageSnapshot for HdtStorage {
    async fn scan_quad_pattern(
        &self,
        pattern: &QuadPattern,
        projection: Option<Vec<usize>>,
        _: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>, StorageError> {
        let scan = HdtScan::new(Arc::clone(&self.data), pattern, projection);
        let exec = ExtensionScanExec::new(Arc::new(scan), ScanOptions::default());
        Ok(Arc::new(exec))
    }

    async fn named_graphs(
        &self,
        _: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>, StorageError> {
        let field = Field::new("graph", DataType::Int32, true);
        let schema = Arc::new(Schema::new(vec![field]));
        Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
            schema,
        )))
    }

    async fn len(&self, _: &SessionState) -> Result<usize, StorageError> {
        Ok(self.data.orders[0].len())
    }
}

/// The value of an output column.
#[derive(Clone, Copy, Debug)]
enum Output {
    /// The default graph.
    Null,
    Position(usize),
}

#[derive(Clone)]
struct HdtScan {
    data: Arc<Data>,
    /// The ids of the subject, the predicate, and the object. `None` for variables.
    constants: [Option<i32>; 3],
    /// Positions with the same variable.
    equal: Vec<(usize, usize)>,
    outputs: Vec<Output>,
    schema: SchemaRef,
    /// The pattern contains an unknown term or another graph.
    is_empty: bool,
    description: String,
}

impl Debug for HdtScan {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.description)
    }
}

impl HdtScan {
    fn new(
        data: Arc<Data>,
        pattern: &QuadPattern,
        projection: Option<Vec<usize>>,
    ) -> Self {
        let mut is_empty = match &pattern.active_graph {
            ActiveGraph::DefaultGraph | ActiveGraph::AllGraphs => false,
            ActiveGraph::Union(graphs) => !graphs.contains(&GraphName::DefaultGraph),
            ActiveGraph::AnyNamedGraph => true,
        };
        let mut names: Vec<(String, Output)> = Vec::new();
        if let Some(variable) = &pattern.graph_variable {
            names.push((variable.as_str().to_owned(), Output::Null));
        }
        let mut constants = [None; 3];
        let mut equal = Vec::new();
        let triple = &pattern.triple_pattern;
        let terms = [
            triple.subject.clone(),
            triple.predicate.clone().into(),
            triple.object.clone(),
        ];
        for (position, term) in terms.iter().enumerate() {
            let name = match term {
                TermPattern::Variable(variable) => variable.as_str().to_owned(),
                TermPattern::BlankNode(node)
                    if pattern.blank_node_mode == BlankNodeMatchingMode::Variable =>
                {
                    node.as_ref().to_string()
                }
                term => {
                    constants[position] = data.id(&term.to_string());
                    is_empty |= constants[position].is_none();
                    continue;
                }
            };
            match names.iter().find(|(other, _)| *other == name) {
                None => names.push((name, Output::Position(position))),
                Some((_, Output::Position(other))) => equal.push((*other, position)),
                // A term is never equal to the default graph.
                Some((_, Output::Null)) => is_empty = true,
            }
        }
        if let Some(projection) = projection {
            names = projection.iter().map(|idx| names[*idx].clone()).collect();
        }
        let fields = names
            .iter()
            .map(|(name, output)| {
                Field::new(name, DataType::Int32, matches!(output, Output::Null))
            })
            .collect::<Vec<_>>();
        Self {
            data,
            constants,
            equal,
            outputs: names.into_iter().map(|(_, output)| output).collect(),
            schema: Arc::new(Schema::new(fields)),
            is_empty,
            description: format!("HdtScan: {triple}"),
        }
    }

    /// The constants at the start of the order.
    fn prefix(&self, order: usize) -> Vec<i32> {
        ORDERS[order]
            .iter()
            .map_while(|position| self.constants[*position])
            .collect()
    }

    /// The order with the most constants at its start.
    fn best_order(&self) -> usize {
        let len = |order: &usize| self.prefix(*order).len();
        // `rev` prefers the first order.
        (0..ORDERS.len()).rev().max_by_key(len).unwrap_or(0)
    }

    fn rows(&self) -> usize {
        if self.is_empty {
            return 0;
        }
        let order = self.best_order();
        self.data.range(order, &self.prefix(order)).len()
    }

    /// The order whose rows are sorted by `keys`.
    fn sorted_order(&self, keys: &[SortKey]) -> Option<usize> {
        if keys.iter().any(|key| key.descending) {
            return None;
        }
        let positions = keys
            .iter()
            .map(|key| match self.outputs.get(key.column as usize)? {
                Output::Position(position) => Some(*position),
                Output::Null => None,
            })
            .collect::<Option<Vec<_>>>()?;
        (0..ORDERS.len()).find(|order| {
            let prefix = self.prefix(*order).len();
            ORDERS[*order][prefix..].starts_with(&positions)
        })
    }
}

#[async_trait]
impl Scan for HdtScan {
    fn description(&self) -> String {
        self.description.clone()
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn statistics(&self) -> DFResult<Statistics> {
        let rows = self.rows();
        let columns = self.schema.fields().len();
        let num_rows = match self.equal.is_empty() {
            true => Precision::Exact(rows),
            false => Precision::Inexact(rows),
        };
        Ok(Statistics {
            num_rows,
            total_byte_size: Precision::Inexact(rows * columns * 4),
            column_statistics: vec![ColumnStatistics::new_unknown(); columns],
        })
    }

    fn projected(&self, columns: &[usize]) -> DFResult<Option<Arc<dyn Scan>>> {
        let mut scan = self.clone();
        scan.outputs = columns.iter().map(|idx| self.outputs[*idx]).collect();
        scan.schema = Arc::new(self.schema.project(columns)?);
        Ok(Some(Arc::new(scan)))
    }

    fn filter_support(&self, _: &Arc<dyn PhysicalExpr>) -> FilterSupport {
        FilterSupport::Pruning
    }

    fn supports_sort(&self, sort: &[SortKey]) -> bool {
        self.sorted_order(sort).is_some()
    }

    async fn bind(&self, pushdown: Pushdown) -> DFResult<Arc<dyn BoundScan>> {
        if self.is_empty {
            return Ok(Arc::new(BoundHdtScan::new(
                self.clone(),
                0,
                Vec::new(),
                0,
                None,
            )));
        }
        if !pushdown.sort.is_empty() {
            let order = self
                .sorted_order(&pushdown.sort)
                .ok_or_else(|| exec_datafusion_err!("The order is not supported"))?;
            let range = self.data.range(order, &self.prefix(order));
            let scan = self.clone();
            let bound = BoundHdtScan::new(scan, order, vec![range], 0, pushdown.fetch);
            return Ok(Arc::new(bound));
        }

        // Look up the values of an IN list if an order has them directly after the constants.
        let mut best = None;
        for filter in &pushdown.filters {
            for condition in ColumnFilters::from_expr(&filter.expr)?.conditions {
                let ColumnFilter::In { columns, values } = condition else {
                    continue;
                };
                if values.is_empty() {
                    let bound = BoundHdtScan::new(self.clone(), 0, Vec::new(), 0, None);
                    return Ok(Arc::new(bound));
                }
                let [column] = columns.as_slice() else {
                    continue;
                };
                let Output::Position(position) = self.outputs[*column] else {
                    continue;
                };
                let order = (0..ORDERS.len()).find(|order| {
                    let prefix = self.prefix(*order).len();
                    let constants = self.constants.iter().flatten().count();
                    prefix == constants && ORDERS[*order].get(prefix) == Some(&position)
                });
                if let Some(order) = order
                    && best.as_ref().is_none_or(|(_, other): &(_, ArrayRef)| {
                        other.len() > values.len()
                    })
                {
                    best = Some((order, Arc::clone(values.column(0))));
                }
            }
        }
        let default = self.best_order();
        let full = self.data.range(default, &self.prefix(default));
        if let Some((order, values)) = best {
            let mut prefix = self.prefix(order);
            let mut ids = values
                .as_primitive::<Int32Type>()
                .iter()
                .flatten()
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ids.dedup();
            prefix.push(0);
            let ranges = ids
                .iter()
                .map(|id| {
                    *prefix.last_mut().expect("Is not empty") = *id;
                    self.data.range(order, &prefix)
                })
                .filter(|range| !range.is_empty())
                .collect::<Vec<_>>();
            if ranges.iter().map(|range| range.len()).sum::<usize>() < full.len() {
                let scan = self.clone();
                let bound =
                    BoundHdtScan::new(scan, order, ranges, ids.len(), pushdown.fetch);
                return Ok(Arc::new(bound));
            }
        }
        let bound =
            BoundHdtScan::new(self.clone(), default, vec![full], 0, pushdown.fetch);
        Ok(Arc::new(bound))
    }
}

#[derive(Debug)]
struct BoundHdtScan {
    scan: HdtScan,
    order: usize,
    ranges: Vec<Range<usize>>,
    lookups: usize,
    fetch: Option<usize>,
}

const BATCH_SIZE: usize = 4096;

impl BoundHdtScan {
    fn new(
        scan: HdtScan,
        order: usize,
        ranges: Vec<Range<usize>>,
        lookups: usize,
        fetch: Option<usize>,
    ) -> Self {
        Self {
            scan,
            order,
            ranges,
            lookups,
            fetch,
        }
    }
}

impl BoundScan for BoundHdtScan {
    fn execute(&self, _: usize) -> DFResult<SendableRecordBatchStream> {
        let scan = self.scan.clone();
        let order = self.order;
        let mut remaining = self.fetch.unwrap_or(usize::MAX);
        let mut rows = self.ranges.clone().into_iter().flatten();
        // The index of a position (subject, predicate, object) in a stored triple.
        let index = |position| {
            let mut index = ORDERS[order].iter();
            index.position(|other| *other == position).unwrap_or(0)
        };
        let equal = scan
            .equal
            .iter()
            .map(|(l, r)| (index(*l), index(*r)))
            .collect::<Vec<_>>();
        let columns = scan
            .outputs
            .iter()
            .map(|output| match output {
                Output::Null => None,
                Output::Position(position) => Some(index(*position)),
            })
            .collect::<Vec<_>>();
        let schema = Arc::clone(&scan.schema);
        let batches = std::iter::from_fn(move || {
            let triples = &scan.data.orders[order];
            let batch = rows
                .by_ref()
                .map(|row| &triples[row])
                .filter(|triple| equal.iter().all(|(l, r)| triple[*l] == triple[*r]))
                .take(BATCH_SIZE.min(remaining))
                .collect::<Vec<_>>();
            if batch.is_empty() {
                return None;
            }
            remaining -= batch.len();
            let arrays = columns
                .iter()
                .map(|column| match column {
                    None => Arc::new(Int32Array::new_null(batch.len())) as ArrayRef,
                    Some(index) => Arc::new(Int32Array::from_iter_values(
                        batch.iter().map(|triple| triple[*index]),
                    )),
                })
                .collect();
            let options = RecordBatchOptions::new().with_row_count(Some(batch.len()));
            let schema = Arc::clone(&scan.schema);
            Some(
                RecordBatch::try_new_with_options(schema, arrays, &options)
                    .map_err(Into::into),
            )
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        )))
    }

    fn metrics(&self) -> Vec<(String, u64)> {
        let rows = self.ranges.iter().map(|range| range.len()).sum::<usize>();
        vec![
            ("scanned_rows".to_owned(), rows as u64),
            ("lookups".to_owned(), self.lookups as u64),
        ]
    }

    fn description(&self) -> Option<String> {
        let mut result = self.scan.description.clone();
        let order = ORDERS[self.order].map(|position| ["S", "P", "O"][position]);
        let _ = write!(result, ", order={}", order.concat());
        Some(result)
    }
}
