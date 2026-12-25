use datafusion::arrow::array::{RecordBatchOptions, new_null_array};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{exec_datafusion_err, internal_err, plan_err};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    RecordBatchStream,
};
use futures::{Stream, StreamExt};
use rdf_fusion_common::DFResult;
use rdf_fusion_logical::paths::is_valid_path_schema;
use std::clone::Clone;
use std::collections::{HashMap, HashSet};
use std::fmt::Formatter;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

/// Interned identifier for a non-null encoded RDF term.
type TermId = u32;

/// Interned identifier for a graph (`None` represents `NULL` / default graph).
type GraphId = Option<TermId>;

/// A path `(graph, start, end)` represented by interned term IDs.
type PathKey = (GraphId, TermId, TermId);

/// Represents a Kleene-plus path closure execution plan. This plan computes the Kleene-plus closure
/// of the inner paths. This closure is the result of the `+` operator in SPARQL property paths.
///
/// The operator is encoding-agnostic: it operates on any valid path schema (`_graph`, `_source`,
/// `_target` with identical `DataType`, e.g., `PlainTerm`, `String`, or `ObjectId`).
#[derive(Debug)]
pub struct KleenePlusClosureExec {
    /// The execution properties of this operator.
    plan_properties: Arc<PlanProperties>,
    /// The inner execution plan.
    inner: Arc<dyn ExecutionPlan>,
    /// See [rdf_fusion_logical::paths::KleenePlusClosureNode::disallow_cross_graph_paths] for details.
    allow_cross_graph_paths: bool,
    /// Execution metrics for this operator.
    metrics: ExecutionPlanMetricsSet,
}

impl KleenePlusClosureExec {
    /// Creates a new [KleenePlusClosureExec] over the `inner` [ExecutionPlan].
    ///
    /// The `allow_cross_graph_paths` argument indicates whether paths are created across multiple
    /// graphs.
    pub fn try_new(
        inner: Arc<dyn ExecutionPlan>,
        allow_cross_graph_paths: bool,
    ) -> DFResult<Self> {
        if !is_valid_path_schema(inner.schema().as_ref()) {
            return internal_err!(
                "Invalid schema for KleenePlusPathExec input: {:?}",
                inner.schema()
            );
        }

        // Define execution properties
        let plan_properties = PlanProperties::new(
            EquivalenceProperties::new(inner.schema()),
            Partitioning::UnknownPartitioning(1), // Computation requires all data in one partition
            EmissionType::Final, // Emits results only after full computation
            Boundedness::Bounded, // Assumes the closure computation terminates
        );
        Ok(Self {
            plan_properties: Arc::new(plan_properties),
            inner,
            allow_cross_graph_paths,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Returns whether paths can cross graphs.
    pub fn allow_cross_graph_paths(&self) -> bool {
        self.allow_cross_graph_paths
    }
}

impl ExecutionPlan for KleenePlusClosureExec {
    fn name(&self) -> &str {
        "KleenePlusPathExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return plan_err!(
                "KleenePlusPathExec requires exactly one child, got {}",
                children.len()
            );
        }

        let exec = KleenePlusClosureExec::try_new(
            Arc::clone(&children[0]),
            self.allow_cross_graph_paths,
        )?;
        Ok(Arc::new(exec))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            // This operator requires a single partition as input.
            return internal_err!(
                "KleenePlusPathExec does not support partitioning (got partition {partition})"
            );
        }

        let partition_count = self.inner.output_partitioning().partition_count();
        let all_partitions = (0..partition_count)
            .map(|i| self.inner.execute(i, Arc::clone(&context)))
            .collect::<DFResult<Vec<_>>>()?;
        let schema = self.schema();
        let input_stream = RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::select_all(all_partitions),
        );

        let reservation =
            MemoryConsumer::new("KleenePlusPathExec").register(context.memory_pool());
        let batch_size = context.session_config().batch_size().max(1);
        let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);
        let stream = KleenePlusClosureStream::try_new(
            Box::pin(input_stream),
            Arc::clone(&schema),
            self.allow_cross_graph_paths,
            batch_size,
            reservation,
            baseline_metrics,
        )?;
        Ok(Box::pin(stream))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl DisplayAs for KleenePlusClosureExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "KleenePlusPathExec")
    }
}

/// Interns Arrow-encoded terms as compact `u32` IDs using [`RowConverter`], allowing the closure
/// computation to run independently of the term encoding (`PlainTerm`, `String`, or `ObjectId`).
struct TermInterner {
    converter: RowConverter,
    term_to_id: HashMap<OwnedRow, TermId>,
    id_to_row: Vec<OwnedRow>,
    null_row: OwnedRow,
    /// Total heap bytes of interned `OwnedRow` buffers (counted once per unique term).
    row_bytes: usize,
}

impl TermInterner {
    fn try_new(data_type: datafusion::arrow::datatypes::DataType) -> DFResult<Self> {
        let converter = RowConverter::new(vec![SortField::new(data_type.clone())])?;
        let null_array = new_null_array(&data_type, 1);
        let null_row = converter.convert_columns(&[null_array])?.row(0).owned();
        Ok(Self {
            converter,
            term_to_id: HashMap::new(),
            id_to_row: Vec::new(),
            null_row,
            row_bytes: 0,
        })
    }

    fn intern(&mut self, row: OwnedRow) -> DFResult<TermId> {
        if let Some(&id) = self.term_to_id.get(&row) {
            return Ok(id);
        }
        let id = TermId::try_from(self.id_to_row.len()).map_err(|_| {
            exec_datafusion_err!("Too many distinct terms in KleenePlusPathExec")
        })?;
        self.row_bytes += row.row().as_ref().len();
        self.id_to_row.push(row.clone());
        self.term_to_id.insert(row, id);
        Ok(id)
    }

    fn memory_size(&self) -> usize {
        // Each unique row buffer is stored twice: once in `id_to_row` and once as a key in
        // `term_to_id`.
        self.converter.size()
            + 2 * self.row_bytes
            + self.id_to_row.capacity() * size_of::<OwnedRow>()
            + self.term_to_id.capacity()
                * (size_of::<OwnedRow>() + size_of::<TermId>() + 1)
    }

    fn row(&self, id: TermId) -> datafusion::arrow::row::Row<'_> {
        self.id_to_row[id as usize].row()
    }

    fn graph_row(&self, graph: GraphId) -> datafusion::arrow::row::Row<'_> {
        match graph {
            Some(id) => self.row(id),
            None => self.null_row.row(),
        }
    }
}

/// Helper struct to hold the state of our stream
struct KleenePlusClosureStream {
    /// The current state of the stream.
    state: KleenePlusPathStreamState,
    /// The schema of the stream.
    schema: SchemaRef,
    /// See [KleenePlusClosureExec] for details on `allow_cross_graph_paths`.
    allow_cross_graph_paths: bool,
    /// Maximum number of rows per output [`RecordBatch`].
    batch_size: usize,
    /// DataFusion memory reservation for the interner and closure state.
    reservation: MemoryReservation,
    /// Execution metrics (elapsed compute time, output rows/batches/bytes).
    baseline_metrics: BaselineMetrics,
    /// Interner mapping encoded Arrow terms to compact integer IDs.
    interner: TermInterner,

    // State for the transitive closure computation
    /// Adjacency lists grouped by graph: `graph -> (start -> [end, ...])`.
    ///
    /// Indexing by `start` avoids scanning all edges on every frontier path.
    adjacency: HashMap<GraphId, HashMap<TermId, Vec<TermId>>>,
    /// Total number of source-node entries across all graphs in `adjacency`.
    adjacency_nodes: usize,
    /// Total number of edge targets stored in `adjacency`.
    adjacency_edges: usize,
    /// The set of all paths discovered so far in the transitive closure.
    all_paths: HashSet<PathKey>,
    /// The current frontier of newly discovered paths to extend in the next iteration.
    current_delta: Vec<PathKey>,
}

/// Enum to track the state of our stream processing
enum KleenePlusPathStreamState {
    /// Initial state - need to collect input batches
    CollectingInput { stream: SendableRecordBatchStream },
    /// Computing the closure
    Computing,
    /// Emitting the computed closure in `batch_size` chunks
    Emitting { paths: Vec<PathKey>, offset: usize },
    /// Done - all output batches yielded
    Done,
    /// Error state
    Error,
}

impl KleenePlusClosureStream {
    /// Creates a new [KleenePlusClosureStream].
    ///
    /// See [KleenePlusClosureExec] for details on `allow_cross_graph_paths`.
    fn try_new(
        input: SendableRecordBatchStream,
        schema: SchemaRef,
        allow_cross_graph_paths: bool,
        batch_size: usize,
        reservation: MemoryReservation,
        baseline_metrics: BaselineMetrics,
    ) -> DFResult<Self> {
        let term_type = schema.field(1).data_type().clone();
        let interner = TermInterner::try_new(term_type)?;
        Ok(Self {
            state: KleenePlusPathStreamState::CollectingInput { stream: input },
            schema,
            allow_cross_graph_paths,
            batch_size,
            reservation,
            baseline_metrics,
            interner,
            adjacency: HashMap::new(),
            adjacency_nodes: 0,
            adjacency_edges: 0,
            all_paths: HashSet::new(),
            current_delta: Vec::new(),
        })
    }

    /// Estimates the memory usage of the interner and closure state, plus `extra_bytes` for any
    /// in-flight temporary buffers (such as `next_delta`).
    fn memory_size(&self, extra_bytes: usize) -> usize {
        self.interner.memory_size()
            + self.all_paths.capacity() * (size_of::<PathKey>() + 1)
            + self.current_delta.capacity() * size_of::<PathKey>()
            + self.adjacency_nodes * (size_of::<TermId>() + size_of::<Vec<TermId>>() + 1)
            + self.adjacency_edges * size_of::<TermId>()
            + extra_bytes
    }

    /// Updates the DataFusion memory reservation to reflect current memory usage.
    fn update_memory_reservation(&mut self, extra_bytes: usize) -> DFResult<()> {
        let size = self.memory_size(extra_bytes);
        self.reservation.try_resize(size)
    }

    fn poll_inner(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<<KleenePlusClosureStream as Stream>::Item>> {
        loop {
            match &mut self.state {
                KleenePlusPathStreamState::CollectingInput { stream } => {
                    match ready!(stream.poll_next_unpin(cx)) {
                        Some(Ok(batch)) => {
                            let elapsed_compute =
                                self.baseline_metrics.elapsed_compute().clone();
                            let _timer = elapsed_compute.timer();
                            if let Err(e) = self.collect_next_batch(&batch) {
                                self.reservation.free();
                                self.state = KleenePlusPathStreamState::Error;
                                return Poll::Ready(Some(Err(e)));
                            }
                        }
                        Some(Err(e)) => {
                            self.reservation.free();
                            self.state = KleenePlusPathStreamState::Error;
                            return Poll::Ready(Some(Err(e)));
                        }
                        None => {
                            self.state = KleenePlusPathStreamState::Computing;
                        }
                    }
                }
                KleenePlusPathStreamState::Computing => {
                    let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();
                    let _timer = elapsed_compute.timer();
                    // All input collected, jump to Done state
                    if self.all_paths.is_empty() {
                        self.reservation.free();
                        self.state = KleenePlusPathStreamState::Done;
                        continue;
                    }

                    // Compute one iteration of the closure
                    let mut next_delta = Vec::new();
                    let mut next_check_at = 4096usize;

                    for i in 0..self.current_delta.len() {
                        let (graph, start, end) = self.current_delta[i];
                        if self.allow_cross_graph_paths {
                            for graph_adj in self.adjacency.values() {
                                Self::extend_from_adjacency(
                                    graph_adj,
                                    &mut self.all_paths,
                                    &mut next_delta,
                                    graph,
                                    start,
                                    end,
                                );
                            }
                        } else if let Some(graph_adj) = self.adjacency.get(&graph) {
                            Self::extend_from_adjacency(
                                graph_adj,
                                &mut self.all_paths,
                                &mut next_delta,
                                graph,
                                start,
                                end,
                            );
                        }

                        if next_delta.len() >= next_check_at {
                            let extra = next_delta.capacity() * size_of::<PathKey>();
                            if let Err(e) = self.update_memory_reservation(extra) {
                                self.reservation.free();
                                self.state = KleenePlusPathStreamState::Error;
                                return Poll::Ready(Some(Err(e)));
                            }
                            next_check_at = next_delta.len() + 4096;
                        }
                    }

                    if next_delta.is_empty() {
                        // Closure computation complete; drop working structures and start
                        // emitting output in `batch_size` chunks.
                        self.adjacency.clear();
                        self.adjacency.shrink_to_fit();
                        self.adjacency_nodes = 0;
                        self.adjacency_edges = 0;
                        self.current_delta.clear();
                        self.current_delta.shrink_to_fit();
                        let paths: Vec<PathKey> =
                            std::mem::take(&mut self.all_paths).into_iter().collect();
                        self.state =
                            KleenePlusPathStreamState::Emitting { paths, offset: 0 };
                        continue;
                    }

                    self.current_delta = next_delta;
                    if let Err(e) = self.update_memory_reservation(0) {
                        self.reservation.free();
                        self.state = KleenePlusPathStreamState::Error;
                        return Poll::Ready(Some(Err(e)));
                    }
                }
                KleenePlusPathStreamState::Emitting { paths, offset } => {
                    if *offset >= paths.len() {
                        self.reservation.free();
                        self.state = KleenePlusPathStreamState::Done;
                        return Poll::Ready(None);
                    }
                    let _timer = self.baseline_metrics.elapsed_compute().timer();
                    let end = (*offset + self.batch_size).min(paths.len());
                    let batch_result = create_output_batch(
                        &self.schema,
                        &self.interner,
                        &paths[*offset..end],
                    );
                    *offset = end;
                    return match batch_result {
                        Ok(batch) => Poll::Ready(Some(Ok(batch))),
                        Err(e) => {
                            self.reservation.free();
                            self.state = KleenePlusPathStreamState::Error;
                            Poll::Ready(Some(Err(e)))
                        }
                    };
                }
                KleenePlusPathStreamState::Done => {
                    return Poll::Ready(None);
                }
                KleenePlusPathStreamState::Error => {
                    return Poll::Ready(Some(Err(exec_datafusion_err!(
                        "Error already occurred."
                    ))));
                }
            }
        }
    }

    /// Collects the inner paths of a single [RecordBatch].
    ///
    /// Adds all inner paths to `adjacency`, `all_paths`, and `current_delta`.
    fn collect_next_batch(&mut self, batch: &RecordBatch) -> DFResult<()> {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(());
        }

        let graph_col = batch.column(0);
        let start_col = batch.column(1);
        let end_col = batch.column(2);

        let graph_rows = self
            .interner
            .converter
            .convert_columns(&[Arc::clone(graph_col)])?;
        let start_rows = self
            .interner
            .converter
            .convert_columns(&[Arc::clone(start_col)])?;
        let end_rows = self
            .interner
            .converter
            .convert_columns(&[Arc::clone(end_col)])?;

        for i in 0..num_rows {
            if start_col.is_null(i) || end_col.is_null(i) {
                return Err(exec_datafusion_err!(
                    "Could not obtain start or end value from inner paths."
                ));
            }

            let graph = if graph_col.is_null(i) {
                None
            } else {
                Some(self.interner.intern(graph_rows.row(i).owned())?)
            };
            let start = self.interner.intern(start_rows.row(i).owned())?;
            let end = self.interner.intern(end_rows.row(i).owned())?;

            let path = (graph, start, end);
            if self.all_paths.insert(path) {
                let targets = self
                    .adjacency
                    .entry(graph)
                    .or_default()
                    .entry(start)
                    .or_insert_with(|| {
                        self.adjacency_nodes += 1;
                        Vec::new()
                    });
                targets.push(end);
                self.adjacency_edges += 1;
                self.current_delta.push(path);
            }
        }
        self.update_memory_reservation(0)
    }

    fn extend_from_adjacency(
        graph_adj: &HashMap<TermId, Vec<TermId>>,
        all_paths: &mut HashSet<PathKey>,
        next_delta: &mut Vec<PathKey>,
        graph: GraphId,
        start: TermId,
        end: TermId,
    ) {
        if let Some(targets) = graph_adj.get(&end) {
            for &next_end in targets {
                let path_ac = (graph, start, next_end);
                if all_paths.insert(path_ac) {
                    next_delta.push(path_ac);
                }
            }
        }
    }
}

/// Creates a [RecordBatch] for the given slice of interned paths.
fn create_output_batch(
    schema: &SchemaRef,
    interner: &TermInterner,
    paths: &[PathKey],
) -> DFResult<RecordBatch> {
    let len = paths.len();
    let mut graph_rows = Vec::with_capacity(len);
    let mut start_rows = Vec::with_capacity(len);
    let mut end_rows = Vec::with_capacity(len);

    for &(graph, start, end) in paths {
        graph_rows.push(interner.graph_row(graph));
        start_rows.push(interner.row(start));
        end_rows.push(interner.row(end));
    }

    let graph_array = interner
        .converter
        .convert_rows(graph_rows)?
        .pop()
        .ok_or_else(|| exec_datafusion_err!("Missing graph column"))?;
    let start_array = interner
        .converter
        .convert_rows(start_rows)?
        .pop()
        .ok_or_else(|| exec_datafusion_err!("Missing start column"))?;
    let end_array = interner
        .converter
        .convert_rows(end_rows)?
        .pop()
        .ok_or_else(|| exec_datafusion_err!("Missing end column"))?;

    let options = RecordBatchOptions::new().with_row_count(Some(len));
    RecordBatch::try_new_with_options(
        Arc::clone(schema),
        vec![graph_array, start_array, end_array],
        &options,
    )
    .map_err(Into::into)
}

impl RecordBatchStream for KleenePlusClosureStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl Stream for KleenePlusClosureStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let poll = this.poll_inner(cx);
        this.baseline_metrics.record_poll(poll)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{UInt32Array, new_null_array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::DataFusionError;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::collect;
    use rdf_fusion_logical::paths::{COL_PATH_GRAPH, COL_PATH_SOURCE, COL_PATH_TARGET};

    fn build_chain_exec(len: u32) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(COL_PATH_GRAPH, DataType::UInt32, true),
            Field::new(COL_PATH_SOURCE, DataType::UInt32, false),
            Field::new(COL_PATH_TARGET, DataType::UInt32, false),
        ]));
        let graph = new_null_array(&DataType::UInt32, len as usize);
        let starts = Arc::new(UInt32Array::from_iter_values(0..len));
        let ends = Arc::new(UInt32Array::from_iter_values(1..=len));
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![graph, starts, ends]).unwrap();
        let inner =
            MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).unwrap();
        Arc::new(KleenePlusClosureExec::try_new(inner, true).unwrap())
    }

    #[tokio::test]
    async fn test_kleene_plus_respects_memory_limit() {
        let exec = build_chain_exec(200);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(512)))
            .build_arc()
            .unwrap();
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

        let err = collect(exec, task_ctx).await.unwrap_err();
        assert!(
            matches!(err, DataFusionError::ResourcesExhausted(_)),
            "Expected ResourcesExhausted, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_kleene_plus_releases_memory_after_completion() {
        let exec = build_chain_exec(20);
        let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool) as _)
            .build_arc()
            .unwrap();
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

        let batches = collect(exec, task_ctx).await.unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 20 * 21 / 2);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn test_kleene_plus_chunks_output_by_batch_size() {
        let exec = build_chain_exec(20);
        let config = datafusion::prelude::SessionConfig::new().with_batch_size(16);
        let task_ctx = Arc::new(TaskContext::default().with_session_config(config));

        let batches = collect(exec, task_ctx).await.unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 20 * 21 / 2);
        assert_eq!(batches.len(), (210usize).div_ceil(16));
        assert!(batches.iter().all(|b| b.num_rows() <= 16));
    }
}
