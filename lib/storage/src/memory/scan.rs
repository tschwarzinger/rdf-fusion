//! Scanning the quads of a [`MemoryQuadStorageSnapshot`] that match a [`QuadPattern`].

use crate::memory::MemoryQuadStorageSnapshot;
use datafusion::arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::common::cast::as_boolean_array;
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result as DFResult, Statistics};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, InListExpr, Literal,
};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, SchedulingType,
};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    SendableRecordBatchStream, StatisticsArgs,
};
use rdf_fusion_common::{
    ActiveGraph, BlankNodeMatchingMode, GraphName, NamedNode, NamedNodePattern,
    NamedOrBlankNode, QuadComponent, QuadPattern, QuadRef, Term, TermPattern,
    blank_node_column_name,
};
use rdf_fusion_encoding::plain_term::decoders::DefaultPlainTermDecoder;
use rdf_fusion_encoding::plain_term::{
    PLAIN_TERM_ENCODING, PlainTermArrayElementBuilder,
};
use rdf_fusion_encoding::{
    EncodingArray, QuadStorageEncoding, TermDecoder, TermEncoding,
};
use std::borrow::Cow;
use std::fmt::{Display, Formatter};
use std::sync::{Arc, Mutex, PoisonError};

/// The constants of a [`QuadPattern`] that can be looked up in the indexes of a dataset.
#[derive(Debug, Clone, Default)]
pub(super) struct PatternConstants {
    pub subject: Option<NamedOrBlankNode>,
    pub predicate: Option<NamedNode>,
    pub object: Option<Term>,
    pub graph: Option<GraphName>,
}

impl PatternConstants {
    /// Returns the lookups that together find the quads that match the constants of `pattern`.
    ///
    /// Returns one lookup per distinct graph of an [`ActiveGraph::Union`], and no lookup if the
    /// pattern cannot match any quad.
    fn lookups(pattern: &QuadPattern) -> Vec<Self> {
        let mode = pattern.blank_node_mode;
        let subject = match constant(&pattern.triple_pattern.subject, mode) {
            None => None,
            Some(Term::NamedNode(node)) => Some(node.into()),
            Some(Term::BlankNode(node)) => Some(node.into()),
            Some(Term::Literal(_)) => return Vec::new(), // A literal is never a subject.
        };
        let predicate = match &pattern.triple_pattern.predicate {
            NamedNodePattern::NamedNode(node) => Some(node.clone()),
            NamedNodePattern::Variable(_) => None,
        };
        let object = constant(&pattern.triple_pattern.object, mode);

        let graphs = match &pattern.active_graph {
            ActiveGraph::DefaultGraph => vec![Some(GraphName::DefaultGraph)],
            ActiveGraph::Union(graphs) => {
                let mut distinct = Vec::with_capacity(graphs.len());
                for graph in graphs {
                    if !distinct.contains(graph) {
                        distinct.push(graph.clone());
                    }
                }
                distinct.into_iter().map(Some).collect()
            }
            ActiveGraph::AllGraphs | ActiveGraph::AnyNamedGraph => vec![None],
        };
        graphs
            .into_iter()
            .map(|graph| Self {
                subject: subject.clone(),
                predicate: predicate.clone(),
                object: object.clone(),
                graph,
            })
            .collect()
    }
}

impl Display for PatternConstants {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let components = [
            ("graph", self.graph.as_ref().map(ToString::to_string)),
            ("subject", self.subject.as_ref().map(ToString::to_string)),
            (
                "predicate",
                self.predicate.as_ref().map(ToString::to_string),
            ),
            ("object", self.object.as_ref().map(ToString::to_string)),
        ];
        let components = components
            .into_iter()
            .filter_map(|(name, value)| Some(format!("{name}={}", value?)))
            .collect::<Vec<_>>();
        write!(f, "[{}]", components.join(", "))
    }
}

/// Returns the constant term of `pattern`, or [`None`] if it matches any term.
fn constant(pattern: &TermPattern, mode: BlankNodeMatchingMode) -> Option<Term> {
    match pattern {
        TermPattern::NamedNode(node) => Some(node.clone().into()),
        TermPattern::Literal(literal) => Some(literal.clone().into()),
        TermPattern::BlankNode(node) if mode == BlankNodeMatchingMode::Filter => {
            Some(node.clone().into())
        }
        TermPattern::BlankNode(_) | TermPattern::Variable(_) => None,
    }
}

/// How a [`MemoryQuadScanExec`] finds the quads that match the constants and the active graph of a
/// [`QuadPattern`] and which columns it produces for them.
///
/// Repeated variables are not checked by the scan (see [`plan_quad_pattern_scan`]).
#[derive(Debug, Clone)]
pub(super) struct MemoryQuadScan {
    /// The index lookups. The scan matches no quad if there is none.
    lookups: Vec<PatternConstants>,
    /// Whether quads in the default graph are skipped (for [`ActiveGraph::AnyNamedGraph`]).
    named_graphs_only: bool,
    /// The produced columns: the component and the name of the column.
    columns: Vec<(QuadComponent, String)>,
    /// The estimated number of matching quads (see [`estimate_num_rows`]).
    estimated_rows: usize,
}

impl MemoryQuadScan {
    /// Creates a scan for the constants and the active graph of `pattern` that produces `columns`.
    fn new(pattern: &QuadPattern, columns: Vec<(QuadComponent, String)>) -> Self {
        Self {
            lookups: PatternConstants::lookups(pattern),
            named_graphs_only: pattern.active_graph == ActiveGraph::AnyNamedGraph,
            columns,
            estimated_rows: estimate_num_rows(pattern),
        }
    }

    /// Returns the schema of the produced columns.
    fn schema(&self) -> SchemaRef {
        let quad_schema = quad_schema();
        let fields = self
            .columns
            .iter()
            .map(|(component, name)| {
                quad_schema
                    .field(component.gspo_quad_table())
                    .clone()
                    .with_name(name)
            })
            .collect::<Vec<_>>();
        Arc::new(Schema::new_with_metadata(
            fields,
            quad_schema.metadata().clone(),
        ))
    }
}

impl Display for MemoryQuadScan {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        if self.lookups.is_empty() {
            write!(f, "constants=<no match>")?;
        } else {
            let lookups = self
                .lookups
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            write!(f, "constants={}", lookups.join(", "))?;
        }
        if self.named_graphs_only {
            write!(f, ", named_graphs_only")?;
        }
        let columns = self
            .columns
            .iter()
            .map(|(component, name)| format!("{} as {name}", component.column_name()))
            .collect::<Vec<_>>();
        write!(f, ", columns=[{}]", columns.join(", "))
    }
}

/// Plans the scan of the quads of `snapshot` that match `pattern`, producing the columns of
/// [`QuadPattern::compute_projected_components`], projected to `projection`.
///
/// Patterns with repeated variables (e.g., `?x <p> ?x`) are rare. Hence, they are not checked by
/// the [`MemoryQuadScanExec`]. Instead, the scan produces all components, which are filtered by a
/// [`FilterExec`] and projected by a [`ProjectionExec`].
pub(super) fn plan_quad_pattern_scan(
    snapshot: MemoryQuadStorageSnapshot,
    pattern: &QuadPattern,
    projection: Option<Vec<usize>>,
    batch_size: usize,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let columns = pattern.compute_projected_components();
    let columns = match projection {
        Some(projection) => projection
            .into_iter()
            .map(|idx| columns[idx].clone())
            .collect(),
        None => columns,
    };

    let equalities = repeated_variables(pattern);
    if equalities.is_empty() {
        let scan = MemoryQuadScan::new(pattern, columns);
        return Ok(Arc::new(MemoryQuadScanExec::new(
            snapshot, scan, batch_size,
        )));
    }

    let all_components = QuadComponent::all()
        .into_iter()
        .map(|component| (component, component.column_name().to_owned()))
        .collect();
    let scan = MemoryQuadScan::new(pattern, all_components);
    let scan = Arc::new(MemoryQuadScanExec::new(snapshot, scan, batch_size));

    let column = |component: QuadComponent| -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(
            component.column_name(),
            component.gspo_quad_table(),
        ))
    };
    // The default graph is null and, hence, never equal to a term.
    let predicate = equalities
        .into_iter()
        .map(|(lhs, rhs)| {
            Arc::new(BinaryExpr::new(column(lhs), Operator::Eq, column(rhs)))
                as Arc<dyn PhysicalExpr>
        })
        .reduce(|lhs, rhs| Arc::new(BinaryExpr::new(lhs, Operator::And, rhs)))
        .expect("There is at least one equality");
    let filter = Arc::new(FilterExec::try_new(predicate, scan)?);

    let projection = columns
        .into_iter()
        .map(|(component, name)| ProjectionExpr::new(column(component), name))
        .collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(projection, filter)?))
}

/// Returns the pairs of components of `pattern` that are bound to the same variable.
fn repeated_variables(pattern: &QuadPattern) -> Vec<(QuadComponent, QuadComponent)> {
    let patterns = [
        pattern
            .graph_variable
            .as_ref()
            .map(|v| TermPattern::Variable(v.clone())),
        Some(pattern.triple_pattern.subject.clone()),
        Some(pattern.triple_pattern.predicate.clone().into()),
        Some(pattern.triple_pattern.object.clone()),
    ];

    let mut first_occurrences: Vec<(Cow<'_, str>, QuadComponent)> = Vec::new();
    let mut equalities = Vec::new();
    for (pattern_part, component) in patterns.iter().zip(QuadComponent::all()) {
        let name = match pattern_part {
            Some(TermPattern::Variable(variable)) => Cow::Borrowed(variable.as_str()),
            Some(TermPattern::BlankNode(node))
                if pattern.blank_node_mode == BlankNodeMatchingMode::Variable =>
            {
                Cow::Owned(blank_node_column_name(node.as_ref()))
            }
            _ => continue,
        };
        match first_occurrences.iter().find(|(other, _)| *other == name) {
            Some((_, first)) => equalities.push((*first, component)),
            None => first_occurrences.push((name, component)),
        }
    }
    equalities
}

/// Returns the quads of `snapshot` that match `scan`.
fn matching_quads<'a>(
    snapshot: &'a MemoryQuadStorageSnapshot,
    scan: &'a MemoryQuadScan,
) -> impl Iterator<Item = QuadRef<'a>> + Send + 'a {
    scan.lookups
        .iter()
        .flat_map(|constants| snapshot.quads_for_pattern(constants))
        .filter(|quad| !scan.named_graphs_only || !quad.graph_name.is_default_graph())
}

/// Scans the quads of a snapshot that match a [`QuadPattern`] (see [`MemoryQuadScan`]).
///
/// The quads are looked up in the indexes of the snapshot and converted to Arrow (in the plain
/// term encoding) during execution, one batch at a time. Only the columns of the pattern's
/// variables are created.
#[derive(Debug)]
pub(super) struct MemoryQuadScanExec {
    snapshot: MemoryQuadStorageSnapshot,
    scan: MemoryQuadScan,
    /// The dynamic filters of joins above the scan (see [`MemoryQuadScan::apply_dynamic_filters`]).
    ///
    /// The filters are added in place when they are pushed down (see
    /// [`ExecutionPlan::handle_child_pushdown_result`]), such that the scan does not have to be
    /// replaced. Replacing the scan would require DataFusion to rebuild every operator above the
    /// scan (e.g., recomputing the properties of the joins), which dominates the cost of the
    /// filter pushdown.
    dynamic_filters: Mutex<Vec<Arc<DynamicFilterPhysicalExpr>>>,
    batch_size: usize,
    schema: SchemaRef,
    statistics: Arc<Statistics>,
    properties: Arc<PlanProperties>,
}

impl MemoryQuadScanExec {
    pub fn new(
        snapshot: MemoryQuadStorageSnapshot,
        scan: MemoryQuadScan,
        batch_size: usize,
    ) -> Self {
        let schema = scan.schema();
        let statistics = Arc::new(scan.statistics(&schema));
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative);
        Self {
            snapshot,
            scan,
            dynamic_filters: Mutex::new(Vec::new()),
            batch_size: batch_size.max(1),
            schema,
            statistics,
            properties: Arc::new(properties),
        }
    }
}

impl MemoryQuadScanExec {
    /// Returns the dynamic filters that have been pushed into the scan.
    fn dynamic_filters(&self) -> Vec<Arc<DynamicFilterPhysicalExpr>> {
        self.dynamic_filters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl DisplayAs for MemoryQuadScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter<'_>) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "MemoryQuadScanExec: {}", self.scan)?;
                let dynamic_filters = self.dynamic_filters();
                if !dynamic_filters.is_empty() {
                    let filters = dynamic_filters
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>();
                    write!(f, ", dynamic_filters=[{}]", filters.join(", "))?;
                }
                Ok(())
            }
            DisplayFormatType::TreeRender => writeln!(f, "{}", self.scan),
        }
    }
}

impl ExecutionPlan for MemoryQuadScanExec {
    fn name(&self) -> &str {
        "MemoryQuadScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        for filter in self.dynamic_filters() {
            let filter = filter as Arc<dyn PhysicalExpr>;
            if f(&filter)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    /// Keeps the dynamic filters of joins above the scan, which restrict the index lookups during
    /// execution (see [`MemoryQuadScan::apply_dynamic_filters`]).
    ///
    /// The filters are only used to skip quads that cannot match. Hence, all filters are reported
    /// as not pushed down, and the join still checks every row.
    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let filters = child_pushdown_result
            .parent_filters
            .into_iter()
            .map(|result| result.filter)
            .collect::<Vec<_>>();
        let pushed_down = vec![PushedDown::No; filters.len()];

        let dynamic_filters = filters
            .into_iter()
            .filter_map(|filter| Arc::downcast::<DynamicFilterPhysicalExpr>(filter).ok())
            .collect::<Vec<_>>();
        let propagation =
            FilterPushdownPropagation::with_parent_pushdown_result(pushed_down);
        if phase != FilterPushdownPhase::Post || dynamic_filters.is_empty() {
            return Ok(propagation);
        }

        self.dynamic_filters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(dynamic_filters);
        Ok(propagation)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            snapshot: self.snapshot.clone(),
            scan: self.scan.clone(),
            dynamic_filters: Mutex::new(Vec::new()),
            batch_size: self.batch_size,
            schema: Arc::clone(&self.schema),
            statistics: Arc::clone(&self.statistics),
            properties: Arc::clone(&self.properties),
        }))
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let snapshot = self.snapshot.clone();
        let mut scan = self.scan.clone();
        let dynamic_filters = self.dynamic_filters();
        let batch_size = self.batch_size;
        let schema = Arc::clone(&self.schema);

        // The stream owns the snapshot, so the index lookup can borrow it across batches.
        let stream = async_stream::stream! {
            // The stream is polled after the build sides of the joins above have been collected.
            // Hence, the dynamic filters are complete at this point.
            let residual_filters = scan.apply_dynamic_filters(&dynamic_filters);
            let components = scan
                .columns
                .iter()
                .map(|(component, _)| *component)
                .collect::<Vec<_>>();
            let mut builder =
                ProjectedQuadsBuilder::new(&components, batch_size, Arc::clone(&schema));
            for quad in matching_quads(&snapshot, &scan) {
                builder.append(quad);
                if builder.is_full() {
                    yield builder.finish().and_then(|batch| filter_batch(batch, &residual_filters));
                }
            }
            if !builder.is_empty() {
                yield builder.finish().and_then(|batch| filter_batch(batch, &residual_filters));
            }
        };

        let stream = RecordBatchStreamAdapter::new(Arc::clone(&self.schema), stream);
        Ok(make_cooperative(Box::pin(stream)))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::clone(&self.statistics))
    }
}

/// Builds record batches with the given quad components as columns.
///
/// The builders start small and grow up to the batch size. Hence, small scans produce small
/// arrays, which, for example, allows hash joins to push their (small) build side as an `IN` list
/// into the probe side (see [`MemoryQuadScan::apply_dynamic_filters`]).
struct ProjectedQuadsBuilder<'p> {
    components: &'p [QuadComponent],
    builders: Vec<PlainTermArrayElementBuilder>,
    len: usize,
    batch_size: usize,
    schema: SchemaRef,
}

/// The initial capacity (in rows) of the builders of a batch.
const INITIAL_BUILDER_CAPACITY: usize = 64;

impl<'p> ProjectedQuadsBuilder<'p> {
    fn new(
        components: &'p [QuadComponent],
        batch_size: usize,
        schema: SchemaRef,
    ) -> Self {
        Self {
            components,
            builders: Self::new_builders(components.len(), batch_size),
            len: 0,
            batch_size,
            schema,
        }
    }

    fn new_builders(
        count: usize,
        batch_size: usize,
    ) -> Vec<PlainTermArrayElementBuilder> {
        let capacity = batch_size.min(INITIAL_BUILDER_CAPACITY);
        (0..count)
            .map(|_| PlainTermArrayElementBuilder::with_capacity(capacity))
            .collect()
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn is_full(&self) -> bool {
        self.len == self.batch_size
    }

    fn append(&mut self, quad: QuadRef<'_>) {
        for (component, builder) in self.components.iter().zip(&mut self.builders) {
            match component {
                QuadComponent::GraphName => builder.append_graph_name(quad.graph_name),
                QuadComponent::Subject => {
                    builder.append_named_or_blank_node(quad.subject)
                }
                QuadComponent::Predicate => builder.append_named_node(quad.predicate),
                QuadComponent::Object => builder.append_term(quad.object),
            }
        }
        self.len += 1;
    }

    /// Returns the batch of the appended quads and resets the builder.
    fn finish(&mut self) -> DFResult<RecordBatch> {
        let builders = std::mem::replace(
            &mut self.builders,
            Self::new_builders(self.components.len(), self.batch_size),
        );
        let columns = builders
            .into_iter()
            .map(|builder| builder.finish().into_array_ref())
            .collect::<Vec<ArrayRef>>();
        // The row count is required if no column is produced (e.g., for `COUNT(*)`).
        let options = RecordBatchOptions::new().with_row_count(Some(self.len));
        self.len = 0;
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &options,
        )?)
    }
}

/// The schema of the quads (graph, subject, predicate, object) in the plain term encoding.
fn quad_schema() -> SchemaRef {
    Arc::clone(QuadStorageEncoding::PlainTerm.quad_schema().inner())
}

/// The maximum number of lookups that the dynamic filters create for each lookup of the pattern.
///
/// Every filter that is applied multiplies the number of lookups by the number of its terms. For
/// example, two joins with 150 keys each would create 22,500 lookups, most of which usually do not
/// find any quad. The limit is above the number of keys of a single join (up to 150 for each of its
/// partitions by default).
const MAX_LOOKUPS_OF_DYNAMIC_FILTERS: usize = 1024;

impl MemoryQuadScan {
    /// Restricts the lookups to the join keys of the build sides of the joins above the scan.
    ///
    /// A hash join pushes a dynamic filter `column IN (values)` into its probe side if the build
    /// side is small. For such a filter on a produced column, each lookup is replaced by one lookup
    /// per value. At most one column per filter is looked up, as looking up multiple columns
    /// would create the cross product of their values. The filters with the fewest values are
    /// applied first, until there are too many lookups (see [`MAX_LOOKUPS_OF_DYNAMIC_FILTERS`]).
    ///
    /// Returns the filters that are not entirely applied as lookups (e.g., a hash table lookup for
    /// large build sides). These filters are evaluated on the produced batches, such that rows
    /// that cannot match do not flow into the operators above the scan (e.g., other joins). This
    /// is not necessary for correctness, as the joins check every row.
    fn apply_dynamic_filters(
        &mut self,
        filters: &[Arc<DynamicFilterPhysicalExpr>],
    ) -> Vec<Arc<dyn PhysicalExpr>> {
        let mut filters = filters
            .iter()
            .filter_map(|filter| filter.current().ok())
            .filter(|filter| !is_true_literal(filter))
            .map(|filter| {
                let conditions = in_list_terms(&filter);
                (filter, conditions)
            })
            .collect::<Vec<_>>();
        filters.sort_by_key(|(_, conditions)| {
            conditions.iter().map(|(_, terms)| terms.len()).min()
        });

        let mut num_lookups = 1;
        let mut residual = Vec::new();
        for (filter, conditions) in filters {
            // A dynamic filter of a hash join is `<bounds> AND <membership>`, where the membership
            // check is either an `IN` list or a hash table lookup. If a single `IN` list is applied
            // as lookups, the remaining conjuncts (the bounds) are implied and the filter must not
            // be evaluated again.
            let is_single_in_list = conditions.len() == 1;
            let applied = self.apply_most_selective(conditions, &mut num_lookups);
            if !(applied && is_single_in_list) {
                residual.push(filter);
            }
        }
        residual
    }

    /// Replaces each lookup by one lookup per term of the condition (column and terms) with the
    /// fewest terms. Returns `false` without changing the lookups if no condition can be used.
    ///
    /// `num_lookups` is the number of lookups that dynamic filters created for each lookup of the
    /// pattern.
    fn apply_most_selective(
        &mut self,
        conditions: Vec<(usize, Vec<Term>)>,
        num_lookups: &mut usize,
    ) -> bool {
        let condition = conditions
            .into_iter()
            .filter_map(|(column, terms)| {
                let (component, _) = self.columns.get(column)?;
                Some((*component, terms))
            })
            // The scan already only finds a single term (per lookup) for a constant component. All
            // lookups have the same constant components.
            .filter(|(component, _)| {
                !self
                    .lookups
                    .iter()
                    .any(|constants| constants.is_constant(*component))
            })
            .min_by_key(|(_, terms)| terms.len());
        let Some((component, terms)) = condition else {
            return false;
        };

        let new_num_lookups = num_lookups.saturating_mul(terms.len());
        if new_num_lookups > MAX_LOOKUPS_OF_DYNAMIC_FILTERS {
            return false;
        }
        *num_lookups = new_num_lookups;
        self.lookups = std::mem::take(&mut self.lookups)
            .into_iter()
            .flat_map(|constants| constants.restrict(component, &terms))
            .collect();
        true
    }
}

/// Returns whether `expr` is the literal `true`.
fn is_true_literal(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<Literal>()
        .is_some_and(|literal| literal.value() == &ScalarValue::Boolean(Some(true)))
}

/// Applies the `filters` to `batch`.
fn filter_batch(
    batch: RecordBatch,
    filters: &[Arc<dyn PhysicalExpr>],
) -> DFResult<RecordBatch> {
    let mut batch = batch;
    for filter in filters {
        if batch.num_rows() == 0 {
            break;
        }
        let mask = filter.evaluate(&batch)?.into_array(batch.num_rows())?;
        let mask = as_boolean_array(&mask)?;
        batch = filter_record_batch(&batch, mask)?;
    }
    Ok(batch)
}

impl PatternConstants {
    /// Returns whether `component` is a constant.
    fn is_constant(&self, component: QuadComponent) -> bool {
        match component {
            QuadComponent::GraphName => self.graph.is_some(),
            QuadComponent::Subject => self.subject.is_some(),
            QuadComponent::Predicate => self.predicate.is_some(),
            QuadComponent::Object => self.object.is_some(),
        }
    }

    /// Returns the lookups that find the quads of `self` whose `component`, which must not be
    /// constant, is one of `terms`.
    fn restrict(self, component: QuadComponent, terms: &[Term]) -> Vec<Self> {
        debug_assert!(!self.is_constant(component));
        terms
            .iter()
            .filter_map(|term| {
                let mut constants = self.clone();
                match (component, term.clone()) {
                    (QuadComponent::GraphName, Term::NamedNode(node)) => {
                        constants.graph = Some(node.into());
                    }
                    (QuadComponent::GraphName, Term::BlankNode(node)) => {
                        constants.graph = Some(node.into());
                    }
                    (QuadComponent::Subject, Term::NamedNode(node)) => {
                        constants.subject = Some(node.into());
                    }
                    (QuadComponent::Subject, Term::BlankNode(node)) => {
                        constants.subject = Some(node.into());
                    }
                    (QuadComponent::Predicate, Term::NamedNode(node)) => {
                        constants.predicate = Some(node);
                    }
                    (QuadComponent::Object, term) => constants.object = Some(term),
                    // The term can never be this component (e.g., a literal subject).
                    _ => return None,
                }
                Some(constants)
            })
            .collect()
    }
}

/// Returns the columns and their (distinct) terms of the `column IN (terms)` conjuncts of `expr`.
fn in_list_terms(expr: &Arc<dyn PhysicalExpr>) -> Vec<(usize, Vec<Term>)> {
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
        if *binary.op() != Operator::And {
            return Vec::new();
        }
        let mut result = in_list_terms(binary.left());
        result.extend(in_list_terms(binary.right()));
        return result;
    }

    let Some(in_list) = expr.downcast_ref::<InListExpr>() else {
        return Vec::new();
    };
    let Some(column) = in_list.expr().downcast_ref::<Column>() else {
        return Vec::new();
    };
    if in_list.negated() {
        return Vec::new();
    }
    let values = in_list
        .list()
        .iter()
        .map(|value| {
            value
                .downcast_ref::<Literal>()
                .map(|literal| literal.value().clone())
        })
        .collect::<Option<Vec<_>>>();
    let Some(terms) = values.and_then(decode_terms) else {
        return Vec::new();
    };
    vec![(column.index(), terms)]
}

/// Decodes the distinct (non-null) terms of plain term `values`.
fn decode_terms(values: Vec<ScalarValue>) -> Option<Vec<Term>> {
    if values.is_empty() {
        return Some(Vec::new());
    }
    let array = ScalarValue::iter_to_array(values).ok()?;
    let array = PLAIN_TERM_ENCODING.try_new_array(array).ok()?;
    let mut terms: Vec<Term> = Vec::new();
    for term in DefaultPlainTermDecoder::decode_terms(&array).flatten() {
        let term = Term::from(term);
        // Duplicate lookups would produce duplicate quads.
        if !terms.contains(&term) {
            terms.push(term);
        }
    }
    Some(terms)
}

/// The estimated size of a term in the plain term encoding.
const ESTIMATED_TERM_SIZE: usize = 64;

impl MemoryQuadScan {
    /// Returns static statistics that are derived from the pattern without looking at the quads.
    ///
    /// Non-empty scans report inexact statistics. Otherwise, DataFusion's `AggregateStatistics`
    /// rule replaces aggregates (e.g., `COUNT`) with plain literals that are not RDF terms.
    fn statistics(&self, schema: &SchemaRef) -> Statistics {
        let unknown = Statistics::new_unknown(schema);
        if self.lookups.is_empty() {
            return unknown
                .with_num_rows(Precision::Exact(0))
                .with_total_byte_size(Precision::Exact(0));
        }
        let num_rows = self.estimated_rows.saturating_mul(self.lookups.len());
        let num_bytes = num_rows
            .saturating_mul(self.columns.len().max(1))
            .saturating_mul(ESTIMATED_TERM_SIZE);
        unknown
            .with_num_rows(Precision::Inexact(num_rows))
            .with_total_byte_size(Precision::Inexact(num_bytes))
    }
}

/// Estimates the number of quads that match `pattern` (per graph lookup) based on which components
/// are bound. Uses the same heuristic as Oxigraph's query optimizer (`sparopt`).
fn estimate_num_rows(pattern: &QuadPattern) -> usize {
    let bound = pattern.bound_components();
    let subject = bound.contains(&QuadComponent::Subject);
    let predicate = bound.contains(&QuadComponent::Predicate);
    let object = bound.contains(&QuadComponent::Object);
    match (subject, predicate, object) {
        (true, true, true) => 1,
        (true, true, false) => 10,
        (true, false, true) => 2,
        (false, true, true) => 1_000,
        (true, false, false) => 100,
        (false, false, false) => 1_000_000_000,
        (false, true, false) => 1_000_000,
        (false, false, true) => 10_000,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryQuadStorage;
    use datafusion::arrow::array::StructArray;
    use datafusion::arrow::datatypes::{DataType, Field, Fields};
    use datafusion::functions::core::r#struct as struct_func;
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_expr::expressions::{CaseExpr, lit};
    use rdf_fusion_common::{Dataset, Quad};
    use std::ops::Range;

    const SUBJECT: usize = 0;
    const OBJECT: usize = 1;

    fn node(i: usize) -> NamedNode {
        NamedNode::new_unchecked(format!("http://example.com/{i}"))
    }

    fn predicate() -> NamedNode {
        NamedNode::new_unchecked("http://example.com/p")
    }

    /// Every node is connected to itself and the next two nodes.
    fn snapshot() -> MemoryQuadStorageSnapshot {
        let mut dataset = Dataset::new();
        for i in 0..700 {
            for j in 0..3 {
                dataset.insert(&Quad::new(
                    node(i),
                    predicate(),
                    node(i + j),
                    GraphName::DefaultGraph,
                ));
            }
        }
        MemoryQuadStorageSnapshot::new(
            MemoryQuadStorage::from_dataset(dataset).current_state(),
            Arc::default(),
        )
    }

    /// Scans `?s ex:p ?o`.
    fn scan(constants: PatternConstants) -> MemoryQuadScan {
        MemoryQuadScan {
            lookups: vec![PatternConstants {
                predicate: Some(predicate()),
                ..constants
            }],
            named_graphs_only: false,
            columns: vec![
                (QuadComponent::Subject, "s".to_owned()),
                (QuadComponent::Object, "o".to_owned()),
            ],
            estimated_rows: 0,
        }
    }

    fn column(index: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(["s", "o"][index], index))
    }

    fn nodes(range: Range<usize>) -> ArrayRef {
        let mut builder = PlainTermArrayElementBuilder::with_capacity(range.len());
        for i in range {
            builder.append_named_node(node(i).as_ref());
        }
        builder.finish().into_array_ref()
    }

    /// `column IN (nodes)`, like the filter of a join on a single column.
    fn in_list(index: usize, range: Range<usize>) -> Arc<dyn PhysicalExpr> {
        let schema = scan(PatternConstants::default()).schema();
        Arc::new(
            InListExpr::try_new_from_array(column(index), nodes(range), false, &schema)
                .unwrap(),
        )
    }

    /// `struct(s, o) IN ((node, node), ..)`, like the filter of a join on two columns.
    fn struct_in_list(range: Range<usize>) -> Arc<dyn PhysicalExpr> {
        let schema = scan(PatternConstants::default()).schema();
        let config = Arc::new(ConfigOptions::default());
        let columns = vec![column(SUBJECT), column(OBJECT)];
        let tuple =
            ScalarFunctionExpr::try_new(struct_func(), columns, &schema, config).unwrap();
        let DataType::Struct(fields) = tuple.data_type(&schema).unwrap() else {
            panic!("Expected a struct");
        };
        let fields = fields
            .iter()
            .map(|field| field.as_ref().clone().with_nullable(true))
            .collect::<Vec<Field>>();
        let values = StructArray::new(
            Fields::from(fields),
            vec![nodes(range.clone()), nodes(range)],
            None,
        );
        Arc::new(
            InListExpr::try_new_from_array(
                Arc::new(tuple),
                Arc::new(values),
                false,
                &schema,
            )
            .unwrap(),
        )
    }

    /// `CASE WHEN .. THEN s IN (..) .. ELSE false END`, like the filter of a partitioned join.
    fn partitioned_in_list(partitions: &[Range<usize>]) -> Arc<dyn PhysicalExpr> {
        let when_then = partitions
            .iter()
            .map(|range| {
                (
                    in_list(SUBJECT, range.clone()),
                    in_list(SUBJECT, range.clone()),
                )
            })
            .collect();
        Arc::new(CaseExpr::try_new(None, when_then, Some(lit(false))).unwrap())
    }

    struct Applied {
        num_lookups: usize,
        num_residual_filters: usize,
        num_quads: usize,
    }

    /// Applies the `filters` to the `scan`. Asserts that the scan finds the same quads as
    /// evaluating the filters for all quads, without duplicates.
    fn apply(mut scan: MemoryQuadScan, filters: &[Arc<dyn PhysicalExpr>]) -> Applied {
        let snapshot = snapshot();
        let quads = |scan: &MemoryQuadScan, filters: &[Arc<dyn PhysicalExpr>]| {
            let components = [QuadComponent::Subject, QuadComponent::Object];
            let mut builder =
                ProjectedQuadsBuilder::new(&components, 10_000, scan.schema());
            for quad in matching_quads(&snapshot, scan) {
                builder.append(quad);
            }
            let batch = filter_batch(builder.finish().unwrap(), filters).unwrap();
            let columns = batch
                .columns()
                .iter()
                .map(|column| {
                    let column = PLAIN_TERM_ENCODING
                        .try_new_array(Arc::clone(column))
                        .unwrap();
                    DefaultPlainTermDecoder::decode_terms(&column)
                        .map(|term| term.unwrap().to_string())
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            let mut rows = (0..batch.num_rows())
                .map(|row| (columns[0][row].clone(), columns[1][row].clone()))
                .collect::<Vec<_>>();
            rows.sort();
            rows
        };
        let expected = quads(&scan, filters);

        let dynamic_filters = filters
            .iter()
            .map(|filter| {
                let dynamic = DynamicFilterPhysicalExpr::new(
                    vec![column(SUBJECT), column(OBJECT)],
                    lit(true),
                );
                dynamic.update(Arc::clone(filter)).unwrap();
                Arc::new(dynamic)
            })
            .collect::<Vec<_>>();
        let residual = scan.apply_dynamic_filters(&dynamic_filters);
        let actual = quads(&scan, &residual);
        assert_eq!(actual, expected);
        Applied {
            num_lookups: scan.lookups.len(),
            num_residual_filters: residual.len(),
            num_quads: actual.len(),
        }
    }

    #[test]
    fn single_in_list_is_applied_without_residual_filter() {
        let applied = apply(
            scan(PatternConstants::default()),
            &[in_list(OBJECT, 10..160)],
        );
        assert_eq!(applied.num_lookups, 150);
        assert_eq!(applied.num_residual_filters, 0);
        assert_eq!(applied.num_quads, 450);
    }

    #[test]
    fn few_values_of_multiple_filters_are_all_looked_up() {
        let filters = [in_list(SUBJECT, 10..20), in_list(OBJECT, 10..13)];
        let applied = apply(scan(PatternConstants::default()), &filters);
        assert_eq!(applied.num_lookups, 30);
        assert_eq!(applied.num_residual_filters, 0);
        assert_eq!(applied.num_quads, 6);
    }

    #[test]
    fn multiple_filters_do_not_create_too_many_lookups() {
        // The lookups of both filters would be 150 * 140 = 21,000.
        let filters = [in_list(SUBJECT, 0..150), in_list(OBJECT, 0..140)];
        let applied = apply(scan(PatternConstants::default()), &filters);
        // The filter with fewer values is applied, regardless of the order.
        assert_eq!(applied.num_lookups, 140);
        assert_eq!(applied.num_residual_filters, 1);
        assert_eq!(applied.num_quads, 140 + 139 + 138);
    }

    #[test]
    fn multiple_in_lists_of_a_filter_do_not_create_the_cross_product() {
        let filter = Arc::new(BinaryExpr::new(
            in_list(SUBJECT, 0..20),
            Operator::And,
            in_list(OBJECT, 0..10),
        ));
        let applied = apply(scan(PatternConstants::default()), &[filter]);
        assert_eq!(applied.num_lookups, 10);
        // The filter also restricts the subject.
        assert_eq!(applied.num_residual_filters, 1);
    }

    #[test]
    fn filter_on_constant_component_is_kept_as_residual_filter() {
        // For example, after the first filter has been applied to the subject.
        let filters = [in_list(SUBJECT, 0..10), in_list(SUBJECT, 5..20)];
        let applied = apply(scan(PatternConstants::default()), &filters);
        assert_eq!(applied.num_lookups, 10);
        assert_eq!(applied.num_residual_filters, 1);
        assert_eq!(applied.num_quads, 5 * 3);

        let constants = PatternConstants {
            subject: Some(node(3).into()),
            ..PatternConstants::default()
        };
        let applied = apply(scan(constants), &[in_list(SUBJECT, 5..20)]);
        assert_eq!(applied.num_lookups, 1);
        assert_eq!(applied.num_residual_filters, 1);
        assert_eq!(applied.num_quads, 0);
    }

    #[test]
    fn limit_does_not_depend_on_the_number_of_lookups_of_the_pattern() {
        // For example, the graphs of an active graph with many graphs.
        let mut scan = scan(PatternConstants::default());
        let graphs = std::iter::once(GraphName::DefaultGraph)
            .chain((0..19).map(|i| GraphName::from(node(i))));
        scan.lookups = graphs
            .map(|graph| PatternConstants {
                graph: Some(graph),
                ..scan.lookups[0].clone()
            })
            .collect();
        let applied = apply(scan, &[in_list(SUBJECT, 0..150)]);
        assert_eq!(applied.num_lookups, 20 * 150);
        assert_eq!(applied.num_residual_filters, 0);
    }

    #[test]
    fn filter_of_two_column_join_does_not_create_the_cross_product() {
        let applied = apply(scan(PatternConstants::default()), &[struct_in_list(0..150)]);
        assert!(applied.num_lookups <= 150, "{}", applied.num_lookups);
        // The lookups of a single column do not cover the filter.
        assert_eq!(applied.num_residual_filters, 1);
        assert_eq!(applied.num_quads, 150);
    }

    #[test]
    fn filter_of_partitioned_join_creates_at_most_one_lookup_per_key() {
        let partitions = [0..150, 150..300, 300..450, 450..600];
        let applied = apply(
            scan(PatternConstants::default()),
            &[partitioned_in_list(&partitions)],
        );
        assert!(applied.num_lookups <= 600, "{}", applied.num_lookups);
        assert_eq!(applied.num_residual_filters, 1);
        assert_eq!(applied.num_quads, 600 * 3);
    }
}
