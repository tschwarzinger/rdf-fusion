use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, RecordBatch, StringBuilder,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::filter;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{
    ScalarValue, assert_eq_or_internal_err, internal_err, plan_err,
};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    apply_expression_roots,
};
use futures::{Stream, StreamExt};
use itertools::Itertools;
use rdf_fusion_common::quads::{COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_common::{BlankNode, DFResult};
use rdf_fusion_encoding::EncodingArray;
use rdf_fusion_encoding::plain_term::{PlainTermArray, PlainTermEncoding};
use rdf_fusion_logical::substitute::fmt_rdf_term_scalar;
use std::collections::HashMap;
use std::fmt;
use std::fmt::Formatter;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

/// A physical term (subject, predicate, or object) in a template of
/// [`SubstituteTripleTemplateExec`].
#[derive(Debug, Clone)]
pub enum PhysicalTripleTemplateTerm {
    /// A physical expression evaluated against each input batch.
    Expr(Arc<dyn PhysicalExpr>),
    /// A fresh blank node generated once per input row, encoded as [`PlainTermEncoding`].
    ///
    /// All occurrences of the same [`BlankNode`] across the templates share the same generated
    /// blank node for a given input row.
    BlankNode(BlankNode),
}

impl PhysicalTripleTemplateTerm {
    /// Returns the Arrow [`DataType`] produced by this term for `input_schema`.
    pub fn data_type(&self, input_schema: &Schema) -> DFResult<DataType> {
        match self {
            Self::Expr(expr) => expr.data_type(input_schema),
            Self::BlankNode(_) => Ok(PlainTermEncoding::data_type()),
        }
    }
}

/// The subject, predicate, and object physical terms of a triple template.
pub type TriplePhysicalTemplate = [PhysicalTripleTemplateTerm; 3];

/// Substitutes triple templates for each input row.
///
/// For each input batch, the operator emits (at most) one batch per template, dropping rows where
/// any term evaluates to `NULL`. Fresh blank nodes declared via
/// [`PhysicalTripleTemplateTerm::BlankNode`] are generated once per input row per distinct label
/// and shared across all templates for that row. Each partition is processed independently;
/// duplicate removal is handled by a subsequent `Distinct` / `AggregateExec` operator.
///
/// See [`SubstituteTripleTemplateNode`](rdf_fusion_logical::substitute::SubstituteTripleTemplateNode)
/// for the semantics.
#[derive(Debug, Clone)]
pub struct SubstituteTripleTemplateExec {
    /// The input plan.
    input: Arc<dyn ExecutionPlan>,
    /// The templates.
    templates: Arc<[TriplePhysicalTemplate]>,
    /// The execution properties of this operator.
    properties: Arc<PlanProperties>,
    /// The execution metrics of this operator.
    metrics: ExecutionPlanMetricsSet,
}

impl SubstituteTripleTemplateExec {
    /// Creates a new [`SubstituteTripleTemplateExec`].
    ///
    /// # Errors
    ///
    /// Returns an error if `templates` is empty or if the templates do not agree on the data type
    /// of the subject, predicate, or object.
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        templates: Vec<TriplePhysicalTemplate>,
    ) -> DFResult<Self> {
        let Some((first, others)) = templates.split_first() else {
            return plan_err!(
                "SubstituteTripleTemplateExec requires at least one template."
            );
        };

        let input_schema = input.schema();
        let data_types = template_data_types(first, &input_schema)?;
        for template in others {
            let other_data_types = template_data_types(template, &input_schema)?;
            if other_data_types != data_types {
                return plan_err!(
                    "The templates of SubstituteTripleTemplateExec have different data types: {data_types:?} and {other_data_types:?}."
                );
            }
        }

        let fields = [COL_SUBJECT, COL_PREDICATE, COL_OBJECT]
            .into_iter()
            .zip(data_types)
            .map(|(name, data_type)| Field::new(name, data_type, false))
            .collect::<Vec<_>>();

        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::new(Schema::new(fields))),
            Partitioning::UnknownPartitioning(
                input.output_partitioning().partition_count(),
            ),
            input.pipeline_behavior(),
            input.boundedness(),
        );
        Ok(Self {
            input,
            templates: templates.into(),
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

fn template_data_types(
    [subject, predicate, object]: &TriplePhysicalTemplate,
    schema: &Schema,
) -> DFResult<[DataType; 3]> {
    Ok([
        subject.data_type(schema)?,
        predicate.data_type(schema)?,
        object.data_type(schema)?,
    ])
}

impl DisplayAs for SubstituteTripleTemplateExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "SubstituteTripleTemplateExec: templates=[{}]",
                    self.templates.iter().format_with(", ", |template, f| {
                        f(&format_args!(
                            "({})",
                            template
                                .iter()
                                .map(FormattedPhysicalTemplateTerm)
                                .format(", ")
                        ))
                    })
                )
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "templates={}", self.templates.len())
            }
        }
    }
}

/// Formats a [`PhysicalTripleTemplateTerm`] for explain output, rendering encoded RDF term
/// literals in Turtle/N-Triples syntax instead of their raw Arrow struct representation.
struct FormattedPhysicalTemplateTerm<'a>(&'a PhysicalTripleTemplateTerm);

impl fmt::Display for FormattedPhysicalTemplateTerm<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self.0 {
            PhysicalTripleTemplateTerm::Expr(expr) => {
                if let Some(literal) = expr.downcast_ref::<Literal>()
                    && let Some(res) = fmt_rdf_term_scalar(literal.value(), f)
                {
                    return res;
                }
                write!(f, "{expr}")
            }
            PhysicalTripleTemplateTerm::BlankNode(bnode) => write!(f, "{bnode}"),
        }
    }
}

impl ExecutionPlan for SubstituteTripleTemplateExec {
    fn name(&self) -> &str {
        "SubstituteTripleTemplateExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        apply_expression_roots(
            self.templates
                .iter()
                .flatten()
                .filter_map(|term| match term {
                    PhysicalTripleTemplateTerm::Expr(expr) => Some(expr),
                    PhysicalTripleTemplateTerm::BlankNode(_) => None,
                }),
            f,
        )
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        assert_eq_or_internal_err!(
            children.len(),
            1,
            "SubstituteTripleTemplateExec wrong number of children"
        );
        Ok(Arc::new(Self::try_new(
            children.swap_remove(0),
            self.templates.to_vec(),
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let schema = self.schema();
        let (templates, num_bnodes) = create_templates(&self.templates);
        Ok(Box::pin(SubstituteTripleTemplateStream {
            templates,
            input: self.input.execute(partition, context)?,
            schema,
            current: None,
            current_bnodes: vec![None; num_bnodes],
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// A term (i.e., the subject, predicate, or object) of a template.
enum TemplateTerm {
    /// The term depends on the input.
    Expr(Arc<dyn PhysicalExpr>),
    /// The term is the same for all rows.
    Constant {
        value: ScalarValue,
        /// An array that repeats `value`, which is reused for multiple batches.
        array: Option<ArrayRef>,
    },
    /// A fresh blank node generated once per input row, indexed into
    /// [`SubstituteTripleTemplateStream::current_bnodes`].
    BlankNode(usize),
}

impl TemplateTerm {
    /// Returns an array that contains the constant `num_rows` times.
    fn repeat(
        value: &ScalarValue,
        array: &mut Option<ArrayRef>,
        num_rows: usize,
    ) -> DFResult<ArrayRef> {
        let array = match array {
            Some(array) if array.len() >= num_rows => array,
            _ => array.insert(value.to_array_of_size(num_rows)?),
        };
        Ok(array.slice(0, num_rows))
    }
}

/// Creates the [`TemplateTerm`]s for `templates`, dropping any template that contains a null
/// constant (which can never produce a valid triple), and returns the number of distinct blank
/// node labels referenced by the surviving templates.
fn create_templates(
    templates: &[TriplePhysicalTemplate],
) -> (Vec<[TemplateTerm; 3]>, usize) {
    let mut bnode_ids: HashMap<&BlankNode, usize> = HashMap::new();

    let converted = templates
        .iter()
        .filter(|template| {
            !template.iter().any(|term| match term {
                PhysicalTripleTemplateTerm::Expr(expr) => expr
                    .downcast_ref::<Literal>()
                    .is_some_and(|literal| literal.value().is_null()),
                PhysicalTripleTemplateTerm::BlankNode(_) => false,
            })
        })
        .map(|template| {
            std::array::from_fn(|position| match &template[position] {
                PhysicalTripleTemplateTerm::Expr(expr) => {
                    match expr.downcast_ref::<Literal>() {
                        Some(literal) => TemplateTerm::Constant {
                            value: literal.value().clone(),
                            array: None,
                        },
                        None => TemplateTerm::Expr(Arc::clone(expr)),
                    }
                }
                PhysicalTripleTemplateTerm::BlankNode(bnode) => {
                    let next_id = bnode_ids.len();
                    let id = *bnode_ids.entry(bnode).or_insert(next_id);
                    TemplateTerm::BlankNode(id)
                }
            })
        })
        .collect();

    (converted, bnode_ids.len())
}

/// Generates `num_rows` fresh blank nodes encoded as a [`PlainTermArray`].
fn generate_blank_nodes(num_rows: usize) -> ArrayRef {
    let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 32);
    for _ in 0..num_rows {
        builder.append_value(BlankNode::default().as_str());
    }
    PlainTermArray::new_blank_nodes(builder.finish()).into_array_ref()
}

struct SubstituteTripleTemplateStream {
    input: SendableRecordBatchStream,
    schema: SchemaRef,
    templates: Vec<[TemplateTerm; 3]>,
    /// The current input batch and the index of the template that must be instantiated next.
    current: Option<(RecordBatch, usize)>,
    /// Lazily generated blank node arrays (length `batch.num_rows()`) for the current input batch,
    /// indexed by blank node id. Cleared whenever a new input batch is loaded.
    current_bnodes: Vec<Option<ArrayRef>>,
    metrics: BaselineMetrics,
}

impl SubstituteTripleTemplateStream {
    /// Instantiates the template with the given index for all rows of `input`, dropping rows where
    /// any term evaluates to `NULL`.
    fn instantiate(
        &mut self,
        input: &RecordBatch,
        index: usize,
    ) -> DFResult<Option<RecordBatch>> {
        let template = &mut self.templates[index];

        // Evaluate input-dependent expressions first so we can bail out early when all rows are
        // NULL (avoiding blank node generation and constant materialization).
        let mut columns: [Option<ArrayRef>; 3] = Default::default();
        for (column, term) in columns.iter_mut().zip(template.iter()) {
            if let TemplateTerm::Expr(expr) = term {
                *column = Some(expr.evaluate(input)?.into_array(input.num_rows())?);
            }
        }

        let nulls = columns.iter().flatten().fold(None, |nulls, column| {
            NullBuffer::union(nulls.as_ref(), column.logical_nulls().as_ref())
        });
        let mut num_rows = input.num_rows();
        if let Some(nulls) = &nulls
            && nulls.null_count() == num_rows
        {
            return Ok(None);
        }

        // Populate blank node columns (aligned to the full input batch so the same blank node
        // instance is shared across all templates for a given input row) before filtering nulls.
        for (column, term) in columns.iter_mut().zip(template.iter()) {
            if let TemplateTerm::BlankNode(id) = *term {
                let array = self.current_bnodes[id]
                    .get_or_insert_with(|| generate_blank_nodes(input.num_rows()));
                *column = Some(Arc::clone(array));
            }
        }

        if let Some(nulls) = nulls.filter(|nulls| nulls.null_count() > 0) {
            let is_bound = BooleanArray::new(nulls.into_inner(), None);
            num_rows = filter_columns(&mut columns, &is_bound)?;
        }

        let columns = columns
            .into_iter()
            .zip(template)
            .map(|(column, term)| match (column, term) {
                (Some(column), _) => Ok(column),
                (None, TemplateTerm::Constant { value, array }) => {
                    TemplateTerm::repeat(value, array, num_rows)
                }
                (None, TemplateTerm::Expr(_) | TemplateTerm::BlankNode(_)) => {
                    internal_err!("Expressions and blank nodes have been evaluated above")
                }
            })
            .collect::<DFResult<Vec<_>>>()?;
        Ok(Some(RecordBatch::try_new(
            Arc::clone(&self.schema),
            columns,
        )?))
    }
}

/// Filters `columns` and returns the number of remaining rows.
fn filter_columns(
    columns: &mut [Option<ArrayRef>; 3],
    mask: &BooleanArray,
) -> DFResult<usize> {
    for column in columns.iter_mut().flatten() {
        *column = filter(column, mask)?;
    }
    Ok(mask.true_count())
}

impl Stream for SubstituteTripleTemplateStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        loop {
            let Some((batch, index)) = self.current.take() else {
                match ready!(self.input.poll_next_unpin(cx)) {
                    Some(Ok(batch)) => {
                        if batch.num_rows() > 0 && !self.templates.is_empty() {
                            self.current_bnodes.fill(None);
                            self.current = Some((batch, 0));
                        }
                        continue;
                    }
                    Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                    None => {
                        self.metrics.done();
                        return Poll::Ready(None);
                    }
                }
            };

            let elapsed_compute = self.metrics.elapsed_compute().clone();
            let timer = elapsed_compute.timer();
            let result = self.instantiate(&batch, index);
            timer.done();

            if index + 1 < self.templates.len() {
                self.current = Some((batch, index + 1));
            }
            match result {
                Ok(None) => {}
                Ok(Some(triples)) => {
                    return Poll::Ready(Some(Ok(triples).record_output(&self.metrics)));
                }
                Err(error) => return Poll::Ready(Some(Err(error))),
            }
        }
    }
}

impl RecordBatchStream for SubstituteTripleTemplateStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::{col, lit};
    use datafusion::physical_plan::collect;
    use rdf_fusion_encoding::TermEncoding;
    use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
    use std::collections::HashSet;

    fn expr_term(expr: Arc<dyn PhysicalExpr>) -> PhysicalTripleTemplateTerm {
        PhysicalTripleTemplateTerm::Expr(expr)
    }

    fn bnode_term(label: &str) -> PhysicalTripleTemplateTerm {
        PhysicalTripleTemplateTerm::BlankNode(BlankNode::new_unchecked(label))
    }

    #[tokio::test]
    async fn drops_nulls_and_extends_cached_constants() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));
        // The second batch is larger than the first one, so cached constants must be extended.
        let batches = vec![
            create_batch(&schema, vec![Some(1)], vec![Some(10)]),
            create_batch(
                &schema,
                vec![Some(2), Some(2), None],
                vec![None, None, None],
            ),
            create_batch(&schema, vec![Some(3), None], vec![Some(30), Some(40)]),
        ];
        let input =
            MemorySourceConfig::try_new_exec(&[batches], Arc::clone(&schema), None)
                .unwrap();

        let a = || expr_term(col("a", &schema).unwrap());
        let b = || expr_term(col("b", &schema).unwrap());
        let constant = |value| expr_term(lit(ScalarValue::Int32(Some(value))));
        let exec = SubstituteTripleTemplateExec::try_new(
            input,
            vec![[a(), constant(100), b()], [a(), constant(200), a()]],
        )
        .unwrap();

        let result = collect(Arc::new(exec), Arc::new(TaskContext::default()))
            .await
            .unwrap();
        assert_eq!(
            pretty_format_batches(&result).unwrap().to_string(),
            "\
+---------+-----------+--------+
| subject | predicate | object |
+---------+-----------+--------+
| 1       | 100       | 10     |
| 1       | 200       | 1      |
| 2       | 200       | 2      |
| 2       | 200       | 2      |
| 3       | 100       | 30     |
| 3       | 200       | 3      |
+---------+-----------+--------+"
        );
    }

    #[tokio::test]
    async fn preserves_multiple_partitions() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let p0 = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![Some(1), None]))],
            )
            .unwrap(),
        ];
        let p1 = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![Some(2), Some(3)]))],
            )
            .unwrap(),
        ];
        let input =
            MemorySourceConfig::try_new_exec(&[p0, p1], Arc::clone(&schema), None)
                .unwrap();

        let a = || expr_term(col("a", &schema).unwrap());
        let constant = |value| expr_term(lit(ScalarValue::Int32(Some(value))));
        let exec = Arc::new(
            SubstituteTripleTemplateExec::try_new(input, vec![[a(), constant(10), a()]])
                .unwrap(),
        );
        assert_eq!(exec.properties().output_partitioning().partition_count(), 2);

        let result = collect(exec, Arc::new(TaskContext::default()))
            .await
            .unwrap();
        let total_rows: usize = result.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3);
    }

    #[tokio::test]
    async fn drops_templates_with_null_constant() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![Some(1), Some(2)]))],
        )
        .unwrap();
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)
                .unwrap();

        let a = || expr_term(col("a", &schema).unwrap());
        let null = || expr_term(lit(ScalarValue::Int32(None)));
        let constant = |value| expr_term(lit(ScalarValue::Int32(Some(value))));
        let exec = SubstituteTripleTemplateExec::try_new(
            input,
            vec![[a(), null(), a()], [a(), constant(10), a()]],
        )
        .unwrap();

        let result = collect(Arc::new(exec), Arc::new(TaskContext::default()))
            .await
            .unwrap();
        assert_eq!(
            pretty_format_batches(&result).unwrap().to_string(),
            "\
+---------+-----------+--------+
| subject | predicate | object |
+---------+-----------+--------+
| 1       | 10        | 1      |
| 2       | 10        | 2      |
+---------+-----------+--------+"
        );
    }

    #[tokio::test]
    async fn shares_blank_nodes_across_templates_with_null_filtering() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));
        // Row 0: a=1, b=10 (survives both templates)
        // Row 1: a=2, b=None (dropped in template 0, survives template 1)
        // Row 2: a=3, b=30 (survives both templates)
        let batch = create_batch(
            &schema,
            vec![Some(1), Some(2), Some(3)],
            vec![Some(10), None, Some(30)],
        );
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)
                .unwrap();

        let a = || expr_term(col("a", &schema).unwrap());
        let b = || expr_term(col("b", &schema).unwrap());
        let constant = |value| expr_term(lit(ScalarValue::Int32(Some(value))));
        let exec = SubstituteTripleTemplateExec::try_new(
            input,
            vec![
                [bnode_term("n"), constant(1), b()],
                [bnode_term("n"), constant(2), a()],
            ],
        )
        .unwrap();

        let result = collect(Arc::new(exec), Arc::new(TaskContext::default()))
            .await
            .unwrap();
        assert_eq!(result.len(), 2);

        let extract_bnode_values = |batch: &RecordBatch| -> Vec<String> {
            let array = PLAIN_TERM_ENCODING
                .try_new_array(Arc::clone(batch.column(0)))
                .unwrap();
            let parts = array.as_parts();
            (0..batch.num_rows())
                .map(|i| parts.value.value(i).to_owned())
                .collect()
        };

        let t0_bnodes = extract_bnode_values(&result[0]);
        let t1_bnodes = extract_bnode_values(&result[1]);
        assert_eq!(t0_bnodes.len(), 2);
        assert_eq!(t1_bnodes.len(), 3);
        // Template 0 kept rows 0 and 2, which must share the exact same blank nodes as rows 0 and
        // 2 of template 1.
        assert_eq!(t0_bnodes[0], t1_bnodes[0]);
        assert_eq!(t0_bnodes[1], t1_bnodes[2]);
        // All three input rows received distinct blank nodes.
        let unique: HashSet<_> = t1_bnodes.iter().collect();
        assert_eq!(unique.len(), 3);
    }

    #[test]
    fn rejects_mismatched_template_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
        ]));
        let input =
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)
                .unwrap();

        let a = || expr_term(col("a", &schema).unwrap());
        let s = || expr_term(col("s", &schema).unwrap());
        let err = SubstituteTripleTemplateExec::try_new(
            input,
            vec![[a(), a(), a()], [a(), a(), s()]],
        )
        .unwrap_err();
        assert!(err.to_string().contains("different data types"), "{err}");
    }

    fn create_batch(
        schema: &SchemaRef,
        a: Vec<Option<i32>>,
        b: Vec<Option<i32>>,
    ) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![Arc::new(Int32Array::from(a)), Arc::new(Int32Array::from(b))],
        )
        .unwrap()
    }
}
