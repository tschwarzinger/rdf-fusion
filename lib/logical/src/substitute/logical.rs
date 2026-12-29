use crate::expr::expr_data_type;
use datafusion::arrow::datatypes::{DataType, Field, Fields};
use datafusion::common::{DFSchema, DFSchemaRef, ScalarValue, plan_err};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use itertools::Itertools;
use rdf_fusion_common::quads::{COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_common::{BlankNode, DFResult};
use rdf_fusion_encoding::plain_term::{PlainTermEncoding, PlainTermScalar};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

/// A term (subject, predicate, or object) in a template of [`SubstituteTripleTemplateNode`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TripleTemplateTerm {
    /// A DataFusion expression evaluated against the input row.
    Expr(Expr),
    /// A fresh blank node generated once per input row, encoded as [`PlainTermEncoding`].
    ///
    /// All occurrences of the same [`BlankNode`] across the templates of a
    /// [`SubstituteTripleTemplateNode`] share the same generated blank node for a given input row.
    BlankNode(BlankNode),
}

impl TripleTemplateTerm {
    /// Returns the Arrow [`DataType`] produced by this term for `schema`.
    pub fn data_type(&self, schema: &DFSchema) -> DFResult<DataType> {
        match self {
            Self::Expr(expr) => expr_data_type(expr, schema),
            Self::BlankNode(_) => Ok(PlainTermEncoding::data_type()),
        }
    }
}

/// The subject, predicate, and object terms of a triple template.
pub type TripleTemplate = [TripleTemplateTerm; 3];

/// A low-level logical node that substitutes triple templates for each input row.
///
/// For each input row, the node emits one `(subject, predicate, object)` row per template. Rows
/// where any expression evaluates to `NULL` (an unbound variable) are dropped, so the output
/// columns are non-nullable. Duplicate removal is not performed by this node; callers that require
/// RDF graph set semantics (such as `CONSTRUCT`) place a `Distinct` above it.
///
/// Fresh blank nodes declared via [`TripleTemplateTerm::BlankNode`] are generated once per input
/// row per distinct blank node label and shared across all templates for that row.
///
/// The node does not check whether the subject is a literal or the predicate is not an IRI, as this
/// is not possible on object ids.
#[derive(PartialEq, Eq, Hash)]
pub struct SubstituteTripleTemplateNode {
    /// The input plan.
    input: LogicalPlan,
    /// The templates.
    templates: Vec<TripleTemplate>,
    /// The schema of the output.
    schema: DFSchemaRef,
}

impl SubstituteTripleTemplateNode {
    /// Creates a new [`SubstituteTripleTemplateNode`].
    ///
    /// # Errors
    ///
    /// Returns an error if there is no template or if the templates do not agree on the data type
    /// of the subject, predicate, or object.
    pub fn try_new(input: LogicalPlan, templates: Vec<TripleTemplate>) -> DFResult<Self> {
        let Some((first, others)) = templates.split_first() else {
            return plan_err!("SubstituteTripleTemplate requires at least one template.");
        };

        let data_types = template_data_types(first, input.schema())?;
        for template in others {
            let other_data_types = template_data_types(template, input.schema())?;
            if other_data_types != data_types {
                return plan_err!(
                    "The templates of SubstituteTripleTemplate have different data types: {data_types:?} and {other_data_types:?}."
                );
            }
        }

        Ok(Self {
            schema: compute_triple_schema(data_types)?,
            input,
            templates,
        })
    }

    /// Returns the input plan.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    /// Returns the templates.
    pub fn templates(&self) -> &[TripleTemplate] {
        &self.templates
    }
}

/// Creates a non-nullable schema with the columns `subject`, `predicate`, and `object`.
pub fn compute_triple_schema(data_types: [DataType; 3]) -> DFResult<DFSchemaRef> {
    let fields = [COL_SUBJECT, COL_PREDICATE, COL_OBJECT]
        .into_iter()
        .zip(data_types)
        .map(|(name, data_type)| Field::new(name, data_type, false))
        .collect::<Fields>();
    Ok(Arc::new(DFSchema::from_unqualified_fields(
        fields,
        HashMap::new(),
    )?))
}

fn template_data_types(
    [subject, predicate, object]: &TripleTemplate,
    schema: &DFSchema,
) -> DFResult<[DataType; 3]> {
    Ok([
        subject.data_type(schema)?,
        predicate.data_type(schema)?,
        object.data_type(schema)?,
    ])
}

impl fmt::Debug for SubstituteTripleTemplateNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl PartialOrd for SubstituteTripleTemplateNode {
    fn partial_cmp(&self, _other: &Self) -> Option<Ordering> {
        None
    }
}

impl UserDefinedLogicalNodeCore for SubstituteTripleTemplateNode {
    fn name(&self) -> &str {
        "SubstituteTripleTemplate"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        self.templates
            .iter()
            .flatten()
            .filter_map(|term| match term {
                TripleTemplateTerm::Expr(expr) => Some(expr.clone()),
                TripleTemplateTerm::BlankNode(_) => None,
            })
            .collect()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SubstituteTripleTemplate: templates=[{}]",
            self.templates.iter().format_with(", ", |template, f| {
                f(&format_args!(
                    "({})",
                    template.iter().map(FormattedTemplateTerm).format(", ")
                ))
            })
        )
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> DFResult<Self> {
        if inputs.len() != 1 {
            return plan_err!(
                "SubstituteTripleTemplate must have exactly one input, got {}.",
                inputs.len()
            );
        }

        let expected_exprs = self
            .templates
            .iter()
            .flatten()
            .filter(|term| matches!(term, TripleTemplateTerm::Expr(_)))
            .count();
        if exprs.len() != expected_exprs {
            return plan_err!(
                "SubstituteTripleTemplate expects {expected_exprs} expressions, got {}.",
                exprs.len()
            );
        }

        let mut exprs = exprs.into_iter();
        let templates = self
            .templates
            .iter()
            .map(|template| {
                std::array::from_fn(|i| match &template[i] {
                    TripleTemplateTerm::Expr(_) => TripleTemplateTerm::Expr(
                        exprs.next().expect("expression count was verified above"),
                    ),
                    TripleTemplateTerm::BlankNode(bnode) => {
                        TripleTemplateTerm::BlankNode(bnode.clone())
                    }
                })
            })
            .collect();
        Self::try_new(inputs.swap_remove(0), templates)
    }

    fn necessary_children_exprs(
        &self,
        _output_columns: &[usize],
    ) -> Option<Vec<Vec<usize>>> {
        // Only the columns that are referenced in `expressions` are necessary. They are added by
        // the optimizer.
        Some(vec![vec![]])
    }
}

/// Formats an encoded RDF term [`ScalarValue`] in Turtle/N-Triples syntax for explain output.
///
/// Returns `None` if `scalar` is not a recognized encoded RDF term scalar.
pub fn fmt_rdf_term_scalar(
    scalar: &ScalarValue,
    f: &mut fmt::Formatter<'_>,
) -> Option<fmt::Result> {
    if scalar.data_type() == PlainTermEncoding::data_type() {
        let plain_term = PlainTermScalar::new_unchecked(scalar.clone());
        return Some(match plain_term.as_term() {
            Ok(term) => write!(f, "{term}"),
            Err(_) => f.write_str("NULL"),
        });
    }
    if let ScalarValue::Utf8(Some(value)) = scalar {
        return Some(f.write_str(value));
    }
    None
}

/// Formats a [`TripleTemplateTerm`] for explain output, rendering encoded RDF term literals in
/// Turtle/N-Triples syntax instead of their raw Arrow struct representation.
struct FormattedTemplateTerm<'a>(&'a TripleTemplateTerm);

impl fmt::Display for FormattedTemplateTerm<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            TripleTemplateTerm::Expr(expr) => {
                if let Expr::Literal(scalar, _) = expr
                    && let Some(res) = fmt_rdf_term_scalar(scalar, f)
                {
                    return res;
                }
                write!(f, "{expr}")
            }
            TripleTemplateTerm::BlankNode(bnode) => write!(f, "{bnode}"),
        }
    }
}
