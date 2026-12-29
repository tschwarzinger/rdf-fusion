use crate::construct::rewrite::compute_construct_schema;
use datafusion::common::{DFSchemaRef, plan_err};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use itertools::Itertools;
use rdf_fusion_common::{DFResult, TriplePattern};
use rdf_fusion_encoding::RdfFusionEncodings;
use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

/// A high-level SPARQL logical node representing a `CONSTRUCT` (or `DESCRIBE`) template
/// instantiation with duplicate removal.
///
/// Lowered by [`RdfFusionLoweringRule`](crate::lowering::RdfFusionLoweringRule) into either an
/// empty relation (when no template can produce valid triples) or a `Distinct` over a
/// [`SubstituteTripleTemplateNode`](crate::substitute::SubstituteTripleTemplateNode).
///
/// # Relevant Resources
/// - [SPARQL 1.1 - CONSTRUCT](https://www.w3.org/TR/sparql11-query/#construct)
#[derive(PartialEq, Eq, Hash)]
pub struct ConstructNode {
    /// The input plan producing SPARQL solutions.
    input: LogicalPlan,
    /// The SPARQL triple patterns forming the construct template.
    template: Vec<TriplePattern>,
    /// The output schema `(subject, predicate, object)`.
    schema: DFSchemaRef,
}

impl ConstructNode {
    /// Creates a new [`ConstructNode`].
    pub fn try_new(
        input: LogicalPlan,
        template: Vec<TriplePattern>,
        encodings: &RdfFusionEncodings,
    ) -> DFResult<Self> {
        let schema = compute_construct_schema(input.schema(), &template, encodings)?;
        Ok(Self {
            input,
            template,
            schema,
        })
    }

    /// Returns the input plan.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    /// Returns the triple patterns in the construct template.
    pub fn template(&self) -> &[TriplePattern] {
        &self.template
    }
}

impl fmt::Debug for ConstructNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl PartialOrd for ConstructNode {
    fn partial_cmp(&self, _other: &Self) -> Option<Ordering> {
        None
    }
}

impl UserDefinedLogicalNodeCore for ConstructNode {
    fn name(&self) -> &str {
        "Construct"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Construct: templates=[{}]",
            self.template.iter().format(", ")
        )
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> DFResult<Self> {
        if inputs.len() != 1 {
            return plan_err!(
                "Construct must have exactly one input, got {}.",
                inputs.len()
            );
        }
        if !exprs.is_empty() {
            return plan_err!("Construct expects no expressions, got {}.", exprs.len());
        }

        let input = inputs.swap_remove(0);
        if !self
            .input
            .schema()
            .logically_equivalent_names_and_types(input.schema())
        {
            return plan_err!(
                "Construct input schema changed incompatibly: expected {:?}, got {:?}.",
                self.input.schema(),
                input.schema()
            );
        }

        Ok(Self {
            input,
            template: self.template.clone(),
            schema: Arc::clone(&self.schema),
        })
    }
}
