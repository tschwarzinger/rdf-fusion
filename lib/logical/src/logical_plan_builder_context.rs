use crate::ActiveGraph;
use crate::bgp::BgpNode;
use crate::paths::PropertyPathNode;
use crate::quad_pattern::QuadPatternNode;
use crate::{RdfFusionExprBuilderContext, RdfFusionLogicalPlanBuilder};
use datafusion::arrow::datatypes::{Field, Fields};
use datafusion::common::{DFSchema, DataFusionError, plan_err};
use datafusion::logical_expr::builder::project;
use datafusion::logical_expr::select_expr::SelectExpr;
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, LogicalPlanBuilder, UserDefinedLogicalNode, Values,
    col, lit,
};
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_common::{DFResult, NamedOrBlankNode};
use rdf_fusion_common::{
    GroundTerm, NamedNode, NamedNodePattern, PropertyPathExpression, Term, TermPattern,
    TermRef, ThinError, TriplePattern, Variable,
};
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_encoding::plain_term::encoders::DefaultPlainTermEncoder;
use rdf_fusion_encoding::{
    EncodingScalar, QuadStorageEncoding, RdfFusionEncodings, TermEncoder, TermEncoding,
};
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_extensions::functions::RdfFusionFunctionRegistryRef;
use std::collections::HashMap;
use std::sync::Arc;

/// The context that allows creating a [RdfFusionLogicalPlanBuilder].
#[derive(Debug, Clone)]
pub struct RdfFusionLogicalPlanBuilderContext {
    /// The RDF Fusion configuration.
    rdf_fusion_context: RdfFusionContextView,
}

impl RdfFusionLogicalPlanBuilderContext {
    /// Creates a new [RdfFusionLogicalPlanBuilder].
    pub fn new(rdf_fusion_context: RdfFusionContextView) -> Self {
        Self { rdf_fusion_context }
    }

    /// Returns a reference to the [RdfFusionFunctionRegistry](rdf_fusion_extensions::functions::RdfFusionFunctionRegistry)
    /// of the builder.
    pub fn registry(&self) -> &RdfFusionFunctionRegistryRef {
        self.rdf_fusion_context.functions()
    }

    /// Returns the [RdfFusionEncodings] of the builder.
    pub fn encodings(&self) -> &RdfFusionEncodings {
        self.rdf_fusion_context.encodings()
    }

    /// Returns the [QuadStorageEncoding] of the builder.
    pub fn storage_encoding(&self) -> &QuadStorageEncoding {
        self.rdf_fusion_context.storage_encoding()
    }

    /// Returns a new [RdfFusionExprBuilderContext].
    pub fn expr_builder_context_with_schema<'a>(
        &'a self,
        schema: &'a DFSchema,
    ) -> RdfFusionExprBuilderContext<'a> {
        RdfFusionExprBuilderContext::new(&self.rdf_fusion_context, schema)
    }

    /// Creates a new [RdfFusionLogicalPlanBuilder] with the given `plan`.
    #[allow(clippy::expect_used, reason = "Indicates programming error")]
    pub fn create(&self, plan: Arc<LogicalPlan>) -> RdfFusionLogicalPlanBuilder {
        RdfFusionLogicalPlanBuilder::new(self.clone(), plan)
    }

    /// Creates a new [RdfFusionLogicalPlanBuilder] that matches Quads.
    ///
    /// The `active_graph` dictates which graphs should be considered, while the optional constants
    /// (`subject`, `predicate`, `object`) allow filtering the resulting solution sequence.
    ///
    /// This does not allow you to bind values to variables. See [Self::create_pattern] for
    /// this purpose.
    #[allow(clippy::expect_used, reason = "Indicates programming error")]
    pub fn create_matching_quads(
        &self,
        active_graph: ActiveGraph,
        subject: Option<NamedOrBlankNode>,
        predicate: Option<NamedNode>,
        object: Option<Term>,
    ) -> RdfFusionLogicalPlanBuilder {
        let partial_quads = self.create_pattern_node_from_constants(
            active_graph,
            subject.clone(),
            predicate.clone(),
            object.clone(),
        );
        let filled_quads =
            Self::fill_quads_with_constants(partial_quads, subject, predicate, object)
                .expect("Variables are fixed, Terms are encodable");

        RdfFusionLogicalPlanBuilder::new(self.clone(), Arc::new(filled_quads))
    }

    /// Creates a pattern node for the constant values provided.
    ///
    /// If a constant is `None`, the default name of the column (e.g., `?subject`) is used for the
    /// pattern.
    fn create_pattern_node_from_constants(
        &self,
        active_graph: ActiveGraph,
        subject: Option<NamedOrBlankNode>,
        predicate: Option<NamedNode>,
        object: Option<Term>,
    ) -> QuadPatternNode {
        let triple_pattern = TriplePattern {
            subject: subject.map_or_else(
                || TermPattern::Variable(Variable::new_unchecked(COL_SUBJECT)),
                |s| TermPattern::from(Term::from(s)),
            ),
            predicate: predicate.map_or_else(
                || NamedNodePattern::Variable(Variable::new_unchecked(COL_PREDICATE)),
                NamedNodePattern::from,
            ),
            object: object.map_or_else(
                || TermPattern::Variable(Variable::new_unchecked(COL_OBJECT)),
                TermPattern::from,
            ),
        };

        QuadPatternNode::new_with_blank_nodes_as_filter(
            self.storage_encoding().clone(),
            active_graph,
            Some(Variable::new_unchecked(COL_GRAPH)),
            triple_pattern,
        )
    }

    /// Fills missing columns in the quads with the constants.
    fn fill_quads_with_constants(
        inner: QuadPatternNode,
        subject: Option<NamedOrBlankNode>,
        predicate: Option<NamedNode>,
        object: Option<Term>,
    ) -> DFResult<LogicalPlan> {
        let graph = col(COL_GRAPH);
        let subject = column_or_literal(subject, COL_SUBJECT)?;
        let predicate = column_or_literal(predicate, COL_PREDICATE)?;
        let object = column_or_literal(object, COL_OBJECT)?;

        let inner = LogicalPlan::Extension(Extension {
            node: Arc::new(inner),
        });

        project(
            inner,
            [graph, subject, predicate, object]
                .into_iter()
                .map(SelectExpr::from),
        )
    }

    /// Creates a new [RdfFusionLogicalPlanBuilder] that that returns a single empty solution.
    #[allow(clippy::expect_used)]
    pub fn create_empty_solution(&self) -> RdfFusionLogicalPlanBuilder {
        let plan = LogicalPlanBuilder::empty(true)
            .build()
            .expect("Empty can always be built");
        RdfFusionLogicalPlanBuilder::new(self.clone(), Arc::new(plan))
    }

    /// Creates a new [RdfFusionLogicalPlanBuilder] that holds the given VALUES as RDF terms.
    ///
    /// The [PlainTermEncoding](rdf_fusion_encoding::plain_term::PlainTermEncoding) is used for
    /// encoding the terms. Each variable's field is nullable if and only if at least one binding
    /// row has `None` (`UNDEF`) for that variable.
    pub fn create_values(
        &self,
        variables: &[Variable],
        bindings: &[Vec<Option<GroundTerm>>],
    ) -> DFResult<RdfFusionLogicalPlanBuilder> {
        for solution in bindings {
            if solution.len() != variables.len() {
                return plan_err!(
                    "VALUES row has {} values, expected {}",
                    solution.len(),
                    variables.len()
                );
            }
        }

        let fields = variables
            .iter()
            .enumerate()
            .map(|(idx, v)| {
                let nullable = bindings.iter().any(|row| row[idx].is_none());
                Field::new(
                    v.as_str(),
                    PLAIN_TERM_ENCODING.data_type().clone(),
                    nullable,
                )
            })
            .collect::<Fields>();
        let schema = DFSchema::from_unqualified_fields(fields, HashMap::new())?;

        if bindings.is_empty() {
            let plan =
                LogicalPlan::EmptyRelation(datafusion::logical_expr::EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::new(schema),
                });
            return Ok(RdfFusionLogicalPlanBuilder::new(
                self.clone(),
                Arc::new(plan),
            ));
        }

        let mut rows = Vec::new();
        for solution in bindings {
            let mut row = Vec::new();
            for term in solution {
                let literal = DefaultPlainTermEncoder
                    .encode_term(match term {
                        None => ThinError::expected(),
                        Some(term) => Ok(match term {
                            GroundTerm::NamedNode(nn) => TermRef::NamedNode(nn.as_ref()),
                            GroundTerm::Literal(lit) => TermRef::Literal(lit.as_ref()),
                        }),
                    })?
                    .into_scalar_value();
                row.push(lit(literal));
            }
            rows.push(row);
        }

        let values_node = LogicalPlan::Values(Values {
            schema: Arc::new(schema),
            values: rows,
        });
        Ok(RdfFusionLogicalPlanBuilder::new(
            self.clone(),
            Arc::new(values_node),
        ))
    }

    /// Creates a new [RdfFusionLogicalPlanBuilder] that matches the given basic graph pattern
    /// and returns all solutions.
    ///
    /// # Relevant Specifications
    /// - [SPARQL 1.1 - Basic Graph Patterns](https://www.w3.org/TR/sparql11-query/#BasicGraphPatterns)
    pub fn create_bgp(
        &self,
        active_graph: &ActiveGraph,
        graph_variables: Option<&Variable>,
        patterns: &[TriplePattern],
    ) -> DFResult<RdfFusionLogicalPlanBuilder> {
        if patterns.is_empty() {
            return Ok(self.create_empty_solution());
        }

        let mut logical_patterns = Vec::with_capacity(patterns.len());
        for p in patterns {
            let quads = QuadPatternNode::new(
                self.storage_encoding().clone(),
                active_graph.clone(),
                graph_variables.cloned(),
                p.clone(),
            );
            logical_patterns.push(LogicalPlan::Extension(Extension {
                node: Arc::new(quads),
            }));
        }

        if logical_patterns.len() == 1 {
            return Ok(RdfFusionLogicalPlanBuilder::new(
                self.clone(),
                Arc::new(logical_patterns.pop().expect("Len is 1")),
            ));
        }

        let bgp_node = BgpNode::try_new(logical_patterns, vec![], None, vec![])?;
        Ok(RdfFusionLogicalPlanBuilder::new(
            self.clone(),
            create_extension_plan(bgp_node),
        ))
    }

    /// Creates a new [RdfFusionLogicalPlanBuilder] that matches a single `pattern` on the
    /// `active_graph`.
    ///
    /// # Active Graph
    ///
    /// The `active_graph` is interpreted from the viewpoint of the quad store, not the query. This
    /// API does not have knowledge about RDF data sets and it is up to the user to correctly
    /// construct an [ActiveGraph] instance from the data set.
    ///
    /// See [ActiveGraph] for more detailed information.
    pub fn create_pattern(
        &self,
        active_graph: ActiveGraph,
        graph_variable: Option<Variable>,
        pattern: TriplePattern,
    ) -> RdfFusionLogicalPlanBuilder {
        let quads = QuadPatternNode::new(
            self.storage_encoding().clone(),
            active_graph,
            graph_variable,
            pattern,
        );
        RdfFusionLogicalPlanBuilder::new(self.clone(), create_extension_plan(quads))
    }

    /// Creates a new [RdfFusionLogicalPlanBuilder] from a SPARQL [PropertyPathExpression].
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Property Paths](https://www.w3.org/TR/sparql11-query/#propertypaths)
    pub fn create_property_path(
        &self,
        active_graph: ActiveGraph,
        graph_variable: Option<Variable>,
        path: PropertyPathExpression,
        subject: TermPattern,
        object: TermPattern,
    ) -> RdfFusionLogicalPlanBuilder {
        let node = PropertyPathNode::new(
            self.storage_encoding(),
            active_graph,
            graph_variable,
            subject,
            path,
            object,
        );
        RdfFusionLogicalPlanBuilder::new(self.clone(), create_extension_plan(node))
    }
}

/// Creates a `LogicalPlanBuilder` from a user-defined logical node.
fn create_extension_plan(
    node: impl UserDefinedLogicalNode + 'static,
) -> Arc<LogicalPlan> {
    Arc::new(LogicalPlan::Extension(Extension {
        node: Arc::new(node),
    }))
}

fn column_or_literal(term: Option<impl Into<Term>>, col_name: &str) -> DFResult<Expr> {
    Ok(term
        .map(|s| {
            Ok::<Expr, DataFusionError>(
                lit(PLAIN_TERM_ENCODING
                    .encode_term(Ok(s.into().as_ref()))?
                    .into_scalar_value())
                .alias(col_name),
            )
        })
        .transpose()?
        .unwrap_or_else(|| col(col_name)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdf_fusion_encoding::string::STRING_ENCODING;
    use rdf_fusion_encoding::typed_family::TypedFamilyEncoding;
    use rdf_fusion_functions::registry::DefaultRdfFusionFunctionRegistry;

    fn make_builder_context() -> RdfFusionLogicalPlanBuilderContext {
        let encodings = RdfFusionEncodings::new(
            Arc::clone(&PLAIN_TERM_ENCODING),
            Arc::new(TypedFamilyEncoding::default()),
            None,
            Arc::clone(&STRING_ENCODING),
        );
        let registry = Arc::new(DefaultRdfFusionFunctionRegistry::new(encodings.clone()));
        let ctx = RdfFusionContextView::new(
            registry,
            encodings,
            QuadStorageEncoding::PlainTerm,
        );
        RdfFusionLogicalPlanBuilderContext::new(ctx)
    }

    fn example_iri(local_name: &str) -> GroundTerm {
        GroundTerm::NamedNode(NamedNode::new_unchecked(format!(
            "http://example.org/{local_name}"
        )))
    }

    fn try_values_plan(
        variables: &[&str],
        rows: &[&[Option<&str>]],
    ) -> DFResult<LogicalPlan> {
        let ctx = make_builder_context();
        let vars: Vec<Variable> = variables
            .iter()
            .map(|name| Variable::new_unchecked(*name))
            .collect();
        let bindings: Vec<Vec<Option<GroundTerm>>> = rows
            .iter()
            .map(|row| row.iter().map(|value| value.map(example_iri)).collect())
            .collect();
        ctx.create_values(&vars, &bindings)?.build()
    }

    fn values_plan(variables: &[&str], rows: &[&[Option<&str>]]) -> LogicalPlan {
        try_values_plan(variables, rows).unwrap()
    }

    fn assert_field_nullability(plan: &LogicalPlan, expected: &[(&str, bool)]) {
        let actual: Vec<(&str, bool)> = plan
            .schema()
            .fields()
            .iter()
            .map(|field| (field.name().as_str(), field.is_nullable()))
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn create_values_non_nullable_when_no_undef() {
        let plan = values_plan(
            &["x", "y"],
            &[&[Some("a"), Some("b")], &[Some("c"), Some("d")]],
        );
        assert_field_nullability(&plan, &[("x", false), ("y", false)]);
    }

    #[test]
    fn create_values_mixed_nullability_per_column() {
        let plan = values_plan(
            &["x", "y", "z"],
            &[&[Some("a"), None, None], &[Some("c"), Some("d"), None]],
        );
        assert_field_nullability(&plan, &[("x", false), ("y", true), ("z", true)]);
    }

    #[test]
    fn create_values_empty_bindings_are_non_nullable() {
        let plan = values_plan(&["x", "y"], &[]);
        assert!(matches!(plan, LogicalPlan::EmptyRelation(_)));
        assert_field_nullability(&plan, &[("x", false), ("y", false)]);
    }

    #[test]
    fn create_values_empty_variables() {
        let empty_rows = values_plan(&[], &[]);
        assert_field_nullability(&empty_rows, &[]);

        let one_empty_row = values_plan(&[], &[&[]]);
        assert_field_nullability(&one_empty_row, &[]);
    }

    #[test]
    fn create_values_mismatched_row_length_errors() {
        let result = try_values_plan(&["x", "y"], &[&[Some("a")]]);
        assert!(result.is_err());
    }
}
