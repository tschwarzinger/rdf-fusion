use crate::logical_plan_builder_context::RdfFusionLogicalPlanBuilderContext;
use crate::paths::kleene_plus::KleenePlusClosureNode;
use crate::paths::{
    COL_PATH_GRAPH, COL_PATH_SOURCE, COL_PATH_TARGET, PATH_TABLE_DFSCHEMA,
    PropertyPathNode,
};
use crate::patterns::{PatternNode, lower_pattern_nodes};
use crate::{ActiveGraph, RdfFusionExprBuilderContext};
use datafusion::common::{Column, JoinType, NullEquality, plan_datafusion_err};
use datafusion::logical_expr::{
    EmptyRelation, Expr, Extension, LogicalPlan, LogicalPlanBuilder, Values, col, lit,
};
use datafusion::prelude::{and, not, or};
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_common::{
    DFResult, NamedNode, NamedNodePattern, PropertyPathExpression, Term, TermPattern,
    TermRef, ThinError, TriplePattern, Variable,
};
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_encoding::{EncodingScalar, QuadStorageEncoding};
use rdf_fusion_extensions::RdfFusionContextView;
use std::sync::Arc;

/// Whether a property path endpoint is a fixed RDF term (IRI or literal) or a variable.
///
/// In SPARQL 1.1 property path semantics, `ZeroLengthPath` (and therefore `*` and `?`) behaves
/// differently depending on whether its endpoints are fixed RDF terms or variables:
/// - Two variables only match terms that appear as subject or object in the active graph.
/// - A fixed term matches itself even if it does not appear in the active graph.
/// - Two fixed terms match if and only if they are the same RDF term (`sameTerm`).
#[derive(Clone, Debug)]
enum PathEndpoint {
    /// A fixed RDF term (IRI or literal) in the query pattern.
    Fixed(Term),
    /// An unbound endpoint (a variable, blank node, or intermediate join variable).
    Variable,
}

impl PathEndpoint {
    fn from_term_pattern(pattern: &TermPattern) -> Self {
        match pattern {
            TermPattern::NamedNode(nn) => Self::Fixed(Term::NamedNode(nn.clone())),
            TermPattern::Literal(lit) => Self::Fixed(Term::Literal(lit.clone())),
            TermPattern::Variable(_) | TermPattern::BlankNode(_) => Self::Variable,
        }
    }

    fn is_fixed(&self) -> bool {
        matches!(self, Self::Fixed(_))
    }
}

/// The lowering of a [PropertyPathNode] into a regular logical plan.
struct PropertyPathLowering<'a> {
    /// The RDF Fusion configuration.
    context: &'a RdfFusionContextView,
}

/// Rewrites a [PropertyPathNode] into a regular logical plan.
pub(crate) fn rewrite_property_path_node(
    node: &PropertyPathNode,
    context: &RdfFusionContextView,
) -> DFResult<LogicalPlan> {
    PropertyPathLowering::new(context).rewrite_property_path_node(node)
}

impl<'a> PropertyPathLowering<'a> {
    /// Creates a new [PropertyPathLowering].
    fn new(context: &'a RdfFusionContextView) -> Self {
        Self { context }
    }

    /// Rewrites a [PropertyPathNode] into a regular logical plan.
    fn rewrite_property_path_node(
        &self,
        node: &PropertyPathNode,
    ) -> DFResult<LogicalPlan> {
        let inf = PropertyPathLoweringInformation {
            disallow_cross_graph_paths: node.graph_name_var().is_some(),
            active_graph: node.active_graph().clone(),
        };
        let source = PathEndpoint::from_term_pattern(node.subject());
        let target = PathEndpoint::from_term_pattern(node.object());
        let query =
            self.rewrite_property_path_expression(&inf, node.path(), &source, &target)?;

        let logical_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(PatternNode::try_new(
                query.build()?,
                vec![
                    node.graph_name_var()
                        .map(|v| TermPattern::Variable(v.clone())),
                    node.subject().clone().into(),
                    node.object().clone().into(),
                ],
            )?),
        });

        // Fully lower the produced plan, including any nested [PatternNode]s.
        lower_pattern_nodes(logical_plan, self.context)
    }

    /// The resulting query always has columns `_graph`, `_source`, and `_target` matching
    /// [PATH_TABLE_DFSCHEMA].
    fn rewrite_property_path_expression(
        &self,
        inf: &PropertyPathLoweringInformation,
        path: &PropertyPathExpression,
        source: &PathEndpoint,
        target: &PathEndpoint,
    ) -> DFResult<LogicalPlanBuilder> {
        match path {
            PropertyPathExpression::NamedNode(node) => self.rewrite_named_node(inf, node),
            PropertyPathExpression::Reverse(inner) => {
                self.rewrite_reverse(inf, inner, source, target)
            }
            PropertyPathExpression::Sequence(lhs, rhs) => {
                self.rewrite_sequence(inf, lhs, rhs, source, target)
            }
            PropertyPathExpression::Alternative(lhs, rhs) => {
                self.rewrite_alternative(inf, lhs, rhs, source, target)
            }
            PropertyPathExpression::ZeroOrMore(inner) => {
                self.rewrite_zero_or_more(inf, inner, source, target)
            }
            PropertyPathExpression::OneOrMore(inner) => {
                self.rewrite_one_or_more(inf, inner, source, target)
            }
            PropertyPathExpression::ZeroOrOne(inner) => {
                self.rewrite_zero_or_one(inf, inner, source, target)
            }
            PropertyPathExpression::NegatedPropertySet(inner) => {
                self.rewrite_negated_property_set(inf, inner)
            }
        }
    }

    /// Rewrites a named node path to scanning the quads relation and checking whether the predicate
    /// matches the given `node`.
    fn rewrite_named_node(
        &self,
        inf: &PropertyPathLoweringInformation,
        node: &NamedNode,
    ) -> DFResult<LogicalPlanBuilder> {
        let filter = RdfFusionExprBuilderContext::new(
            self.context,
            &QuadStorageEncoding::PlainTerm.quad_schema(),
        )
        .try_create_builder(col(COL_PREDICATE))?
        .build_same_term_scalar(TermRef::from(node.as_ref()))?;
        self.scan_quads(inf, Some(filter))
    }

    /// Rewrites a negated property set to scanning the quads relation and checking whether the
    /// predicate does not match any of the given `nodes`.
    fn rewrite_negated_property_set(
        &self,
        inf: &PropertyPathLoweringInformation,
        nodes: &[NamedNode],
    ) -> DFResult<LogicalPlanBuilder> {
        let schema = QuadStorageEncoding::PlainTerm.quad_schema();
        let predicate_builder = RdfFusionExprBuilderContext::new(self.context, &schema)
            .try_create_builder(col(COL_PREDICATE))?;

        let test_expressions = nodes
            .iter()
            .map(|nn| {
                predicate_builder
                    .clone()
                    .build_same_term_scalar(TermRef::from(nn.as_ref()))
            })
            .collect::<DFResult<Vec<Expr>>>()?;
        let test_expression =
            test_expressions.into_iter().reduce(or).ok_or_else(|| {
                plan_datafusion_err!("The negated property set must not be empty")
            })?;

        self.scan_quads(inf, Some(not(test_expression)))?.distinct()
    }

    /// Reverses the inner path by swapping `source` and `target` as well as [COL_PATH_SOURCE]
    /// and [COL_PATH_TARGET].
    fn rewrite_reverse(
        &self,
        inf: &PropertyPathLoweringInformation,
        inner: &PropertyPathExpression,
        source: &PathEndpoint,
        target: &PathEndpoint,
    ) -> DFResult<LogicalPlanBuilder> {
        let inner = self.rewrite_property_path_expression(inf, inner, target, source)?;
        inner.project([
            col(COL_PATH_GRAPH),
            col(COL_PATH_TARGET).alias(COL_PATH_SOURCE),
            col(COL_PATH_SOURCE).alias(COL_PATH_TARGET),
        ])
    }

    /// Rewrites an alternative path to union over both.
    fn rewrite_alternative(
        &self,
        inf: &PropertyPathLoweringInformation,
        lhs: &PropertyPathExpression,
        rhs: &PropertyPathExpression,
        source: &PathEndpoint,
        target: &PathEndpoint,
    ) -> DFResult<LogicalPlanBuilder> {
        let lhs = self.rewrite_property_path_expression(inf, lhs, source, target)?;
        let rhs = self.rewrite_property_path_expression(inf, rhs, source, target)?;
        join_path_alternatives(lhs, rhs)
    }

    /// Rewrites a sequence by joining the [COL_PATH_TARGET] of the `lhs` to the [COL_PATH_SOURCE]
    /// of the `rhs` via a fresh intermediate variable endpoint.
    fn rewrite_sequence(
        &self,
        inf: &PropertyPathLoweringInformation,
        lhs: &PropertyPathExpression,
        rhs: &PropertyPathExpression,
        source: &PathEndpoint,
        target: &PathEndpoint,
    ) -> DFResult<LogicalPlanBuilder> {
        let lhs = self.rewrite_property_path_expression(
            inf,
            lhs,
            source,
            &PathEndpoint::Variable,
        )?;
        let rhs = self.rewrite_property_path_expression(
            inf,
            rhs,
            &PathEndpoint::Variable,
            target,
        )?;
        self.join_path_sequence(inf, lhs, rhs)
    }

    /// Rewrites a zero-or-more path (`inner*`) as the distinct union of zero-length paths and
    /// the Kleene-plus closure of `inner`.
    fn rewrite_zero_or_more(
        &self,
        inf: &PropertyPathLoweringInformation,
        inner: &PropertyPathExpression,
        source: &PathEndpoint,
        target: &PathEndpoint,
    ) -> DFResult<LogicalPlanBuilder> {
        let zero = self.zero_length_paths(inf, source, target)?;
        let repetition = self.kleene_plus_closure(inf, inner)?;
        join_path_alternatives(zero, repetition)?.distinct()
    }

    /// Rewrites a one-or-more path (`inner+`) using [KleenePlusClosureNode].
    ///
    /// When `inner` itself can match a zero-length path from a fixed endpoint not present in the
    /// graph (e.g., `:a (:p?)+ ?x`), we also union in the zero-length path for the fixed endpoint
    /// so the result matches SPARQL 1.1's `ALP` semantics.
    fn rewrite_one_or_more(
        &self,
        inf: &PropertyPathLoweringInformation,
        inner: &PropertyPathExpression,
        source: &PathEndpoint,
        target: &PathEndpoint,
    ) -> DFResult<LogicalPlanBuilder> {
        let repetition = self.kleene_plus_closure(inf, inner)?;
        if (source.is_fixed() || target.is_fixed())
            && is_nullable_with_fixed_endpoint(inner)
        {
            let zero = self.zero_length_paths(inf, source, target)?;
            join_path_alternatives(zero, repetition)?.distinct()
        } else {
            Ok(repetition)
        }
    }

    /// Builds a [KleenePlusClosureNode] over `inner` with unbound endpoints.
    fn kleene_plus_closure(
        &self,
        inf: &PropertyPathLoweringInformation,
        inner: &PropertyPathExpression,
    ) -> DFResult<LogicalPlanBuilder> {
        let inner = self.rewrite_property_path_expression(
            inf,
            inner,
            &PathEndpoint::Variable,
            &PathEndpoint::Variable,
        )?;

        // The kleene node currently only supports the plain term encoding.
        let builder_context =
            RdfFusionLogicalPlanBuilderContext::new(self.context.clone());
        let inner = builder_context
            .create(Arc::new(inner.build()?))
            .with_plain_terms()?
            .build()?;
        let node = KleenePlusClosureNode::try_new(inner, inf.disallow_cross_graph_paths)?;

        let builder = LogicalPlanBuilder::from(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }));
        Ok(builder)
    }

    /// Rewrites a zero-or-one path (`inner?`) as the distinct union of zero-length paths and
    /// `inner`.
    fn rewrite_zero_or_one(
        &self,
        inf: &PropertyPathLoweringInformation,
        inner: &PropertyPathExpression,
        source: &PathEndpoint,
        target: &PathEndpoint,
    ) -> DFResult<LogicalPlanBuilder> {
        let zero = self.zero_length_paths(inf, source, target)?;
        let one = self.rewrite_property_path_expression(inf, inner, source, target)?;
        join_path_alternatives(zero, one)?.distinct()
    }

    /// Evaluates SPARQL 1.1 `ZeroLengthPath(source, target)` according to whether the endpoints
    /// are fixed RDF terms or variables.
    fn zero_length_paths(
        &self,
        inf: &PropertyPathLoweringInformation,
        source: &PathEndpoint,
        target: &PathEndpoint,
    ) -> DFResult<LogicalPlanBuilder> {
        match (source, target) {
            (PathEndpoint::Variable, PathEndpoint::Variable) => {
                // Both endpoints are variables: match all subjects and objects in the active graph.
                // TODO: This must be optimized
                let subjects = self.scan_quads(inf, None)?.project([
                    col(COL_PATH_GRAPH).alias(COL_PATH_GRAPH),
                    col(COL_PATH_SOURCE).alias(COL_PATH_SOURCE),
                    col(COL_PATH_SOURCE).alias(COL_PATH_TARGET),
                ])?;
                let objects = self.scan_quads(inf, None)?.project([
                    col(COL_PATH_GRAPH).alias(COL_PATH_GRAPH),
                    col(COL_PATH_TARGET).alias(COL_PATH_SOURCE),
                    col(COL_PATH_TARGET).alias(COL_PATH_TARGET),
                ])?;
                subjects.union(objects.build()?)?.distinct()
            }
            (PathEndpoint::Fixed(term), PathEndpoint::Variable)
            | (PathEndpoint::Variable, PathEndpoint::Fixed(term)) => {
                self.constant_zero_length_path(inf, term)
            }
            (PathEndpoint::Fixed(lhs), PathEndpoint::Fixed(rhs)) => {
                if lhs == rhs {
                    self.constant_zero_length_path(inf, lhs)
                } else {
                    let plan = LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: PATH_TABLE_DFSCHEMA.clone(),
                    });
                    Ok(LogicalPlanBuilder::from(plan))
                }
            }
        }
    }

    /// Produces a zero-length path `(graph, term, term)` for a fixed RDF term without requiring
    /// `term` to exist in the active graph.
    fn constant_zero_length_path(
        &self,
        inf: &PropertyPathLoweringInformation,
        term: &Term,
    ) -> DFResult<LogicalPlanBuilder> {
        let term_scalar = PLAIN_TERM_ENCODING
            .encode_term(Ok(term.as_ref()))?
            .into_scalar_value();

        if inf.disallow_cross_graph_paths {
            self.scan_quads(inf, None)?
                .project([col(COL_PATH_GRAPH)])?
                .distinct()?
                .project([
                    col(COL_PATH_GRAPH),
                    lit(term_scalar.clone()).alias(COL_PATH_SOURCE),
                    lit(term_scalar).alias(COL_PATH_TARGET),
                ])
        } else {
            let null_graph = PLAIN_TERM_ENCODING
                .encode_term(ThinError::expected())?
                .into_scalar_value();
            let plan = LogicalPlan::Values(Values {
                schema: PATH_TABLE_DFSCHEMA.clone(),
                values: vec![vec![
                    lit(null_graph),
                    lit(term_scalar.clone()),
                    lit(term_scalar),
                ]],
            });
            Ok(LogicalPlanBuilder::from(plan))
        }
    }

    /// Creates a join that represents a sequence of two paths.
    fn join_path_sequence(
        &self,
        inf: &PropertyPathLoweringInformation,
        lhs: LogicalPlanBuilder,
        rhs: LogicalPlanBuilder,
    ) -> DFResult<LogicalPlanBuilder> {
        let lhs = lhs.alias("lhs")?;
        let rhs = rhs.alias("rhs")?;

        let join_schema = lhs.schema().join(rhs.schema())?;
        let expr_builder_root =
            RdfFusionExprBuilderContext::new(self.context, &join_schema);
        let filter = create_path_sequence_join_filter(inf, expr_builder_root)?;

        let join_result = lhs.join_detailed(
            rhs.build()?,
            JoinType::Inner,
            (Vec::<Column>::new(), Vec::<Column>::new()),
            Some(filter),
            NullEquality::NullEqualsNothing,
        )?;
        join_result.project([
            col(Column::new(Some("lhs"), COL_PATH_GRAPH)).alias(COL_PATH_GRAPH),
            col(Column::new(Some("lhs"), COL_PATH_SOURCE)).alias(COL_PATH_SOURCE),
            col(Column::new(Some("rhs"), COL_PATH_TARGET)).alias(COL_PATH_TARGET),
        ])
    }

    /// Scans the quads table and optionally filters it.
    fn scan_quads(
        &self,
        inf: &PropertyPathLoweringInformation,
        filter: Option<Expr>,
    ) -> DFResult<LogicalPlanBuilder> {
        let pattern = TriplePattern {
            subject: TermPattern::Variable(Variable::new_unchecked(COL_SUBJECT)),
            predicate: NamedNodePattern::Variable(Variable::new_unchecked(COL_PREDICATE)),
            object: TermPattern::Variable(Variable::new_unchecked(COL_OBJECT)),
        };

        let graph_variable = inf
            .disallow_cross_graph_paths
            .then(|| Variable::new_unchecked(COL_GRAPH));

        let builder = RdfFusionLogicalPlanBuilderContext::new(self.context.clone())
            .create_pattern(inf.active_graph.clone(), graph_variable, pattern)
            .with_plain_terms()?;

        // Apply filter if present
        let builder = if let Some(filter) = filter {
            builder.filter(filter)?
        } else {
            builder
        };

        let graph_expr = if inf.disallow_cross_graph_paths {
            col(COL_GRAPH)
        } else {
            let null_graph = PLAIN_TERM_ENCODING
                .encode_term(ThinError::expected())?
                .into_scalar_value();
            lit(null_graph)
        };

        // Project columns to PATH_TABLE
        let query = builder.into_inner().project([
            graph_expr.alias(COL_PATH_GRAPH),
            col(COL_SUBJECT).alias(COL_PATH_SOURCE),
            col(COL_OBJECT).alias(COL_PATH_TARGET),
        ])?;

        Ok(query)
    }
}

struct PropertyPathLoweringInformation {
    active_graph: ActiveGraph,
    disallow_cross_graph_paths: bool,
}

/// Returns whether `path` can match a zero-length path `(t, t)` when evaluated with a single fixed
/// endpoint `t` that does not appear in the graph.
fn is_nullable_with_fixed_endpoint(path: &PropertyPathExpression) -> bool {
    match path {
        PropertyPathExpression::ZeroOrOne(_) | PropertyPathExpression::ZeroOrMore(_) => {
            true
        }
        PropertyPathExpression::Reverse(inner)
        | PropertyPathExpression::OneOrMore(inner) => {
            is_nullable_with_fixed_endpoint(inner)
        }
        PropertyPathExpression::Alternative(lhs, rhs) => {
            is_nullable_with_fixed_endpoint(lhs) || is_nullable_with_fixed_endpoint(rhs)
        }
        // In `Sequence(lhs, rhs)` evaluated with at most one fixed endpoint (as in ALP),
        // the other side has two variable endpoints and therefore only matches nodes in the graph.
        PropertyPathExpression::Sequence(_, _)
        | PropertyPathExpression::NamedNode(_)
        | PropertyPathExpression::NegatedPropertySet(_) => false,
    }
}

/// Creates a filter [Expr] for joining a sequence of two paths.
#[allow(clippy::unwrap_in_result)]
#[allow(clippy::expect_used)]
fn create_path_sequence_join_filter(
    inf: &PropertyPathLoweringInformation,
    expr_builder_root: RdfFusionExprBuilderContext<'_>,
) -> DFResult<Expr> {
    let path_join_expr = expr_builder_root
        .try_create_builder(Expr::from(Column::new(Some("lhs"), COL_PATH_TARGET)))?
        .build_is_compatible(Expr::from(Column::new(Some("rhs"), COL_PATH_SOURCE)))?;
    let mut on_exprs = vec![path_join_expr];

    if inf.disallow_cross_graph_paths {
        let path_join_expr = expr_builder_root
            .try_create_builder(Expr::from(Column::new(Some("lhs"), COL_PATH_GRAPH)))?
            .build_same_term(Expr::from(Column::new(Some("rhs"), COL_PATH_GRAPH)))?;
        on_exprs.push(path_join_expr)
    }

    Ok(on_exprs
        .into_iter()
        .reduce(and)
        .expect("At least one expression must be present"))
}

/// Creates a union that represents an alternative of two paths.
fn join_path_alternatives(
    lhs: LogicalPlanBuilder,
    rhs: LogicalPlanBuilder,
) -> DFResult<LogicalPlanBuilder> {
    lhs.union(rhs.build()?)
}
