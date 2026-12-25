use crate::logical_plan_builder_context::RdfFusionLogicalPlanBuilderContext;
use crate::paths::kleene_plus::KleenePlusClosureNode;
use crate::paths::{COL_PATH_GRAPH, COL_PATH_SOURCE, COL_PATH_TARGET, PropertyPathNode};
use crate::patterns::{PatternNode, lower_pattern_nodes};
use crate::{ActiveGraph, RdfFusionExprBuilderContext};
use datafusion::common::{
    Column, JoinType, NullEquality, ScalarValue, plan_datafusion_err, plan_err,
};
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, LogicalPlanBuilder, col, lit,
};
use datafusion::prelude::{and, not, or};
use rdf_fusion_common::DFResult;
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_common::{
    NamedNode, NamedNodePattern, PropertyPathExpression, Term, TermPattern, TermRef,
    TriplePattern, Variable,
};
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_encoding::string::STRING_ENCODING;
use rdf_fusion_encoding::{EncodingScalar, QuadStorageEncoding};
use rdf_fusion_extensions::RdfFusionContextView;
use std::sync::Arc;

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
        // A constant end of the path is used as the seed of the evaluation. If only the end of the
        // path is constant, the inverse path is evaluated from the end.
        //
        // The path must always be normalized. DataFusion merges the projections of two consecutive
        // reversals (e.g., `^!^:p`) into a single reversal, which returns wrong results.
        let (seed, end, path, inverted) =
            match (constant_term(node.subject()), constant_term(node.object())) {
                (Some(start), end) => {
                    (Some(start), end, normalize_path(node.path()), false)
                }
                (None, Some(end)) => (Some(end), None, invert_path(node.path()), true),
                (None, None) => (None, None, normalize_path(node.path()), false),
            };

        let inf = PropertyPathLoweringInformation {
            disallow_cross_graph_paths: node.graph_name_var().is_some(),
            active_graph: node.active_graph().clone(),
            encoding: node.encoding().clone(),
        };

        let query = match &seed {
            None => self.rewrite_property_path_expression(&inf, &path)?,
            Some(seed) => self.rewrite_path_from_seed(&inf, seed, end.as_ref(), &path)?,
        };
        let query = if inverted {
            reverse_paths(query)?
        } else {
            query
        };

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

    /// The resulting query always has a column "start" and "end" that indicates the respective start
    /// and end of the current path. In addition to that, the result contains a graph column.
    fn rewrite_property_path_expression(
        &self,
        inf: &PropertyPathLoweringInformation,
        path: &PropertyPathExpression,
    ) -> DFResult<LogicalPlanBuilder> {
        match path {
            PropertyPathExpression::NamedNode(node) => self.rewrite_named_node(inf, node),
            PropertyPathExpression::Reverse(inner) => self.rewrite_reverse(inf, inner),
            PropertyPathExpression::Sequence(lhs, rhs) => {
                self.rewrite_sequence(inf, lhs, rhs)
            }
            PropertyPathExpression::Alternative(lhs, rhs) => {
                self.rewrite_alternative(inf, lhs, rhs)
            }
            PropertyPathExpression::ZeroOrMore(inner) => {
                self.rewrite_zero_or_more(inf, inner)
            }
            PropertyPathExpression::OneOrMore(inner) => {
                self.rewrite_one_or_more(inf, inner)
            }
            PropertyPathExpression::ZeroOrOne(inner) => {
                self.rewrite_zero_or_one(inf, inner)
            }
            PropertyPathExpression::NegatedPropertySet(inner) => {
                self.rewrite_negated_property_set(inf, inner)
            }
        }
    }

    /// Rewrites a named node path to scanning the quads relation with a fixed predicate.
    ///
    /// The predicate is part of the scanned pattern (instead of a filter on top of a full scan)
    /// such that the storage layer can use it to restrict the scan.
    fn rewrite_named_node(
        &self,
        inf: &PropertyPathLoweringInformation,
        node: &NamedNode,
    ) -> DFResult<LogicalPlanBuilder> {
        self.scan_quads(inf, NamedNodePattern::NamedNode(node.clone()), None)
    }

    /// Rewrites a negated property set to scanning the quads relation and checking whether the
    /// predicate does not match any of the given `nodes`.
    fn rewrite_negated_property_set(
        &self,
        inf: &PropertyPathLoweringInformation,
        nodes: &[NamedNode],
    ) -> DFResult<LogicalPlanBuilder> {
        let filter = self.negated_property_set_filter(inf, nodes)?;
        self.scan_quads(inf, all_predicates(), Some(filter))?
            .distinct()
    }

    /// Returns a filter on the quads that checks whether the predicate does not match any of the
    /// given `nodes`.
    fn negated_property_set_filter(
        &self,
        inf: &PropertyPathLoweringInformation,
        nodes: &[NamedNode],
    ) -> DFResult<Expr> {
        let schema = inf.encoding.quad_schema();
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
            test_expressions
                .into_iter()
                .reduce(or)
                .ok_or(plan_datafusion_err!(
                    "The negated property set must not be empty"
                ))?;
        Ok(not(test_expression))
    }

    /// Reverses the inner path by swapping [COL_PATH_SOURCE] and [COL_PATH_TARGET].
    fn rewrite_reverse(
        &self,
        inf: &PropertyPathLoweringInformation,
        inner: &PropertyPathExpression,
    ) -> DFResult<LogicalPlanBuilder> {
        let inner = self.rewrite_property_path_expression(inf, inner)?;
        reverse_paths(inner)
    }

    /// Rewrites an alternative path to union over both.
    fn rewrite_alternative(
        &self,
        inf: &PropertyPathLoweringInformation,
        lhs: &PropertyPathExpression,
        rhs: &PropertyPathExpression,
    ) -> DFResult<LogicalPlanBuilder> {
        let lhs = self.rewrite_property_path_expression(inf, lhs)?;
        let rhs = self.rewrite_property_path_expression(inf, rhs)?;
        join_path_alternatives(lhs, rhs)
    }

    /// Rewrites a sequence by joining the [COL_PATH_TARGET] of each element to the
    /// [COL_PATH_SOURCE] of the next element.
    ///
    /// Zero-length-capable paths (`?` and `*`) that are adjacent to a duplicate-free element whose
    /// endpoints exist in the graph are not computed in isolation. Instead, they are seeded with
    /// the adjacent element (see [Self::rewrite_seeded_zero_or_more_or_one]), avoiding a full-graph
    /// `zero_length_paths` scan.
    fn rewrite_sequence(
        &self,
        inf: &PropertyPathLoweringInformation,
        lhs: &PropertyPathExpression,
        rhs: &PropertyPathExpression,
    ) -> DFResult<LogicalPlanBuilder> {
        let mut elements = Vec::new();
        flatten_sequence(lhs, &mut elements);
        flatten_sequence(rhs, &mut elements);
        self.rewrite_sequence_elements(inf, None, &elements, None)
    }

    /// Rewrites the `elements` of a sequence, continuing from `current`.
    ///
    /// `current` holds the plan for the elements that have already been processed and whether it
    /// can be used to seed an adjacent `?` or `*` path (i.e., it is duplicate free and only
    /// produces nodes that exist in the graph).
    fn rewrite_sequence_elements(
        &self,
        inf: &PropertyPathLoweringInformation,
        mut current: Option<(LogicalPlanBuilder, bool)>,
        elements: &[&PropertyPathExpression],
        end: Option<&Term>,
    ) -> DFResult<LogicalPlanBuilder> {
        let mut i = 0;
        while i < elements.len() {
            let element = elements[i];
            let is_last = i + 1 == elements.len();
            current = match (current, element) {
                // lhs/inner? or lhs/inner*: Seed with the duplicate-free lhs to avoid scanning
                // all graph nodes for zero-length paths.
                (Some((lhs, true)), PropertyPathExpression::ZeroOrOne(inner)) => {
                    let steps = self.rewrite_property_path_expression(inf, inner)?;
                    let seeded = self.rewrite_seeded_zero_or_more_or_one(
                        inf,
                        lhs,
                        steps,
                        ClosureDirection::Forward,
                    )?;
                    Some((seeded, false))
                }
                (Some((lhs, true)), PropertyPathExpression::ZeroOrMore(inner)) => {
                    let steps = self.rewrite_one_or_more(inf, inner)?;
                    let seeded = self.rewrite_seeded_zero_or_more_or_one(
                        inf,
                        lhs,
                        steps,
                        ClosureDirection::Forward,
                    )?;
                    Some((seeded, false))
                }
                // inner?/rhs or inner*/rhs at the start of the sequence: Seed with the
                // duplicate-free rhs.
                (None, PropertyPathExpression::ZeroOrOne(inner))
                    if elements.get(i + 1).is_some_and(|e| is_duplicate_free(e)) =>
                {
                    let steps = self.rewrite_property_path_expression(inf, inner)?;
                    let rhs =
                        self.rewrite_property_path_expression(inf, elements[i + 1])?;
                    i += 1;
                    let seeded = self.rewrite_seeded_zero_or_more_or_one(
                        inf,
                        rhs,
                        steps,
                        ClosureDirection::Backward,
                    )?;
                    Some((seeded, false))
                }
                (None, PropertyPathExpression::ZeroOrMore(inner))
                    if elements.get(i + 1).is_some_and(|e| is_duplicate_free(e)) =>
                {
                    let steps = self.rewrite_one_or_more(inf, inner)?;
                    let rhs =
                        self.rewrite_property_path_expression(inf, elements[i + 1])?;
                    i += 1;
                    let seeded = self.rewrite_seeded_zero_or_more_or_one(
                        inf,
                        rhs,
                        steps,
                        ClosureDirection::Backward,
                    )?;
                    Some((seeded, false))
                }
                (None, _) => {
                    let plan = if is_last && let Some(end) = end {
                        reverse_paths(self.rewrite_path_from_seed(
                            inf,
                            end,
                            None,
                            &invert_path(element),
                        )?)?
                    } else {
                        self.rewrite_property_path_expression(inf, element)?
                    };
                    Some((plan, is_duplicate_free(element)))
                }
                (Some((lhs, _)), _) => {
                    let rhs = if is_last && let Some(end) = end {
                        reverse_paths(self.rewrite_path_from_seed(
                            inf,
                            end,
                            None,
                            &invert_path(element),
                        )?)?
                    } else {
                        self.rewrite_property_path_expression(inf, element)?
                    };
                    Some((self.join_path_sequence(inf, lhs, rhs)?, false))
                }
            };
            i += 1;
        }

        let (plan, _) =
            current.ok_or(plan_datafusion_err!("A sequence must not be empty"))?;
        Ok(plan)
    }

    /// Rewrites `path` into the paths that start at the constant `seed`.
    ///
    /// The seed is a single path of length zero (`seed`, `seed`) in each graph. It is used as the
    /// starting point of the evaluation. Hence, a zero-length path does not have to compute all
    /// nodes in the graph, and `seed` is part of the zero-length paths even if it does not occur
    /// in the graph.
    fn rewrite_path_from_seed(
        &self,
        inf: &PropertyPathLoweringInformation,
        seed: &Term,
        end: Option<&Term>,
        path: &PropertyPathExpression,
    ) -> DFResult<LogicalPlanBuilder> {
        let mut elements = Vec::new();
        flatten_sequence(path, &mut elements);
        let (first, rest) = elements
            .split_first()
            .ok_or(plan_datafusion_err!("A sequence must not be empty"))?;

        let first_end = rest.is_empty().then_some(end).flatten();
        let first = self.rewrite_element_from_seed(inf, seed, first_end, first)?;
        self.rewrite_sequence_elements(inf, Some(first), rest, end)
    }

    /// Rewrites a single `element` of a sequence into the paths that start at `seed`. Returns
    /// whether the result is duplicate free and only contains nodes that exist in the graph.
    fn rewrite_element_from_seed(
        &self,
        inf: &PropertyPathLoweringInformation,
        seed: &Term,
        end: Option<&Term>,
        element: &PropertyPathExpression,
    ) -> DFResult<(LogicalPlanBuilder, bool)> {
        match element {
            PropertyPathExpression::ZeroOrMore(inner) => {
                let zero = self.seed_paths(inf, seed)?;
                let seed_lit = lit(encode_constant(&inf.encoding, seed.as_ref())?);
                let one_or_more = self
                    .rewrite_one_or_more(inf, inner)?
                    .filter(col(COL_PATH_SOURCE).eq(seed_lit))?;
                Ok((
                    join_path_alternatives(zero, one_or_more)?.distinct()?,
                    false,
                ))
            }
            PropertyPathExpression::OneOrMore(inner) => {
                let seed_lit = lit(encode_constant(&inf.encoding, seed.as_ref())?);
                let one_or_more = self
                    .rewrite_one_or_more(inf, inner)?
                    .filter(col(COL_PATH_SOURCE).eq(seed_lit))?;
                if is_nullable_with_fixed_endpoint(inner) {
                    let zero = self.seed_paths(inf, seed)?;
                    Ok((
                        join_path_alternatives(zero, one_or_more)?.distinct()?,
                        false,
                    ))
                } else {
                    Ok((one_or_more, true))
                }
            }
            PropertyPathExpression::ZeroOrOne(inner) => {
                let zero = self.seed_paths(inf, seed)?;
                let one = self.rewrite_path_from_seed(inf, seed, end, inner)?;
                Ok((join_path_alternatives(zero, one)?.distinct()?, false))
            }
            PropertyPathExpression::Alternative(lhs, rhs) => {
                let lhs = self.rewrite_path_from_seed(inf, seed, end, lhs)?;
                let rhs = self.rewrite_path_from_seed(inf, seed, end, rhs)?;
                Ok((join_path_alternatives(lhs, rhs)?, false))
            }
            _ => {
                let paths = match self.rewrite_step_from_seed(inf, seed, end, element)? {
                    Some(paths) => paths,
                    None => {
                        let seed = lit(encode_constant(&inf.encoding, seed.as_ref())?);
                        self.rewrite_property_path_expression(inf, element)?
                            .filter(col(COL_PATH_SOURCE).eq(seed))?
                    }
                };
                Ok((paths, is_duplicate_free(element)))
            }
        }
    }

    /// Rewrites a single step (a named node or a negated property set, possibly reversed) into
    /// the paths that start at `seed`. Returns [None] for other paths.
    ///
    /// The seed is part of the scanned pattern (instead of a filter on top of the scan) such that
    /// the storage layer can use it to restrict the scan.
    fn rewrite_step_from_seed(
        &self,
        inf: &PropertyPathLoweringInformation,
        seed: &Term,
        end: Option<&Term>,
        element: &PropertyPathExpression,
    ) -> DFResult<Option<LogicalPlanBuilder>> {
        let (step, reversed) = match element {
            PropertyPathExpression::Reverse(inner) => (inner.as_ref(), true),
            _ => (element, false),
        };
        let (predicate, filter) = match step {
            PropertyPathExpression::NamedNode(node) => {
                (NamedNodePattern::NamedNode(node.clone()), None)
            }
            PropertyPathExpression::NegatedPropertySet(nodes) => (
                all_predicates(),
                Some(self.negated_property_set_filter(inf, nodes)?),
            ),
            _ => return Ok(None),
        };

        let seed = Some(seed);
        let paths = if reversed {
            reverse_paths(self.scan_quad_pattern(inf, end, predicate, seed, filter)?)?
        } else {
            self.scan_quad_pattern(inf, seed, predicate, end, filter)?
        };
        match step {
            PropertyPathExpression::NegatedPropertySet(_) => Ok(Some(paths.distinct()?)),
            _ => Ok(Some(paths)),
        }
    }

    /// Returns the zero-length path (`seed`, `seed`). If paths must not cross graphs, there is
    /// one such path for each graph.
    fn seed_paths(
        &self,
        inf: &PropertyPathLoweringInformation,
        seed: &Term,
    ) -> DFResult<LogicalPlanBuilder> {
        let seed = lit(encode_constant(&inf.encoding, seed.as_ref())?);
        if inf.disallow_cross_graph_paths {
            self.scan_quads(inf, all_predicates(), None)?
                .project([col(COL_PATH_GRAPH)])?
                .distinct()?
                .project([
                    col(COL_PATH_GRAPH),
                    seed.clone().alias(COL_PATH_SOURCE),
                    seed.alias(COL_PATH_TARGET),
                ])
        } else {
            LogicalPlanBuilder::empty(true).project([
                lit(inf.encoding.create_null_scalar()?).alias(COL_PATH_GRAPH),
                seed.clone().alias(COL_PATH_SOURCE),
                seed.alias(COL_PATH_TARGET),
            ])
        }
    }

    /// Rewrites a zero or more path.
    fn rewrite_zero_or_more(
        &self,
        inf: &PropertyPathLoweringInformation,
        inner: &PropertyPathExpression,
    ) -> DFResult<LogicalPlanBuilder> {
        let zero = self.zero_length_paths(inf)?;
        let repetition = self.rewrite_one_or_more(inf, inner)?;
        join_path_alternatives(zero, repetition)?.distinct()
    }

    /// Rewrites a one or more path using [KleenePlusClosureNode].
    fn rewrite_one_or_more(
        &self,
        inf: &PropertyPathLoweringInformation,
        inner: &PropertyPathExpression,
    ) -> DFResult<LogicalPlanBuilder> {
        let inner = self.rewrite_property_path_expression(inf, inner)?;
        let node = KleenePlusClosureNode::try_new(
            inner.build()?,
            inf.disallow_cross_graph_paths,
        )?;
        Ok(LogicalPlanBuilder::from(LogicalPlan::Extension(
            Extension {
                node: Arc::new(node),
            },
        )))
    }

    fn rewrite_zero_or_one(
        &self,
        inf: &PropertyPathLoweringInformation,
        inner: &PropertyPathExpression,
    ) -> DFResult<LogicalPlanBuilder> {
        let zero = self.zero_length_paths(inf)?;
        let one = self.rewrite_property_path_expression(inf, inner)?;
        join_path_alternatives(zero, one)?.distinct()
    }

    /// Returns a list of all subjects and objects in the graph where they both are the source and
    /// the target of the path.
    fn zero_length_paths(
        &self,
        inf: &PropertyPathLoweringInformation,
    ) -> DFResult<LogicalPlanBuilder> {
        // TODO: This must be optimized
        let subjects = self.scan_quads(inf, all_predicates(), None)?.project([
            col(COL_PATH_GRAPH).alias(COL_PATH_GRAPH),
            col(COL_PATH_SOURCE).alias(COL_PATH_SOURCE),
            col(COL_PATH_SOURCE).alias(COL_PATH_TARGET),
        ])?;
        let objects = self.scan_quads(inf, all_predicates(), None)?.project([
            col(COL_PATH_GRAPH).alias(COL_PATH_GRAPH),
            col(COL_PATH_TARGET).alias(COL_PATH_SOURCE),
            col(COL_PATH_TARGET).alias(COL_PATH_TARGET),
        ])?;
        subjects.union(objects.build()?)?.distinct()
    }

    /// Computes `seed/(ε ∪ steps)` ([ClosureDirection::Forward]) or `(ε ∪ steps)/seed`
    /// ([ClosureDirection::Backward]) without computing the zero-length paths over the entire
    /// graph. Used for seeded `?` (`steps = inner`) and `*` (`steps = inner+`).
    ///
    /// `seed` must be duplicate free and only contain nodes that exist in the graph. The result
    /// carries the node where `seed` and `steps` meet in an additional column ([COL_PATH_MID]).
    /// Deduplicating with this column retains the multiplicities of the SPARQL join between `seed`
    /// and the (duplicate-free) `?` or `*` path.
    fn rewrite_seeded_zero_or_more_or_one(
        &self,
        inf: &PropertyPathLoweringInformation,
        seed: LogicalPlanBuilder,
        steps: LogicalPlanBuilder,
        direction: ClosureDirection,
    ) -> DFResult<LogicalPlanBuilder> {
        let zero = seed_with_zero_steps(seed.clone(), direction)?;
        let one = self.seed_with_one_step(inf, seed, steps.build()?, direction)?;
        zero.union(one.build()?)?.distinct()?.project([
            col(COL_PATH_GRAPH),
            col(COL_PATH_SOURCE),
            col(COL_PATH_TARGET),
        ])
    }

    /// Extends the paths in `seed` with `inner`, carrying the node where they meet in
    /// [COL_PATH_MID]. See [Self::rewrite_seeded_zero_or_more_or_one].
    fn seed_with_one_step(
        &self,
        inf: &PropertyPathLoweringInformation,
        seed: LogicalPlanBuilder,
        inner: LogicalPlan,
        direction: ClosureDirection,
    ) -> DFResult<LogicalPlanBuilder> {
        match direction {
            ClosureDirection::Forward => self.join_paths(
                inf,
                seed,
                LogicalPlanBuilder::from(inner),
                [
                    lhs_col(COL_PATH_GRAPH).alias(COL_PATH_GRAPH),
                    lhs_col(COL_PATH_SOURCE).alias(COL_PATH_SOURCE),
                    lhs_col(COL_PATH_TARGET).alias(COL_PATH_MID),
                    rhs_col(COL_PATH_TARGET).alias(COL_PATH_TARGET),
                ],
            ),
            ClosureDirection::Backward => self.join_paths(
                inf,
                LogicalPlanBuilder::from(inner),
                seed,
                [
                    rhs_col(COL_PATH_GRAPH).alias(COL_PATH_GRAPH),
                    lhs_col(COL_PATH_SOURCE).alias(COL_PATH_SOURCE),
                    rhs_col(COL_PATH_SOURCE).alias(COL_PATH_MID),
                    rhs_col(COL_PATH_TARGET).alias(COL_PATH_TARGET),
                ],
            ),
        }
    }

    /// Creates a join that represents a sequence of two paths.
    fn join_path_sequence(
        &self,
        inf: &PropertyPathLoweringInformation,
        lhs: LogicalPlanBuilder,
        rhs: LogicalPlanBuilder,
    ) -> DFResult<LogicalPlanBuilder> {
        self.join_paths(
            inf,
            lhs,
            rhs,
            [
                lhs_col(COL_PATH_GRAPH).alias(COL_PATH_GRAPH),
                lhs_col(COL_PATH_SOURCE).alias(COL_PATH_SOURCE),
                rhs_col(COL_PATH_TARGET).alias(COL_PATH_TARGET),
            ],
        )
    }

    /// Joins the end of the paths in `lhs` with the start of the paths in `rhs`. The inputs are
    /// aliased as `lhs` and `rhs` and can be referenced in the `projection`.
    fn join_paths(
        &self,
        inf: &PropertyPathLoweringInformation,
        lhs: LogicalPlanBuilder,
        rhs: LogicalPlanBuilder,
        projection: impl IntoIterator<Item = Expr>,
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
        join_result.project(projection)
    }

    /// Scans the quads table with the given `predicate` and optionally filters it.
    ///
    /// The quads are returned in the encoding of the path evaluation.
    fn scan_quads(
        &self,
        inf: &PropertyPathLoweringInformation,
        predicate: NamedNodePattern,
        filter: Option<Expr>,
    ) -> DFResult<LogicalPlanBuilder> {
        self.scan_quad_pattern(inf, None, predicate, None, filter)
    }

    /// Like [Self::scan_quads], but optionally restricts the `subject` and the `object` of the
    /// quads to constants.
    fn scan_quad_pattern(
        &self,
        inf: &PropertyPathLoweringInformation,
        subject: Option<&Term>,
        predicate: NamedNodePattern,
        object: Option<&Term>,
        filter: Option<Expr>,
    ) -> DFResult<LogicalPlanBuilder> {
        let term_pattern = |term: Option<&Term>, variable: &str| match term {
            None => TermPattern::Variable(Variable::new_unchecked(variable)),
            Some(term) => TermPattern::from(term.clone()),
        };
        let path_end = |term: Option<&Term>, variable: &str| -> DFResult<Expr> {
            match term {
                None => Ok(col(variable)),
                Some(term) => Ok(lit(encode_constant(&inf.encoding, term.as_ref())?)),
            }
        };

        let pattern = TriplePattern {
            subject: term_pattern(subject, COL_SUBJECT),
            predicate,
            object: term_pattern(object, COL_OBJECT),
        };

        let graph_variable = inf
            .disallow_cross_graph_paths
            .then(|| Variable::new_unchecked(COL_GRAPH));

        let builder = RdfFusionLogicalPlanBuilderContext::new(self.context.clone())
            .create_pattern(inf.active_graph.clone(), graph_variable, pattern);
        let builder = if &inf.encoding == self.context.storage_encoding() {
            builder
        } else {
            builder.with_plain_terms()?
        };

        // Apply filter if present
        let builder = if let Some(filter) = filter {
            builder.filter(filter)?
        } else {
            builder
        };

        let graph_expr = if inf.disallow_cross_graph_paths {
            col(COL_GRAPH)
        } else {
            lit(inf.encoding.create_null_scalar()?)
        };

        // Project columns to PATH_TABLE
        let query = builder.into_inner().project([
            graph_expr.alias(COL_PATH_GRAPH),
            path_end(subject, COL_SUBJECT)?.alias(COL_PATH_SOURCE),
            path_end(object, COL_OBJECT)?.alias(COL_PATH_TARGET),
        ])?;

        Ok(query)
    }
}

/// An additional column used by seeded closures that holds the node where the seed and the
/// closure meet.
const COL_PATH_MID: &str = "_mid";

fn lhs_col(name: &str) -> Expr {
    col(Column::new(Some("lhs"), name))
}

fn rhs_col(name: &str) -> Expr {
    col(Column::new(Some("rhs"), name))
}

/// Returns the paths in `seed` extended by zero steps, carrying the node where the seed and the
/// (empty) extension meet in [COL_PATH_MID]. See
/// [PropertyPathLowering::rewrite_seeded_zero_or_more_or_one].
fn seed_with_zero_steps(
    seed: LogicalPlanBuilder,
    direction: ClosureDirection,
) -> DFResult<LogicalPlanBuilder> {
    let mid = match direction {
        ClosureDirection::Forward => COL_PATH_TARGET,
        ClosureDirection::Backward => COL_PATH_SOURCE,
    };
    seed.project([
        col(COL_PATH_GRAPH),
        col(COL_PATH_SOURCE),
        col(mid).alias(COL_PATH_MID),
        col(COL_PATH_TARGET),
    ])
}

/// The direction in which a seeded closure is extended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClosureDirection {
    /// The seed is the start of the path and the closure is extended at its end.
    Forward,
    /// The seed is the end of the path and the closure is extended at its start.
    Backward,
}

/// Collects the elements of (nested) sequences in `path` into `elements`.
fn flatten_sequence<'p>(
    path: &'p PropertyPathExpression,
    elements: &mut Vec<&'p PropertyPathExpression>,
) {
    match path {
        PropertyPathExpression::Sequence(lhs, rhs) => {
            flatten_sequence(lhs, elements);
            flatten_sequence(rhs, elements);
        }
        _ => elements.push(path),
    }
}

/// Returns whether the lowered plan of `path` is guaranteed to not contain duplicate
/// (graph, source, target) rows.
fn is_duplicate_free(path: &PropertyPathExpression) -> bool {
    match path {
        // Quads are a set, the remaining operators deduplicate their result.
        PropertyPathExpression::NamedNode(_)
        | PropertyPathExpression::NegatedPropertySet(_)
        | PropertyPathExpression::ZeroOrMore(_)
        | PropertyPathExpression::OneOrMore(_)
        | PropertyPathExpression::ZeroOrOne(_) => true,
        PropertyPathExpression::Reverse(inner) => is_duplicate_free(inner),
        PropertyPathExpression::Sequence(_, _)
        | PropertyPathExpression::Alternative(_, _) => false,
    }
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
        PropertyPathExpression::Sequence(_, _)
        | PropertyPathExpression::NamedNode(_)
        | PropertyPathExpression::NegatedPropertySet(_) => false,
    }
}

struct PropertyPathLoweringInformation {
    active_graph: ActiveGraph,
    disallow_cross_graph_paths: bool,
    /// The encoding in which the paths are evaluated. See [path_encoding_for].
    encoding: QuadStorageEncoding,
}

/// Returns the encoding in which `path` with endpoints `subject` and `object` is evaluated.
///
/// Paths are evaluated in the encoding of the storage layer such that joins and closures do not
/// have to decode the terms. The only exception is when the storage uses object ids and the path
/// needs constants (e.g., a constant seed or negated property set), as looking up constants in the
/// object id dictionary is asynchronous and cannot happen during planning.
pub(crate) fn path_encoding_for(
    storage_encoding: &QuadStorageEncoding,
    subject: &TermPattern,
    path: &PropertyPathExpression,
    object: &TermPattern,
) -> QuadStorageEncoding {
    let needs_constants = constant_term(subject).is_some()
        || constant_term(object).is_some()
        || contains_negated_property_set(path);
    let is_object_id = matches!(storage_encoding, QuadStorageEncoding::ObjectId(_));
    if is_object_id && needs_constants {
        QuadStorageEncoding::PlainTerm
    } else {
        storage_encoding.clone()
    }
}

/// Encodes a constant `term` in the given `encoding`.
fn encode_constant(
    encoding: &QuadStorageEncoding,
    term: TermRef<'_>,
) -> DFResult<ScalarValue> {
    match encoding {
        QuadStorageEncoding::PlainTerm => Ok(PLAIN_TERM_ENCODING
            .encode_term(Ok(term))?
            .into_scalar_value()),
        QuadStorageEncoding::String => {
            Ok(STRING_ENCODING.encode_term(Ok(term))?.into_scalar_value())
        }
        QuadStorageEncoding::ObjectId(_) => {
            plan_err!("Constants in property paths cannot be encoded as object ids")
        }
    }
}

/// Returns the term of `pattern` if it is a constant.
fn constant_term(pattern: &TermPattern) -> Option<Term> {
    match pattern {
        TermPattern::NamedNode(nn) => Some(Term::NamedNode(nn.clone())),
        TermPattern::Literal(literal) => Some(Term::Literal(literal.clone())),
        TermPattern::BlankNode(_) | TermPattern::Variable(_) => None,
    }
}

/// Swaps the start and the end of the given paths.
fn reverse_paths(paths: LogicalPlanBuilder) -> DFResult<LogicalPlanBuilder> {
    paths.project([
        col(COL_PATH_GRAPH),
        col(COL_PATH_TARGET).alias(COL_PATH_SOURCE),
        col(COL_PATH_SOURCE).alias(COL_PATH_TARGET),
    ])
}

/// Returns the inverse of `path` (i.e., `^path`) where [PropertyPathExpression::Reverse] is
/// only applied to named nodes and negated property sets.
fn invert_path(path: &PropertyPathExpression) -> PropertyPathExpression {
    use PropertyPathExpression::*;
    match path {
        NamedNode(_) | NegatedPropertySet(_) => Reverse(Box::new(path.clone())),
        Reverse(inner) => normalize_path(inner),
        Sequence(lhs, rhs) => {
            Sequence(Box::new(invert_path(rhs)), Box::new(invert_path(lhs)))
        }
        Alternative(lhs, rhs) => {
            Alternative(Box::new(invert_path(lhs)), Box::new(invert_path(rhs)))
        }
        ZeroOrMore(inner) => ZeroOrMore(Box::new(invert_path(inner))),
        OneOrMore(inner) => OneOrMore(Box::new(invert_path(inner))),
        ZeroOrOne(inner) => ZeroOrOne(Box::new(invert_path(inner))),
    }
}

/// Returns an equivalent `path` where [PropertyPathExpression::Reverse] is only applied to named
/// nodes and negated property sets. For example, `^(:a/:b)` becomes `^:b/^:a`.
fn normalize_path(path: &PropertyPathExpression) -> PropertyPathExpression {
    use PropertyPathExpression::*;
    match path {
        NamedNode(_) | NegatedPropertySet(_) => path.clone(),
        Reverse(inner) => invert_path(inner),
        Sequence(lhs, rhs) => {
            Sequence(Box::new(normalize_path(lhs)), Box::new(normalize_path(rhs)))
        }
        Alternative(lhs, rhs) => {
            Alternative(Box::new(normalize_path(lhs)), Box::new(normalize_path(rhs)))
        }
        ZeroOrMore(inner) => ZeroOrMore(Box::new(normalize_path(inner))),
        OneOrMore(inner) => OneOrMore(Box::new(normalize_path(inner))),
        ZeroOrOne(inner) => ZeroOrOne(Box::new(normalize_path(inner))),
    }
}

/// Returns whether `path` contains a [PropertyPathExpression::NegatedPropertySet].
fn contains_negated_property_set(path: &PropertyPathExpression) -> bool {
    use PropertyPathExpression::*;
    match path {
        NamedNode(_) => false,
        NegatedPropertySet(_) => true,
        Reverse(inner) | ZeroOrMore(inner) | OneOrMore(inner) | ZeroOrOne(inner) => {
            contains_negated_property_set(inner)
        }
        Sequence(lhs, rhs) | Alternative(lhs, rhs) => {
            contains_negated_property_set(lhs) || contains_negated_property_set(rhs)
        }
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

/// A predicate pattern that matches all predicates.
fn all_predicates() -> NamedNodePattern {
    NamedNodePattern::Variable(Variable::new_unchecked(COL_PREDICATE))
}
