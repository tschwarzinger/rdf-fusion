use crate::RdfFusionExprBuilderContext;
use crate::expr_builder::RdfFusionExprBuilder;
use crate::patterns::PatternNode;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::{Extension, LogicalPlan, LogicalPlanBuilder, and, col};
use datafusion::prelude::Expr;
use rdf_fusion_common::DFResult;
use rdf_fusion_common::{Term, TermPattern, blank_node_column_name};
use rdf_fusion_extensions::RdfFusionContextView;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

/// Rewrites a [PatternNode] into a set of filters and projections.
pub(crate) fn rewrite_pattern_node(
    node: &PatternNode,
    context: &RdfFusionContextView,
) -> DFResult<LogicalPlan> {
    let plan = LogicalPlanBuilder::from(node.input().clone());

    let filter = compute_filters_for_pattern(context, node)?;
    let plan = match filter {
        None => plan,
        Some(filter) => plan.filter(filter)?,
    };
    project_to_variables(plan, node.patterns())?.build()
}

/// Lowers every [PatternNode] in the given plan into a set of filters and projections.
///
/// This is used by rewriters that introduce [PatternNode]s as part of their lowering (e.g.,
/// property paths) so that the resulting plan is fully lowered.
pub(crate) fn lower_pattern_nodes(
    plan: LogicalPlan,
    context: &RdfFusionContextView,
) -> DFResult<LogicalPlan> {
    plan.transform_up(|plan| {
        let new_plan = match &plan {
            LogicalPlan::Extension(Extension { node }) => {
                if let Some(node) = node.as_any().downcast_ref::<PatternNode>() {
                    Transformed::yes(rewrite_pattern_node(node, context)?)
                } else {
                    Transformed::no(plan)
                }
            }
            _ => Transformed::no(plan),
        };
        Ok(new_plan)
    })
    .map(|t| t.data)
}

/// Computes the filters that will be applied for a given [PatternNode]. Callers can use this
/// function to only apply the filters of a pattern and ignore any projections to variables.
pub fn compute_filters_for_pattern(
    context: &RdfFusionContextView,
    node: &PatternNode,
) -> DFResult<Option<Expr>> {
    let expr_builder_root =
        RdfFusionExprBuilderContext::new(context, node.input().schema());
    let filters = [
        filter_by_values(expr_builder_root, node.patterns())?,
        filter_same_variable(expr_builder_root, node.patterns())?,
    ];
    Ok(filters.into_iter().flatten().reduce(and))
}

/// Adds filter operations that constraints the solutions of patterns that use literals.
///
/// For example, for the pattern `?a foaf:knows ?b` this functions adds a filter that ensures that
/// the predicate is `foaf:knows`.
fn filter_by_values(
    expr_builder_root: RdfFusionExprBuilderContext<'_>,
    pattern: &[Option<TermPattern>],
) -> DFResult<Option<Expr>> {
    let filters = expr_builder_root
        .schema()
        .columns()
        .iter()
        .zip(pattern.iter())
        .map(|(c, p)| {
            let builder = expr_builder_root.try_create_builder(col(c.clone()))?;
            create_filter_expression(builder, p.as_ref())
        })
        .collect::<DFResult<Vec<_>>>()?;
    Ok(filters.into_iter().flatten().reduce(and))
}

/// Adds filter operations that constraints the solutions of patterns that use the same variable
/// twice.
///
/// For example, for the pattern `?a ?a ?b` this functions adds a constraint that ensures that the
/// subject is equal to the predicate.
fn filter_same_variable(
    expr_builder_root: RdfFusionExprBuilderContext<'_>,
    pattern: &[Option<TermPattern>],
) -> DFResult<Option<Expr>> {
    let mut mappings = HashMap::new();

    let column_patterns = expr_builder_root
        .schema()
        .columns()
        .into_iter()
        .zip(pattern.iter());
    for (column, pattern) in column_patterns {
        let key = match pattern {
            Some(TermPattern::Variable(variable)) => Cow::Borrowed(variable.as_str()),
            Some(TermPattern::BlankNode(bnode)) => {
                Cow::Owned(blank_node_column_name(bnode.as_ref()))
            }
            _ => continue,
        };
        mappings.entry(key).or_insert_with(Vec::new).push(column);
    }

    let mut constraints = Vec::new();
    for value in mappings.into_values() {
        let columns = value.into_iter().map(col).collect::<Vec<_>>();
        let new_constraints = columns
            .iter()
            .zip(columns.iter().skip(1))
            .map(|(a, b)| {
                expr_builder_root
                    .try_create_builder(a.clone())?
                    .build_same_term(b.clone())
            })
            .collect::<DFResult<Vec<_>>>()?;

        let new_constraint = new_constraints.into_iter().reduce(Expr::and);
        if let Some(constraint) = new_constraint {
            constraints.push(constraint);
        }
    }

    Ok(constraints.into_iter().reduce(Expr::and))
}

/// Projects the inner columns to the variables.
fn project_to_variables(
    plan: LogicalPlanBuilder,
    patterns: &[Option<TermPattern>],
) -> DFResult<LogicalPlanBuilder> {
    let possible_projections = plan
        .schema()
        .columns()
        .into_iter()
        .zip(patterns.iter())
        .filter_map(|(c, p)| match p {
            Some(TermPattern::Variable(v)) => Some((c, Cow::Borrowed(v.as_str()))),
            Some(TermPattern::BlankNode(bnode)) => {
                Some((c, Cow::Owned(blank_node_column_name(bnode.as_ref()))))
            }
            _ => None,
        });

    let mut already_projected = HashSet::new();
    let mut projections = Vec::new();
    for (old_name, new_name) in possible_projections {
        if already_projected.insert(new_name.clone()) {
            let expr = Expr::from(old_name).alias(new_name.as_ref());
            projections.push(expr);
        }
    }

    plan.project(projections)
}

/// Creates an [Expr] that filters `column` based on the contents of this element.
fn create_filter_expression(
    expr_builder: RdfFusionExprBuilder<'_>,
    pattern: Option<&TermPattern>,
) -> DFResult<Option<Expr>> {
    match pattern {
        Some(TermPattern::NamedNode(nn)) => {
            Some(expr_builder.build_same_term_scalar(Term::from(nn.clone()).as_ref()))
                .transpose()
        }
        Some(TermPattern::Literal(lit)) => {
            Some(expr_builder.build_same_term_scalar(Term::from(lit.clone()).as_ref()))
                .transpose()
        }
        _ => Ok(None),
    }
}
