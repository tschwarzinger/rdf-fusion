use crate::functions::{GeoFunction, GeoSparqlUdf};
use crate::join::JoinOperand;
use crate::relation::Relation;
use crate::sedona::st_function;
use datafusion::common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion::common::{Column, JoinType};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, LogicalPlanBuilder, Projection,
};
use datafusion::optimizer::OptimizerRule;
use datafusion::optimizer::push_down_filter::PushDownFilter;
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::RdfFusionEncodings;
use rdf_fusion_extensions::functions::BuiltinName;
use rdf_fusion_logical::bgp::{
    BgpClaim, BgpExtraction, BgpExtractionContext, BgpNode, BgpReplacement,
    ExtractableBgp,
};
use sedona_common::SedonaOptions;
use sedona_query_planner::optimizer::register_spatial_join_logical_optimizer;
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

/// Replaces two groups of patterns that are only connected by a spatial filter with a spatial join.
///
/// The following filters are supported, where `?a` and `?b` can be arbitrary expressions on the
/// variables of one group:
///
/// - `geof:<relation>(?a, ?b)` for all relations except for those that hold for disjoint geometries
/// - `geof:distance(?a, ?b, <unit>) < <distance>` (also `<=`, `>`, and `>=` if the distance is an
///   upper bound). The unit and the upper bound must be constant or refer to one of the groups.
///
/// If the groups share a variable, the filter is not extracted, as a regular join is usually more
/// selective.
///
/// # Resulting Plan
///
/// For each side, a BGP evaluates the patterns and the filters that only refer to this side. Then,
/// the literals are parsed (once per row), and the geometries for the spatial join are computed.
/// The spatial join evaluates one spatial predicate with an index. The other conditions are only
/// evaluated for the resulting candidates. Invalid literals are null and thus never match, which is
/// equivalent to an expression error in a filter.
#[derive(Debug)]
pub struct SpatialJoinExtraction {
    /// Creates the logical node of SedonaDB.
    rewrite_join: Arc<dyn OptimizerRule + Send + Sync>,
}

impl SpatialJoinExtraction {
    /// Creates a new [`SpatialJoinExtraction`].
    pub fn try_new() -> DFResult<Self> {
        // The logical node of SedonaDB is private. Hence, we use the rule that creates it, which is
        // always the last one. SedonaDB adds its other rules next to the pushdown rule.
        let mut builder = register_spatial_join_logical_optimizer(
            SessionStateBuilder::new()
                .with_optimizer_rules(vec![Arc::new(PushDownFilter::new())]),
        )?;
        let rewrite_join = builder
            .optimizer()
            .as_mut()
            .and_then(|optimizer| optimizer.rules.pop())
            .filter(|rule| rule.name() == "spatial_join_logical_rewrite");
        match rewrite_join {
            Some(rewrite_join) => Ok(Self { rewrite_join }),
            None => datafusion::common::internal_err!(
                "SedonaDB did not register its rule for spatial joins"
            ),
        }
    }
}

impl BgpExtraction for SpatialJoinExtraction {
    fn name(&self) -> &str {
        "spatial_join"
    }

    fn try_extract(
        &self,
        bgp: &ExtractableBgp<'_>,
        context: &BgpExtractionContext<'_>,
    ) -> DFResult<Option<BgpReplacement>> {
        let options = context.config().options();
        let options = options.extensions.get::<SedonaOptions>();
        if !options.is_some_and(|options| options.spatial_join.enable) {
            return Ok(None);
        }

        let mut predicates = bgp
            .filters()
            .iter()
            .filter_map(SpatialPredicate::try_new)
            .peekable();
        if predicates.peek().is_none() {
            return Ok(None);
        }

        // A relation is usually more selective than a distance and does not require an exact check.
        let components = connected_components(bgp);
        let candidates = predicates
            .filter_map(|predicate| predicate.assign_sides(&components))
            .collect::<Vec<_>>();
        let Some(candidate) = candidates
            .iter()
            .find(|c| c.predicate.exact_predicate().is_some())
            .or_else(|| candidates.first())
        else {
            return Ok(None);
        };

        let encodings = context.view().encodings();
        let (claim, join) = create_join(bgp, candidate, &components, encodings)?;
        let join = self.rewrite_join.rewrite(join, context.config())?;
        if !join.transformed {
            return Ok(None);
        }
        Ok(Some(claim.replace_with(join.data)))
    }
}

/// A filter that can be evaluated with a spatial join.
#[derive(Debug, Clone)]
enum SpatialPredicate {
    /// `relation(lhs, rhs)`
    Relation {
        relation: Relation,
        lhs: Expr,
        rhs: Expr,
    },
    /// `distance(lhs, rhs, unit) <= max_distance`, or `<`.
    Distance {
        lhs: Expr,
        rhs: Expr,
        unit: Box<Expr>,
        max_distance: Box<Expr>,
        /// The index of the argument for which the bounds are computed.
        bounds_side: usize,
    },
}

impl SpatialPredicate {
    fn try_new(filter: &Expr) -> Option<Self> {
        if filter.is_volatile() {
            return None;
        }
        let [filter] = as_builtin(filter, BuiltinName::EffectiveBooleanValue)? else {
            return None;
        };

        if let Some((GeoFunction::Relation(relation), [lhs, rhs])) =
            as_geo_function(filter)
        {
            return relation.implies_intersects().then(|| Self::Relation {
                relation,
                lhs: lhs.clone(),
                rhs: rhs.clone(),
            });
        }

        let less = as_builtin(filter, BuiltinName::LessThan)
            .or_else(|| as_builtin(filter, BuiltinName::LessOrEqual));
        let greater = || {
            as_builtin(filter, BuiltinName::GreaterThan)
                .or_else(|| as_builtin(filter, BuiltinName::GreaterOrEqual))
        };
        let (distance, max_distance) = if let Some([lhs, rhs]) = less {
            (lhs, rhs)
        } else if let Some([lhs, rhs]) = greater() {
            (rhs, lhs)
        } else {
            return None;
        };
        let Some((GeoFunction::Distance, [lhs, rhs, unit])) = as_geo_function(distance)
        else {
            return None;
        };
        Some(Self::Distance {
            lhs: lhs.clone(),
            rhs: rhs.clone(),
            unit: Box::new(unit.clone()),
            max_distance: Box::new(max_distance.clone()),
            bounds_side: 0,
        })
    }

    /// Returns the name of SedonaDB's predicate if it is equivalent to the filter.
    fn exact_predicate(&self) -> Option<&'static str> {
        match self {
            Self::Relation { relation, .. } => relation.predicate(),
            Self::Distance { .. } => None,
        }
    }

    /// Determines the components that become the inputs of the join. Returns [None] if the filter
    /// does not connect two components.
    fn assign_sides(self, components: &[Component]) -> Option<Candidate> {
        let find = |expr: &Expr| components.iter().position(|c| c.provides(expr));
        match self {
            Self::Relation { lhs, rhs, relation } => {
                let sides = [find(&lhs)?, find(&rhs)?];
                (sides[0] != sides[1]).then_some(Candidate {
                    predicate: Self::Relation { lhs, rhs, relation },
                    sides,
                })
            }
            Self::Distance {
                lhs,
                rhs,
                unit,
                max_distance,
                ..
            } => {
                let sides = [find(&lhs)?, find(&rhs)?];
                if sides[0] == sides[1] {
                    return None;
                }
                // Prefer the first geometry, as the distance is measured in its CRS.
                let bounds_side = (0..2).find(|side| {
                    [&unit, &max_distance].into_iter().all(|expr| {
                        expr.column_refs().is_empty()
                            || components[sides[*side]].provides(expr)
                    })
                })?;
                Some(Candidate {
                    predicate: Self::Distance {
                        lhs,
                        rhs,
                        unit,
                        max_distance,
                        bounds_side,
                    },
                    sides,
                })
            }
        }
    }
}

/// A [`SpatialPredicate`] that connects two components.
#[derive(Debug)]
struct Candidate {
    predicate: SpatialPredicate,
    /// The indices of the components of the left and the right argument.
    sides: [usize; 2],
}

fn as_builtin(expr: &Expr, name: BuiltinName) -> Option<&[Expr]> {
    match expr {
        Expr::ScalarFunction(ScalarFunction { func, args })
            if func.name() == name.to_string() =>
        {
            Some(args)
        }
        _ => None,
    }
}

fn as_geo_function(expr: &Expr) -> Option<(GeoFunction, &[Expr])> {
    match expr {
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            let udf = func.inner().downcast_ref::<GeoSparqlUdf>()?;
            Some((udf.function(), args))
        }
        _ => None,
    }
}

/// A group of patterns that is connected by shared variables.
#[derive(Debug, Default)]
struct Component {
    patterns: Vec<usize>,
    columns: HashSet<Column>,
}

impl Component {
    /// Returns whether the expression refers to columns of this component and no others.
    fn provides(&self, expr: &Expr) -> bool {
        let columns = expr.column_refs();
        !columns.is_empty() && columns.iter().all(|c| self.columns.contains(*c))
    }
}

fn connected_components(bgp: &ExtractableBgp<'_>) -> Vec<Component> {
    let mut components = Vec::<Component>::new();
    for (idx, pattern) in bgp.patterns().iter().enumerate() {
        let mut current = Component {
            patterns: vec![idx],
            columns: pattern.schema().columns().into_iter().collect(),
        };
        let mut others = Vec::with_capacity(components.len() + 1);
        for component in components {
            if component.columns.is_disjoint(&current.columns) {
                others.push(component);
            } else {
                current.patterns.extend(component.patterns);
                current.columns.extend(component.columns);
            }
        }
        others.push(current);
        components = others;
    }
    components
}

/// An input of the join.
struct Side<'a> {
    component: &'a Component,
    /// The name of the side, which is used for naming the columns.
    name: &'static str,
    /// The expressions that are evaluated for each row of this side.
    values: Vec<(Expr, String)>,
    /// The inputs of the spatial predicate that are computed from the `values`.
    operands: Vec<Expr>,
}

impl<'a> Side<'a> {
    fn new(component: &'a Component, name: &'static str) -> Self {
        Self {
            component,
            name,
            values: Vec::new(),
            operands: Vec::new(),
        }
    }

    /// Returns a column with the result of the expression.
    fn value(&mut self, expr: &Expr) -> Expr {
        let name = match self.values.iter().find(|(e, _)| e == expr) {
            Some((_, name)) => name.clone(),
            None => {
                // Colons are not allowed in the names of variables.
                let name = format!("{}:value{}", self.name, self.values.len());
                self.values.push((expr.clone(), name.clone()));
                name
            }
        };
        Expr::Column(Column::new_unqualified(name))
    }

    /// Returns a column with an input of the spatial predicate.
    fn operand(
        &mut self,
        name: &str,
        operand: JoinOperand,
        args: Vec<Expr>,
        encodings: &RdfFusionEncodings,
    ) -> Expr {
        let name = format!("{}:{name}", self.name);
        let expr = operand.into_udf(encodings.clone()).call(args);
        self.operands.push(expr.alias(&name));
        Expr::Column(Column::new_unqualified(name))
    }

    /// Creates the plan of this side. `filters` are the filters that only refer to this side and
    /// `join_columns` the columns that are used in the filter of the join.
    fn into_plan(
        self,
        bgp: &ExtractableBgp<'_>,
        filters: Vec<Expr>,
        required_columns: &[Column],
        join_columns: &HashSet<Column>,
    ) -> DFResult<LogicalPlan> {
        let required_columns = required_columns
            .iter()
            .filter(|c| self.component.columns.contains(*c))
            .cloned()
            .collect::<Vec<_>>();

        // Columns in `values` are decoded afterward, such that the original columns can remain
        // object ids.
        let filter_columns = filters
            .iter()
            .flat_map(Expr::column_refs)
            .collect::<HashSet<_>>();
        let columns_to_decode = bgp
            .columns_to_decode()
            .iter()
            .filter(|c| filter_columns.contains(c))
            .cloned()
            .collect();
        let projection = required_columns
            .iter()
            .chain(self.values.iter().flat_map(|(expr, _)| expr.column_refs()))
            .cloned()
            .collect::<BTreeSet<_>>();
        let patterns = self
            .component
            .patterns
            .iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|idx| bgp.patterns()[*idx].clone())
            .collect();
        let input = BgpNode::try_new(
            patterns,
            filters,
            Some(projection.into_iter().collect()),
            columns_to_decode,
        )?;
        let input = LogicalPlan::Extension(Extension {
            node: Arc::new(input),
        });

        // Two projections are necessary for evaluating the `values` (i.e., parsing the literals)
        // only once. They are not merged by the optimizer, as the values are used multiple times.
        let input = bgp.project_expressions(input, &required_columns, self.values)?;
        let mut exprs = input
            .schema()
            .columns()
            .into_iter()
            .filter(|c| required_columns.contains(c) || join_columns.contains(c))
            .map(Expr::Column)
            .collect::<Vec<_>>();
        exprs.extend(self.operands);
        Ok(LogicalPlan::Projection(Projection::try_new(
            exprs,
            Arc::new(input),
        )?))
    }
}

/// Creates a regular join that evaluates `candidate` and claims the patterns and filters.
fn create_join(
    bgp: &ExtractableBgp<'_>,
    candidate: &Candidate,
    components: &[Component],
    encodings: &RdfFusionEncodings,
) -> DFResult<(BgpClaim, LogicalPlan)> {
    let [lhs, rhs] = candidate.sides.map(|idx| &components[idx]);
    let mut sides = [Side::new(lhs, "lhs"), Side::new(rhs, "rhs")];

    let mut join_filters =
        create_spatial_predicate(&candidate.predicate, &mut sides, encodings);
    let mut side_filters = [Vec::new(), Vec::new()];
    let mut claimed_filters = Vec::new();
    for (idx, filter) in bgp.filters().iter().enumerate() {
        if filter.is_volatile() {
            continue;
        }
        if let Some(side) = sides.iter().position(|s| s.component.provides(filter)) {
            side_filters[side].push(filter.clone());
            claimed_filters.push(idx);
            continue;
        }

        // Other filters on geometries use the literals that have already been parsed.
        let is_provided = filter
            .column_refs()
            .into_iter()
            .all(|c| lhs.columns.contains(c) || rhs.columns.contains(c));
        if !is_provided
            || filter.column_refs().is_empty()
            || !contains_geo_function(filter)?
        {
            continue;
        }
        claimed_filters.push(idx);
        if !is_evaluated_by_join(filter, &candidate.predicate) {
            join_filters.push(split_by_side(filter.clone(), &mut sides)?);
        }
    }

    let claim = bgp.claim(
        lhs.patterns.iter().chain(&rhs.patterns).copied(),
        claimed_filters,
    )?;
    let required_columns = claim.required_columns();
    let join_columns = join_filters
        .iter()
        .flat_map(Expr::column_refs)
        .cloned()
        .collect::<HashSet<_>>();
    let [lhs, rhs] = sides;
    let [lhs_filters, rhs_filters] = side_filters;
    let lhs = lhs.into_plan(bgp, lhs_filters, &required_columns, &join_columns)?;
    let rhs = rhs.into_plan(bgp, rhs_filters, &required_columns, &join_columns)?;
    let join = LogicalPlanBuilder::from(lhs)
        .join_on(rhs, JoinType::Inner, conjunction(join_filters))?
        .build()?;
    Ok((claim, join))
}

/// Creates the predicate that is evaluated with the spatial index and adds its inputs to the sides.
fn create_spatial_predicate(
    predicate: &SpatialPredicate,
    [lhs_side, rhs_side]: &mut [Side<'_>; 2],
    encodings: &RdfFusionEncodings,
) -> Vec<Expr> {
    match predicate {
        SpatialPredicate::Relation { relation, lhs, rhs } => {
            let geometry = |side: &mut Side<'_>, expr, is_first| {
                let operand = match relation.predicate() {
                    Some(_) => JoinOperand::Relation {
                        relation: *relation,
                        is_first,
                    },
                    None => JoinOperand::Candidate {
                        allow_collections: relation.supports_collections(),
                    },
                };
                let value = side.value(expr);
                side.operand("geometry", operand, vec![value], encodings)
            };
            let args = vec![
                geometry(lhs_side, lhs, true),
                geometry(rhs_side, rhs, false),
            ];
            let name = relation.predicate().unwrap_or("st_intersects");
            vec![st_function(name).call(args)]
        }
        SpatialPredicate::Distance {
            lhs,
            rhs,
            unit,
            max_distance,
            bounds_side,
        } => {
            let is_first = *bounds_side == 0;
            let (bounds, bounds_side, other, other_side) = if is_first {
                (lhs, lhs_side, rhs, rhs_side)
            } else {
                (rhs, rhs_side, lhs, lhs_side)
            };
            let args = [bounds, max_distance, unit]
                .into_iter()
                .map(|expr| {
                    if expr.column_refs().is_empty() {
                        expr.clone()
                    } else {
                        bounds_side.value(expr)
                    }
                })
                .collect();
            let operand = JoinOperand::DistanceBounds { is_first };
            let bounds = bounds_side.operand("bounds", operand, args, encodings);

            let operand = if is_first {
                JoinOperand::Candidate {
                    allow_collections: true,
                }
            } else {
                JoinOperand::FirstOfDistance
            };
            let other = other_side.value(other);
            let other = other_side.operand("geometry", operand, vec![other], encodings);
            let args = if is_first {
                vec![bounds, other]
            } else {
                vec![other, bounds]
            };
            vec![st_function("st_intersects").call(args)]
        }
    }
}

/// Returns whether the spatial predicate of the join is equivalent to the filter.
fn is_evaluated_by_join(filter: &Expr, predicate: &SpatialPredicate) -> bool {
    let (
        Some(SpatialPredicate::Relation {
            relation: r1,
            lhs: l1,
            rhs: r1_arg,
        }),
        SpatialPredicate::Relation { relation, lhs, rhs },
    ) = (SpatialPredicate::try_new(filter), predicate)
    else {
        return false;
    };
    predicate.exact_predicate().is_some()
        && r1 == *relation
        && l1 == *lhs
        && r1_arg == *rhs
}

fn contains_geo_function(expr: &Expr) -> DFResult<bool> {
    let mut found = false;
    expr.apply(|expr| {
        found |= as_geo_function(expr).is_some();
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

/// Replaces the largest parts of the expression that only refer to one side with a column that is
/// computed below the join.
fn split_by_side(expr: Expr, sides: &mut [Side<'_>; 2]) -> DFResult<Expr> {
    if expr.column_refs().is_empty() {
        return Ok(expr);
    }
    if let Some(side) = sides.iter_mut().find(|s| s.component.provides(&expr)) {
        return Ok(side.value(&expr));
    }
    expr.map_children(|expr| split_by_side(expr, sides).map(Transformed::yes))
        .data()
}
