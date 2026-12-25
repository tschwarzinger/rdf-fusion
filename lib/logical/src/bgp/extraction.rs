use crate::bgp::{BgpNode, BgpPushdownRule};
use crate::encoding::object_id::DecodeObjectIdsNode;
use crate::quad_pattern::QuadPatternNode;
use datafusion::common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion::common::{Column, DFSchema, ExprSchema, internal_err, plan_err};
use datafusion::logical_expr::utils::{expr_to_columns, split_conjunction};
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, Projection};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::TermEncoding;
use rdf_fusion_encoding::object_id::is_object_id_data_type;
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_extensions::RdfFusionContextView;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Debug;
use std::sync::Arc;

/// Takes over the evaluation of a part of a BGP.
///
/// Extensions can use this trait to replace some patterns and filters of a [`BgpNode`] with their
/// own logical plan (e.g., a scan of an index or a specialized join). The replacement becomes an
/// input of the remaining BGP and is joined with the remaining patterns as usual.
///
/// # Contract
///
/// - The extraction must fully evaluate the claimed filters, including expression errors (i.e., the
///   replacement does not contain solutions for which a claimed filter is false or an error). The
///   filters are not evaluated again. An extraction that only computes a superset of the solutions
///   must not claim the filter.
/// - The replacement must provide the [`BgpClaim::required_columns`] without null values. Other
///   columns are removed.
/// - The multiplicity of the solutions must not change.
/// - A replacement must not contain the claimed patterns and filters in a form that matches again.
///   The number of replacements is limited in proportion to the number of patterns and filters in the
///   plan. Exceeding this limit is an error.
/// - Filters and projections are not pushed into the BGPs of a replacement. Hence, the extraction
///   should set them when creating a [`BgpNode`].
///
/// The document `misc/design/bgp-extractions.md` describes the contract in detail.
pub trait BgpExtraction: Debug + Send + Sync {
    /// The name of this extraction, which is used in error messages.
    fn name(&self) -> &str;

    /// Tries to replace a part of `bgp`. Returns [None] if this extraction does not apply.
    ///
    /// If a part has been replaced, this method is called again for the remaining BGP and for the
    /// BGPs in the replacement. Hence, the inputs of a BGP are not necessarily quad patterns.
    fn try_extract(
        &self,
        bgp: &ExtractableBgp<'_>,
        context: &BgpExtractionContext<'_>,
    ) -> DFResult<Option<BgpReplacement>>;
}

/// Provides the environment of a [`BgpExtraction`].
pub struct BgpExtractionContext<'a> {
    view: &'a RdfFusionContextView,
    config: &'a dyn OptimizerConfig,
}

impl<'a> BgpExtractionContext<'a> {
    /// Returns the view on the RDF Fusion instance (e.g., for accessing the encodings).
    pub fn view(&self) -> &'a RdfFusionContextView {
        self.view
    }

    /// Returns the configuration of the optimizer, including the options of the session.
    pub fn config(&self) -> &'a dyn OptimizerConfig {
        self.config
    }
}

/// A BGP that is offered to a [`BgpExtraction`].
pub struct ExtractableBgp<'a> {
    bgp: &'a BgpNode,
    filters: Vec<Expr>,
}

impl<'a> ExtractableBgp<'a> {
    /// Creates a new [`ExtractableBgp`].
    pub fn new(bgp: &'a BgpNode) -> Self {
        Self {
            bgp,
            filters: bgp
                .filters
                .iter()
                .flat_map(split_conjunction)
                .cloned()
                .collect(),
        }
    }

    /// Returns the inputs of the BGP. Usually, these are
    /// [`QuadPatternNode`]s.
    pub fn patterns(&self) -> &'a [LogicalPlan] {
        &self.bgp.patterns
    }

    /// Returns the filters of the BGP. Conjunctions are split into separate filters.
    ///
    /// The filters refer to the decoded terms of the [`Self::columns_to_decode`].
    pub fn filters(&self) -> &[Expr] {
        &self.filters
    }

    /// Returns the schema of the BGP's output.
    pub fn schema(&self) -> &'a DFSchema {
        &self.bgp.schema
    }

    /// Returns the columns with object ids that the filters and the output refer to as decoded
    /// (plain) terms.
    pub fn columns_to_decode(&self) -> &'a [Column] {
        &self.bgp.columns_to_decode
    }

    /// Claims the patterns and filters with the given indices.
    pub fn claim(
        &self,
        patterns: impl IntoIterator<Item = usize>,
        filters: impl IntoIterator<Item = usize>,
    ) -> DFResult<BgpClaim> {
        let patterns = patterns.into_iter().collect::<BTreeSet<_>>();
        let filters = filters.into_iter().collect::<BTreeSet<_>>();
        if patterns.last().is_some_and(|i| *i >= self.patterns().len())
            || filters.last().is_some_and(|i| *i >= self.filters.len())
        {
            return internal_err!("Claimed a pattern or a filter that does not exist");
        }

        let mut remaining_columns = HashSet::new();
        for (idx, pattern) in self.patterns().iter().enumerate() {
            if !patterns.contains(&idx) {
                remaining_columns.extend(pattern.schema().columns());
            }
        }
        let mut needed_columns =
            self.schema().columns().into_iter().collect::<HashSet<_>>();
        for (idx, filter) in self.filters.iter().enumerate() {
            if !filters.contains(&idx) {
                expr_to_columns(filter, &mut needed_columns)?;
            }
        }

        let mut seen = HashSet::new();
        let required_columns = patterns
            .iter()
            .flat_map(|idx| self.patterns()[*idx].schema().iter())
            .map(|(qualifier, field)| {
                (Column::new(qualifier.cloned(), field.name()), field)
            })
            .filter(|(column, _)| {
                (needed_columns.contains(column) || remaining_columns.contains(column))
                    && seen.insert(column.clone())
            })
            .map(|(column, field)| RequiredColumn {
                is_join_column: remaining_columns.contains(&column),
                is_decoded: self.columns_to_decode().contains(&column),
                data_type: field.data_type().clone(),
                column,
            })
            .collect();

        Ok(BgpClaim {
            patterns,
            filters,
            required_columns,
        })
    }

    /// Adds columns with the results of `expressions` to `input`, which must provide the columns
    /// of the patterns that are used in the expressions. The expressions can be (parts of) the
    /// [`Self::filters`].
    ///
    /// Expressions that refer to decoded terms use a decoded copy of the column. Hence, the
    /// original column can still be joined with other patterns. Columns that have already been decoded
    /// are used directly. The columns of `input` that are not
    /// part of `columns_to_keep` are removed.
    pub fn project_expressions(
        &self,
        input: LogicalPlan,
        columns_to_keep: &[Column],
        expressions: Vec<(Expr, String)>,
    ) -> DFResult<LogicalPlan> {
        let mut columns = HashSet::new();
        for (expression, _) in &expressions {
            expr_to_columns(expression, &mut columns)?;
        }

        // Create copies of the columns that must be decoded.
        let mut decoded = columns
            .into_iter()
            .filter(|c| {
                self.columns_to_decode().contains(c)
                    && input
                        .schema()
                        .field_from_column(c)
                        .is_ok_and(|f| is_object_id_data_type(f.data_type()))
            })
            .collect::<Vec<_>>();
        decoded.sort();
        let copies = decoded
            .into_iter()
            .map(|c| {
                // Colons are not allowed in the names of variables.
                let name = format!("decoded:{}", c.name);
                (c, Column::new_unqualified(name))
            })
            .collect::<HashMap<_, _>>();
        let input = if copies.is_empty() {
            input
        } else {
            let mut exprs = column_exprs(input.schema().columns());
            let mut names = copies.values().cloned().collect::<Vec<_>>();
            names.sort();
            let mut aliases = copies
                .iter()
                .map(|(column, copy)| Expr::Column(column.clone()).alias(&copy.name))
                .collect::<Vec<_>>();
            aliases.sort_by_key(|alias| alias.schema_name().to_string());
            exprs.extend(aliases);
            let projection = Projection::try_new(exprs, Arc::new(input))?;
            LogicalPlan::Extension(Extension {
                node: Arc::new(DecodeObjectIdsNode::try_new(
                    LogicalPlan::Projection(projection),
                    names,
                )?),
            })
        };

        let mut exprs = column_exprs(
            input
                .schema()
                .columns()
                .into_iter()
                .filter(|c| columns_to_keep.contains(c)),
        );
        for (expression, name) in expressions {
            let expression = expression
                .transform(|expr| {
                    Ok(match &expr {
                        Expr::Column(c) if copies.contains_key(c) => {
                            Transformed::yes(Expr::Column(copies[c].clone()))
                        }
                        _ => Transformed::no(expr),
                    })
                })
                .data()?;
            exprs.push(expression.alias(name));
        }
        Ok(LogicalPlan::Projection(Projection::try_new(
            exprs,
            Arc::new(input),
        )?))
    }
}

fn column_exprs(columns: impl IntoIterator<Item = Column>) -> Vec<Expr> {
    columns.into_iter().map(Expr::Column).collect()
}

/// The patterns and filters of a BGP that are claimed by a [`BgpExtraction`].
#[derive(Debug, Clone)]
pub struct BgpClaim {
    patterns: BTreeSet<usize>,
    filters: BTreeSet<usize>,
    required_columns: Vec<RequiredColumn>,
}

#[derive(Debug, Clone)]
struct RequiredColumn {
    column: Column,
    data_type: datafusion::arrow::datatypes::DataType,
    /// Whether the column is shared with a pattern that has not been claimed.
    is_join_column: bool,
    /// Whether the BGP decodes the column.
    is_decoded: bool,
}

impl BgpClaim {
    /// Returns the columns of the claimed patterns that the replacement must provide.
    ///
    /// The columns must have the same types as in the claimed patterns. As an exception, object ids
    /// can already be decoded to plain terms if they are part of the
    /// [`ExtractableBgp::columns_to_decode`] and not shared with one of the remaining patterns.
    pub fn required_columns(&self) -> Vec<Column> {
        self.required_columns
            .iter()
            .map(|c| c.column.clone())
            .collect()
    }

    /// Creates a replacement for the claimed patterns and filters.
    pub fn replace_with(self, plan: LogicalPlan) -> BgpReplacement {
        BgpReplacement { claim: self, plan }
    }
}

/// The result of a [`BgpExtraction`].
///
/// The fields are private such that further (optional) properties can be added, for example,
/// estimates for a cost-based decision.
#[derive(Debug, Clone)]
pub struct BgpReplacement {
    claim: BgpClaim,
    plan: LogicalPlan,
}

/// Applies the registered [`BgpExtraction`]s to all [`BgpNode`]s in a plan.
///
/// This rule must run after the filters and projections have been pushed into the BGPs (see
/// [`BgpPushdownRule`]).
#[derive(Debug)]
pub struct BgpExtractionRule {
    view: RdfFusionContextView,
    extractions: Vec<Arc<dyn BgpExtraction>>,
}

impl BgpExtractionRule {
    /// Creates a new [`BgpExtractionRule`]. If multiple extractions apply, the first one is used.
    pub fn new(
        view: RdfFusionContextView,
        extractions: Vec<Arc<dyn BgpExtraction>>,
    ) -> Self {
        Self { view, extractions }
    }

    /// Applies the extractions to all BGPs in `plan`.
    ///
    /// The inputs of a BGP are visited after the BGP itself. This includes the BGPs in
    /// replacements.
    fn rewrite_plan(
        &self,
        plan: LogicalPlan,
        state: &mut ExtractionState<'_>,
    ) -> DFResult<Transformed<LogicalPlan>> {
        let rewritten = match self.rewrite_node(&plan, state)? {
            Some(rewritten) => Transformed::yes(rewritten),
            None => Transformed::no(plan),
        };
        let is_bgp = as_bgp(&rewritten.data).is_some();
        rewritten.transform_data(|plan| {
            plan.map_children(|child| {
                if is_bgp && is_quad_pattern(&child) {
                    Ok(Transformed::no(child))
                } else {
                    self.rewrite_plan(child, state)
                }
            })
        })
    }

    /// Applies the extractions to `plan` without considering its inputs.
    fn rewrite_node(
        &self,
        plan: &LogicalPlan,
        state: &mut ExtractionState<'_>,
    ) -> DFResult<Option<LogicalPlan>> {
        if let Some(bgp) = as_bgp(plan) {
            return self.extract_all(bgp, state);
        }

        // BGPs with a single pattern are represented by a quad pattern without a BGP node.
        let Some(plan) = wrap_quad_pattern(plan)? else {
            return Ok(None);
        };
        let plan = BgpPushdownRule
            .rewrite(plan, state.context.config)?
            .data
            .transform_down(|plan| {
                Ok(match as_bgp(&plan) {
                    None => Transformed::no(plan),
                    Some(bgp) => match self.extract_all(bgp, state)? {
                        None => Transformed::no(plan),
                        Some(plan) => {
                            Transformed::new(plan, true, TreeNodeRecursion::Stop)
                        }
                    },
                })
            })?;
        Ok(plan.transformed.then_some(plan.data))
    }

    /// Applies the extractions to `bgp` until none of them matches.
    fn extract_all(
        &self,
        bgp: &BgpNode,
        state: &mut ExtractionState<'_>,
    ) -> DFResult<Option<LogicalPlan>> {
        let mut current: Option<BgpNode> = None;
        while let Some((bgp, name)) =
            self.extract(current.as_ref().unwrap_or(bgp), &state.context)?
        {
            if state.remaining_replacements == 0 {
                return plan_err!(
                    "The BGP extraction '{name}' has been applied too often. A replacement must not contain the claimed patterns and filters in a form that matches again."
                );
            }
            state.remaining_replacements -= 1;
            current = Some(bgp);
        }
        Ok(current.map(|bgp| {
            LogicalPlan::Extension(Extension {
                node: Arc::new(bgp),
            })
        }))
    }

    /// Applies the first matching extraction.
    fn extract(
        &self,
        bgp: &BgpNode,
        context: &BgpExtractionContext<'_>,
    ) -> DFResult<Option<(BgpNode, &str)>> {
        let extractable = ExtractableBgp::new(bgp);
        for extraction in &self.extractions {
            if let Some(replacement) = extraction.try_extract(&extractable, context)? {
                let name = extraction.name();
                return match apply_replacement(&extractable, replacement) {
                    Ok(bgp) => Ok(Some((bgp, name))),
                    Err(err) => Err(err.context(format!(
                        "The BGP extraction '{name}' returned an invalid replacement"
                    ))),
                };
            }
        }
        Ok(None)
    }
}

/// The maximum number of replacements for each pattern and filter in a plan. A replacement can contain
/// patterns and filters that are replaced by other extractions.
const MAX_REPLACEMENTS_PER_ITEM: usize = 8;

/// The state of a single run of the [`BgpExtractionRule`].
struct ExtractionState<'a> {
    context: BgpExtractionContext<'a>,
    /// Limits the number of replacements to guarantee termination.
    remaining_replacements: usize,
}

impl OptimizerRule for BgpExtractionRule {
    fn name(&self) -> &str {
        "BgpExtractionRule"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        let mut state = ExtractionState {
            context: BgpExtractionContext {
                view: &self.view,
                config,
            },
            remaining_replacements: count_patterns_and_filters(&plan)?
                * MAX_REPLACEMENTS_PER_ITEM,
        };
        self.rewrite_plan(plan, &mut state)
    }
}

/// Returns the number of patterns and filters in `plan`.
fn count_patterns_and_filters(plan: &LogicalPlan) -> DFResult<usize> {
    let count_conjuncts = |filters: &[Expr]| {
        filters
            .iter()
            .map(|filter| split_conjunction(filter).len())
            .sum::<usize>()
    };

    let mut result = 0;
    plan.apply(|plan| {
        result += match plan {
            LogicalPlan::Filter(filter) => {
                count_conjuncts(std::slice::from_ref(&filter.predicate))
            }
            _ if is_quad_pattern(plan) => 1,
            _ => as_bgp(plan).map_or(0, |bgp| {
                let other_patterns =
                    bgp.patterns.iter().filter(|p| !is_quad_pattern(p)).count();
                other_patterns + count_conjuncts(&bgp.filters)
            }),
        };
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(result)
}

/// If `plan` consists of a quad pattern below any number of filters, projections, and decodings,
/// this function returns the same plan with a [`BgpNode`] around the quad pattern.
fn wrap_quad_pattern(plan: &LogicalPlan) -> DFResult<Option<LogicalPlan>> {
    let input = match plan {
        _ if is_quad_pattern(plan) => {
            let bgp = BgpNode::try_new(vec![plan.clone()], vec![], None, vec![])?;
            return Ok(Some(LogicalPlan::Extension(Extension {
                node: Arc::new(bgp),
            })));
        }
        LogicalPlan::Filter(filter) => filter.input.as_ref(),
        LogicalPlan::Projection(projection) => projection.input.as_ref(),
        LogicalPlan::Extension(Extension { node })
            if node.as_any().is::<DecodeObjectIdsNode>() =>
        {
            node.inputs()[0]
        }
        _ => return Ok(None),
    };
    wrap_quad_pattern(input)?
        .map(|input| plan.with_new_exprs(plan.expressions(), vec![input]))
        .transpose()
}

fn is_quad_pattern(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Extension(Extension { node }) if node.as_any().is::<QuadPatternNode>()
    )
}

fn as_bgp(plan: &LogicalPlan) -> Option<&BgpNode> {
    match plan {
        LogicalPlan::Extension(Extension { node }) => {
            node.as_any().downcast_ref::<BgpNode>()
        }
        _ => None,
    }
}

/// Creates the BGP with the remaining patterns and the replacement.
fn apply_replacement(
    bgp: &ExtractableBgp<'_>,
    replacement: BgpReplacement,
) -> DFResult<BgpNode> {
    let BgpReplacement { claim, plan } = replacement;

    // Check the columns and determine which of them have already been decoded.
    let mut decoded_columns = HashSet::new();
    for required in &claim.required_columns {
        let column = &required.column;
        let Some(field) = plan
            .schema()
            .iter()
            .find(|(qualifier, field)| {
                *qualifier == column.relation.as_ref() && field.name() == &column.name
            })
            .map(|(_, field)| field)
        else {
            return internal_err!("The required column '{column}' is missing");
        };
        if field.data_type() == &required.data_type {
            continue;
        }
        if required.is_decoded
            && !required.is_join_column
            && field.data_type() == PLAIN_TERM_ENCODING.data_type()
        {
            decoded_columns.insert(column.clone());
        } else {
            return internal_err!(
                "The column '{column}' has the type {}, but expected {}",
                field.data_type(),
                required.data_type
            );
        }
    }

    // Additional columns could accidentally be joined with the remaining patterns. If no pattern has
    // been claimed, all columns are join columns.
    let columns = if claim.patterns.is_empty() {
        for (qualifier, field) in plan.schema().iter() {
            let exists = bgp.patterns().iter().any(|p| {
                p.schema().iter().any(|(q, f)| {
                    q == qualifier
                        && f.name() == field.name()
                        && f.data_type() == field.data_type()
                })
            });
            if !exists {
                return internal_err!(
                    "The column '{}' does not exist in the BGP",
                    field.name()
                );
            }
        }
        plan.schema().columns()
    } else {
        claim.required_columns()
    };
    let plan = if plan.schema().columns() == columns {
        plan
    } else {
        LogicalPlan::Projection(Projection::try_new(
            column_exprs(columns),
            Arc::new(plan),
        )?)
    };

    let mut patterns = Vec::with_capacity(bgp.patterns().len() + 1);
    let mut plan = Some(plan);
    for (idx, pattern) in bgp.patterns().iter().enumerate() {
        if claim.patterns.contains(&idx) {
            // The replacement has the position of the first claimed pattern.
            patterns.extend(plan.take());
        } else {
            patterns.push(pattern.clone());
        }
    }
    patterns.extend(plan);

    let filters = bgp
        .filters()
        .iter()
        .enumerate()
        .filter(|(idx, _)| !claim.filters.contains(idx))
        .map(|(_, filter)| filter.clone())
        .collect();

    // The order of the columns must not change and columns that are not required no longer exist.
    let projection = bgp.schema().columns();
    let columns_to_decode = bgp
        .columns_to_decode()
        .iter()
        .filter(|c| {
            !decoded_columns.contains(c)
                && patterns.iter().any(|p| p.schema().has_column(c))
        })
        .cloned()
        .collect();

    let result =
        BgpNode::try_new(patterns, filters, Some(projection), columns_to_decode)?;
    if !result
        .schema
        .logically_equivalent_names_and_types(bgp.schema())
    {
        return internal_err!(
            "The schema of the BGP changed from {} to {}",
            bgp.schema(),
            result.schema
        );
    }
    Ok(result)
}
