use crate::encoding::object_id::{
    DecodeObjectIdsNode, EncodeAsObjectIdNode, encode_object_id_constant,
    try_extract_encode_object_id_constant,
};
use crate::expr::expr_data_type;
use crate::extend::ExtendNode;
use crate::join::{SparqlJoinNode, SparqlJoinType, compute_sparql_join_columns};
use crate::logical_plan_builder_context::RdfFusionLogicalPlanBuilderContext;
use crate::minus::MinusNode;
use crate::patterns::PatternNode;
use crate::{RdfFusionExprBuilder, RdfFusionExprBuilderContext};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    Column, DFSchema, DFSchemaRef, JoinType, NullEquality, internal_datafusion_err,
    internal_err, plan_datafusion_err, plan_err,
};
use datafusion::common::{ExprSchema, ScalarValue};
use datafusion::functions_aggregate::first_last::first_value;
use datafusion::logical_expr::utils::expr_to_columns;
use datafusion::logical_expr::{
    BinaryExpr, Expr, Extension, LogicalPlan, LogicalPlanBuilder, Operator, Sort,
    SortExpr, UserDefinedLogicalNode, col,
};
use datafusion::logical_expr::{Projection, Union, lit};
use itertools::Itertools;
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_common::{DFResult, TermPattern};
use rdf_fusion_common::{RdfSortOrder, Variable};
use rdf_fusion_encoding::object_id::ObjectIdEncoding;
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_encoding::{EncodingName, TermEncoding};
use rdf_fusion_extensions::functions::BuiltinName;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock};

/// A convenient builder for programmatically creating SPARQL queries.
///
/// # Example
///
/// The following example creates a query that selects the subject of each triple.
///
/// ```rust
/// # use std::sync::Arc;
/// # use datafusion::logical_expr::LogicalPlan;
/// # use rdf_fusion_extensions::RdfFusionContextView;
/// # use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
/// # use rdf_fusion_encoding::{QuadStorageEncoding, RdfFusionEncodings};
/// # use rdf_fusion_encoding::string::STRING_ENCODING;
/// # use rdf_fusion_encoding::typed_family::TypedFamilyEncoding;
/// # use rdf_fusion_logical::RdfFusionLogicalPlanBuilderContext;
/// # use rdf_fusion_functions::registry::DefaultRdfFusionFunctionRegistry;
/// # use rdf_fusion_common::{NamedNodePattern, TermPattern, TriplePattern, Variable};
/// # use rdf_fusion_logical::ActiveGraph;
/// # let encodings = RdfFusionEncodings::new(
/// #     Arc::clone(&PLAIN_TERM_ENCODING),
/// #     Arc::new(TypedFamilyEncoding::default()),
/// #     None,
/// #     Arc::clone(&STRING_ENCODING)
/// # );
/// # let rdf_fusion_context = RdfFusionContextView::new(
/// #     Arc::new(DefaultRdfFusionFunctionRegistry::new(encodings.clone())),
/// #     encodings,
/// #     QuadStorageEncoding::PlainTerm
/// # );
///
/// let subject = Variable::new_unchecked("s");
/// let predicate = Variable::new_unchecked("p");
/// let object = Variable::new_unchecked("o");
///
/// let pattern = TriplePattern {
///     subject: TermPattern::Variable(subject.clone()),
///     predicate: NamedNodePattern::Variable(predicate),
///     object: TermPattern::Variable(object),
/// };
///
/// let builder_context = RdfFusionLogicalPlanBuilderContext::new(rdf_fusion_context);
/// let plan: LogicalPlan = builder_context
///     .create_pattern(ActiveGraph::DefaultGraph, None, pattern)
///     .project(&[subject])
///     .unwrap()
///     .build()
///     .unwrap();
///
/// # drop(plan)
/// ```
#[derive(Debug, Clone)]
pub struct RdfFusionLogicalPlanBuilder {
    /// The inner DataFusion [LogicalPlanBuilder].
    ///
    /// We do not use [LogicalPlan] directly as we want to leverage the convenience (and validation)
    /// that the [LogicalPlanBuilder] provides.
    plan_builder: LogicalPlanBuilder,
    /// Contains the decoded schema of the current logical plan, computed lazily on first access.
    decoded_schema: OnceLock<DFSchemaRef>,
    /// The context for the builder.
    context: RdfFusionLogicalPlanBuilderContext,
}

impl RdfFusionLogicalPlanBuilder {
    /// Creates a new [`RdfFusionLogicalPlanBuilder`] ensuring that the decoded schema is consistent
    /// with the current plan's schema.
    fn new_with_builder(
        context: RdfFusionLogicalPlanBuilderContext,
        plan_builder: LogicalPlanBuilder,
    ) -> Self {
        Self {
            plan_builder,
            decoded_schema: OnceLock::new(),
            context,
        }
    }

    /// Creates a new [RdfFusionLogicalPlanBuilder] with an existing `plan`.
    pub(crate) fn new(
        context: RdfFusionLogicalPlanBuilderContext,
        plan: Arc<LogicalPlan>,
    ) -> Self {
        let plan_builder = LogicalPlanBuilder::new_from_arc(plan);
        Self::new_with_builder(context, plan_builder)
    }

    /// Projects the current plan to a new set of variables.
    pub fn project(self, variables: &[Variable]) -> DFResult<Self> {
        let plan_builder = self.plan_builder.project(
            variables
                .iter()
                .map(|v| col(Column::new_unqualified(v.as_str()))),
        )?;
        Ok(Self::new_with_builder(self.context.clone(), plan_builder))
    }

    /// Applies a filter using `expression`.
    ///
    /// The filter expression is evaluated for each solution. If the effective boolean value of the
    /// expression is `true`, the solution is kept; otherwise, it is discarded.
    ///
    /// If the expression does not evaluate to a boolean, its effective boolean value is
    /// determined according to SPARQL rules.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Effective Boolean Value (EBV)](https://www.w3.org/TR/sparql11-query/#ebv)
    pub fn filter(self, expression: Expr) -> DFResult<RdfFusionLogicalPlanBuilder> {
        let (decoded, expression) = self.decode_for_filter(expression)?;
        let data_type = expr_data_type(&expression, decoded.schema())?;
        let expression = match data_type {
            DataType::Boolean => expression,
            _ => decoded
                .expr_builder(expression)?
                .build_effective_boolean_value()?,
        };
        if expression.column_refs().is_empty()
            && contains_scalar_subquery(&expression)?
            && contains_global_aggregate(decoded.plan_builder.plan())?
        {
            return decoded.filter_global_aggregate(expression);
        }

        Ok(Self::new_with_builder(
            decoded.context.clone(),
            decoded.plan_builder.filter(expression)?,
        ))
    }

    /// Applies a filter without references to the columns of the current plan.
    ///
    /// DataFusion pushes these filters into the input of an aggregation, even if the aggregation
    /// does not have groups. This is wrong, as such an aggregation also returns a row for an empty
    /// input. Therefore, this method evaluates the filter on a separate row.
    fn filter_global_aggregate(self, expression: Expr) -> DFResult<Self> {
        const CONDITION: &str = "__condition__";
        let columns = self.schema().columns();
        let condition = LogicalPlanBuilder::empty(true)
            .project([lit(true).alias(CONDITION)])?
            .filter(expression)?
            .build()?;
        Self::new_with_builder(self.context, self.plan_builder.cross_join(condition)?)
            .select_columns(columns)
    }

    /// Extends the current plan with a new variable binding.
    pub fn extend(
        self,
        variable: Variable,
        expr: Expr,
    ) -> DFResult<RdfFusionLogicalPlanBuilder> {
        if contains_exists(&expr)? {
            let mut columns = self.schema().columns();
            columns.push(Column::new_unqualified(variable.as_str()));
            let (builder, exprs) = self.evaluate_exists(vec![expr])?;
            let [expr] = expect_expressions(exprs)?;
            return builder.extend(variable, expr)?.select_columns(columns);
        }

        let decoded = self.decode_for_exprs(std::slice::from_ref(&expr))?;
        let inner = decoded.plan_builder.build()?;
        let extend_node = ExtendNode::try_new(inner, variable, expr)?;
        Ok(Self::new_with_builder(
            decoded.context.clone(),
            create_extension_plan(extend_node),
        ))
    }

    /// Creates a join node of two logical plans that contain encoded RDF Terms.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Compatible Mappings](https://www.w3.org/TR/sparql11-query/#defn_algCompatibleMapping)
    pub fn join(
        self,
        rhs: LogicalPlan,
        join_type: SparqlJoinType,
        filter: Option<Expr>,
    ) -> DFResult<RdfFusionLogicalPlanBuilder> {
        if let Some(filter) = &filter
            && contains_exists(filter)?
        {
            let filter = filter.clone();
            return match join_type {
                SparqlJoinType::Inner => self.join(rhs, join_type, None)?.filter(filter),
                SparqlJoinType::Left => self.left_join_with_exists(rhs, filter),
            };
        }

        let context = self.context.clone();
        let mut lhs = self;
        let mut rhs = rhs;
        let filter = filter;

        if let Some(f) = &filter {
            let lhs_decoded = lhs.decode_for_exprs(std::slice::from_ref(f))?;
            lhs = lhs_decoded;

            let rhs_builder = context.create(Arc::new(rhs));
            let rhs_decoded = rhs_builder.decode_for_exprs(std::slice::from_ref(f))?;
            rhs = rhs_decoded.build()?;
        }

        let filter_schema = Arc::clone(lhs.schema());
        let (lhs, rhs) = lhs.align_encodings_of_common_columns(rhs)?;
        let join_node = SparqlJoinNode::try_new(
            context.encodings().clone(),
            lhs.build()?,
            rhs,
            filter,
            join_type,
        )?;

        Ok(Self::new_with_builder(
            context,
            LogicalPlanBuilder::new(LogicalPlan::Extension(Extension {
                node: Arc::new(join_node),
            })),
        ))
    }

    /// Creates a left join with a `filter` that contains an `EXISTS` pattern.
    ///
    /// DataFusion does not support these filters. Therefore, this method creates a union of the
    /// solutions of the inner join and the solutions of the left side that are not part of the
    /// inner join.
    ///
    /// The plan of the left side is evaluated twice.
    fn left_join_with_exists(self, rhs: LogicalPlan, filter: Expr) -> DFResult<Self> {
        const COPY_PREFIX: &str = "__lhs__";
        const MATCHED: &str = "__matched__";

        let context = self.context.clone();
        let lhs_columns = self.schema().columns();
        let lhs = self.plan_builder.build()?;

        // The join can bind variables that are unbound in the left side.
        let copies = lhs_columns
            .iter()
            .map(|c| col(c.clone()).alias(format!("{COPY_PREFIX}{}", c.name())));
        let lhs_with_copies = LogicalPlanBuilder::new(lhs.clone())
        if lhs_columns.is_empty() {
            // The anti join requires at least one column.
            const PLACEHOLDER: &str = "__placeholder__";
            let null = ScalarValue::try_from(PLAIN_TERM_ENCODING.data_type())?;
            let lhs = self.plan_builder.project([lit(null).alias(PLACEHOLDER)])?;
            let rhs_columns = rhs.schema().columns();
            return Self::new_with_builder(context, lhs)
                .left_join_with_exists(rhs, filter)?
                .select_columns(rhs_columns);
        }

            .project(lhs_columns.iter().cloned().map(col).chain(copies))?
            .build()?;
        let matched = context
            .create(Arc::new(lhs_with_copies))
            .join(rhs, SparqlJoinType::Inner, None)?
            .filter(filter)?;

        let (copies, result_columns) = matched
            .schema()
            .columns()
            .into_iter()
            .partition::<Vec<_>, _>(|c| c.name().starts_with(COPY_PREFIX));
        let matched_lhs = matched
            .plan_builder
            .clone()
            .project(copies.iter().cloned().map(col))?
            .alias(MATCHED)?
            .build()?;
        let matched = matched.select_columns(result_columns)?;

        let copy =
            |c: &Column| Column::new(Some(MATCHED), format!("{COPY_PREFIX}{}", c.name()));
        let unmatched = LogicalPlanBuilder::new(lhs)
            .join_detailed(
                matched_lhs,
                JoinType::LeftAnti,
                (
                    lhs_columns.clone(),
                    lhs_columns.iter().map(copy).collect::<Vec<_>>(),
                ),
                None,
                NullEquality::NullEqualsNull,
            )?
            .build()?;

        matched.union(unmatched)
    }

    /// Evaluates all `EXISTS` patterns in `exprs` and replaces them with references to additional
    /// columns of the returned plan.
    ///
    /// DataFusion only supports `EXISTS` in filters. This method is necessary for all other
    /// operators. The caller must remove the additional columns.
    fn evaluate_exists(self, exprs: Vec<Expr>) -> DFResult<(Self, Vec<Expr>)> {
        let context = self.context.clone();
        let decoded = self.decode_for_exprs(&exprs)?;
        let mut plan = decoded.plan_builder.build()?;

        let exprs = exprs
            .into_iter()
            .map(|expr| {
                let expr = expr.transform_up(|expr| {
                    let Expr::Exists(exists) = expr else {
                        return Ok(Transformed::no(expr));
                    };
                    let name = format!("__exists_{}", plan.schema().fields().len());
                    let input = std::mem::take(&mut plan);
                    plan = add_exists_column(input, &exists.subquery.subquery, &name)?;
                    let result = col(Column::new_unqualified(name));
                    Ok(Transformed::yes(if exists.negated {
                        !result
                    } else {
                        result
                    }))
                })?;
                Ok(expr.data)
            })
            .collect::<DFResult<Vec<_>>>()?;

        Ok((context.create(Arc::new(plan)), exprs))
    }

    /// Projects the current plan to the given columns.
    fn select_columns(self, columns: Vec<Column>) -> DFResult<Self> {
        Ok(Self::new_with_builder(
            self.context,
            self.plan_builder.project(columns.into_iter().map(col))?,
        ))
    }

    /// Creates a limit node that applies skip (`start`) and fetch (`length`) to `inner`.
    pub fn slice(
        self,
        start: usize,
        length: Option<usize>,
    ) -> DFResult<RdfFusionLogicalPlanBuilder> {
        Ok(Self::new_with_builder(
            self.context.clone(),
            self.plan_builder.limit(start, length)?,
        ))
    }

    /// Sorts the current plan by a given set of expressions.
    pub fn sort(self, expr: Vec<SortExpr>) -> DFResult<RdfFusionLogicalPlanBuilder> {
        let sort_exprs: Vec<_> = expr.iter().map(|se| se.expr.clone()).collect();
        if contains_any_exists(&sort_exprs)? {
            let columns = self.schema().columns();
            let (builder, sort_exprs) = self.evaluate_exists(sort_exprs)?;
            let expr = expr
                .into_iter()
                .zip(sort_exprs)
                .map(|(sort, expr)| sort.with_expr(expr))
                .collect();
            return builder.sort(expr)?.select_columns(columns);
        }
        let decoded = self.decode_for_exprs(&sort_exprs)?;

        let context = decoded.context.clone();
        let plan = LogicalPlan::Sort(Sort {
            input: Arc::new(decoded.build()?),
            expr,
            fetch: None,
        });

        Ok(Self::new_with_builder(
            context,
            LogicalPlanBuilder::new(plan),
        ))
    }

    /// Creates a union of the current plan and another plan.
    pub fn union(self, rhs: LogicalPlan) -> DFResult<RdfFusionLogicalPlanBuilder> {
        let context = self.context.clone();

        let (lhs, rhs) = self.align_encodings_of_common_columns(rhs)?;
        let union = lhs.plan_builder.union_by_name(rhs)?.build()?;
        Ok(Self::new_with_builder(
            context,
            LogicalPlanBuilder::new(type_union_nulls(union)?),
        ))
    }

    /// Subtracts the results of another plan from the current plan.
    pub fn minus(self, rhs: LogicalPlan) -> DFResult<RdfFusionLogicalPlanBuilder> {
        let (lhs, rhs) = self.align_encodings_of_common_columns(rhs)?;
        let minus_node = MinusNode::new(lhs.plan_builder.build()?, rhs);
        Ok(Self::new_with_builder(
            lhs.context,
            create_extension_plan(minus_node),
        ))
    }

    /// Groups the current plan by a set of variables and applies aggregate expressions.
    pub fn group(
        self,
        variables: &[Variable],
        aggregates: &[(Variable, Expr)],
    ) -> DFResult<RdfFusionLogicalPlanBuilder> {
        let decode_exprs = aggregates.iter().map(|(_, e)| e.clone()).collect_vec();
        if contains_any_exists(&decode_exprs)? {
            let (builder, exprs) = self.evaluate_exists(decode_exprs)?;
            let aggregates = aggregates
                .iter()
                .zip(exprs)
                .map(|((variable, _), expr)| (variable.clone(), expr))
                .collect::<Vec<_>>();
            return builder.group(variables, &aggregates);
        }
        let decoded = self.decode_for_exprs(&decode_exprs)?;

        let group_expr = variables
            .iter()
            .map(|v| decoded.create_group_expr(v))
            .collect::<DFResult<Vec<_>>>()?;
        let aggr_expr = aggregates
            .iter()
            .map(|(v, e)| e.clone().alias(v.as_str()))
            .collect::<Vec<_>>();

        Ok(Self::new_with_builder(
            decoded.context,
            decoded.plan_builder.aggregate(group_expr, aggr_expr)?,
        ))
    }

    /// Creates an [Expr] that ensures that the grouped values uses an [EncodingName::PlainTerm]
    /// encoding.
    fn create_group_expr(&self, v: &Variable) -> DFResult<Expr> {
        let expr = self
            .expr_builder_root()
            .variable(v.as_ref())?
            .with_any_encoding(&[
                EncodingName::PlainTerm,
                EncodingName::String,
                EncodingName::ObjectId,
            ])?
            .build()?;
        if matches!(&expr, Expr::Column(c) if c.relation.is_none() && c.name == v.as_str())
        {
            Ok(expr)
        } else {
            Ok(expr.alias(v.as_str()))
        }
    }

    /// Removes duplicate solutions from the current plan.
    pub fn distinct(self) -> DFResult<RdfFusionLogicalPlanBuilder> {
        Ok(Self::new_with_builder(
            self.context,
            self.plan_builder.distinct()?,
        ))
    }

    /// Removes duplicate solutions from the current plan, but might keep some.
    ///
    /// In this implementation, we treat `REDUCED` as `DISTINCT`.
    pub fn reduced(self) -> DFResult<RdfFusionLogicalPlanBuilder> {
        self.distinct()
    }

    /// Projects the current plan to `variables`, removes duplicate solutions, and sorts the result.
    ///
    /// `sorts` can refer to columns that are not part of `variables`. In this case, the position
    /// of a solution is the position of its first duplicate.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Converting Solution Modifiers](https://www.w3.org/TR/sparql11-query/#convertSolMod)
    pub fn project_distinct_with_sort(
        self,
        variables: &[Variable],
        sorts: Vec<SortExpr>,
    ) -> DFResult<RdfFusionLogicalPlanBuilder> {
        if sorts.is_empty() || variables.is_empty() {
            return self.project(variables)?.distinct();
        }

        let mut sort_columns = HashSet::new();
        for sort in &sorts {
            expr_to_columns(&sort.expr, &mut sort_columns)?;
            sort.expr.apply(|expr| {
                if let Expr::Exists(exists) = expr {
                    for expr in &exists.subquery.outer_ref_columns {
                        if let Expr::OuterReferenceColumn(_, column) = expr {
                            sort_columns.insert(column.clone());
                        }
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        let only_uses_projected_columns = sort_columns
            .iter()
            .all(|c| variables.iter().any(|v| v.as_str() == c.name()));
        if only_uses_projected_columns {
            return self.project(variables)?.distinct()?.sort(sorts);
        }

        let sort_exprs = sorts.iter().map(|s| s.expr.clone()).collect::<Vec<_>>();
        let (builder, sort_exprs) = self.evaluate_exists(sort_exprs)?;
        let sort_column = |i: usize| Column::new_unqualified(format!("__sort_{i}"));

        // Duplicate expressions in the ordering are not supported by DataFusion and do not
        // influence the result.
        let mut keys = Vec::<(Expr, SortExpr)>::new();
        for (expr, sort) in sort_exprs.into_iter().zip(sorts) {
            if keys.iter().all(|(other, _)| other != &expr) {
                let sort = sort.with_expr(col(sort_column(keys.len())));
                keys.push((expr, sort));
            }
        }

        let context = builder.context.clone();
        let mut projections = variables
            .iter()
            .map(|v| col(Column::new_unqualified(v.as_str())))
            .collect::<Vec<_>>();
        projections.extend(
            keys.iter()
                .enumerate()
                .map(|(i, (expr, _))| expr.clone().alias(sort_column(i).name)),
        );
        let input = Self::new_with_builder(
            context.clone(),
            builder.plan_builder.project(projections)?,
        );

        let sorts = keys.into_iter().map(|(_, sort)| sort).collect::<Vec<_>>();
        let group_exprs = variables
            .iter()
            .map(|v| input.create_group_expr(v))
            .collect::<DFResult<Vec<_>>>()?;
        let first_keys = (0..sorts.len())
            .map(|i| {
                first_value(col(sort_column(i)), sorts.clone()).alias(sort_column(i).name)
            })
            .collect::<Vec<_>>();
        let plan = input
            .plan_builder
            .aggregate(group_exprs, first_keys)?
            .sort(sorts)?;
        Self::new_with_builder(context, plan).project(variables)
    }

    /// Removes duplicate solutions from the current plan.
    pub fn pattern(
        self,
        pattern: Vec<Option<TermPattern>>,
    ) -> DFResult<RdfFusionLogicalPlanBuilder> {
        let pattern_node = PatternNode::try_new(self.plan_builder.build()?, pattern)?;
        Ok(Self::new_with_builder(
            self.context,
            LogicalPlanBuilder::from(LogicalPlan::Extension(Extension {
                node: Arc::new(pattern_node),
            })),
        ))
    }

    /// Ensures all columns are encoded as the given encoding.
    pub fn with_encoding(
        self,
        encoding_name: EncodingName,
    ) -> DFResult<RdfFusionLogicalPlanBuilder> {
        if encoding_name == EncodingName::ObjectId {
            let object_id_encoding =
                self.context.encodings().object_id().ok_or_else(|| {
                    plan_datafusion_err!("Object ID encoding not configured")
                })?;
            let node = EncodeAsObjectIdNode::try_new(
                self.plan_builder.build()?,
                object_id_encoding.object_id_data_type(),
            )?;
            return Ok(Self::new_with_builder(
                self.context.clone(),
                create_extension_plan(node),
            ));
        }

        let target_data_type = match encoding_name {
            EncodingName::PlainTerm => self.context.encodings().plain_term().data_type(),
            EncodingName::TypedFamily => {
                self.context.encodings().typed_family().data_type()
            }
            EncodingName::String => {
                self.context.encodings().string_encoding().data_type()
            }
            EncodingName::ObjectId => unreachable!("Handled above"),
        };
        if self
            .schema()
            .fields()
            .iter()
            .all(|f| f.data_type() == target_data_type)
        {
            return Ok(self);
        }

        let columns = self.schema().columns();
        let exprs: Vec<Expr> = columns.iter().map(|c| col(c.clone())).collect();
        let builder = self.decode_for_exprs(&exprs)?;

        let schema = builder.schema();
        let mut proj_exprs = Vec::new();
        let mut needs_projection = false;
        for column in schema.columns() {
            let expr = builder
                .expr_builder(col(column.clone()))?
                .with_encoding(encoding_name)?
                .build()?;

            let is_column = matches!(&expr, Expr::Column(_));
            if !is_column {
                needs_projection = true;
            }

            proj_exprs.push(expr.alias(column.name.clone()));
        }

        if needs_projection {
            Ok(Self::new_with_builder(
                builder.context.clone(),
                builder.plan_builder.project(proj_exprs)?,
            ))
        } else {
            Ok(builder)
        }
    }

    /// Ensures all columns are encoded as plain terms.
    pub fn with_plain_terms(self) -> DFResult<RdfFusionLogicalPlanBuilder> {
        self.with_encoding(EncodingName::PlainTerm)
    }

    pub fn apply_rdf_sort_order(
        self,
        sort_order: &RdfSortOrder,
    ) -> DFResult<RdfFusionLogicalPlanBuilder> {
        if !self.has_quad_schema() {
            return plan_err!(
                "RDF sort order can only be applied to a plan that returns quads."
            );
        }

        match sort_order {
            RdfSortOrder::SparqlOrder(components) => {
                let sort_exprs: Vec<_> = components
                    .iter()
                    .map(|c| SortExpr::new(col(c.column_name()), true, true))
                    .collect();
                Ok(self.sort(sort_exprs)?)
            }
            RdfSortOrder::NativeOrder(components) => {
                let sort_exprs: Vec<_> = components
                    .iter()
                    .map(|c| SortExpr::new(col(c.column_name()), true, true))
                    .collect();
                let context = self.context().clone();
                let builder = self.into_inner().sort(sort_exprs)?;
                Ok(context.create(Arc::new(builder.build()?)))
            }
        }
    }

    /// Returns whether the current plan represents quads.
    fn has_quad_schema(&self) -> bool {
        let schema = self.schema();
        schema.has_column(&Column::new_unqualified(COL_GRAPH))
            && schema.has_column(&Column::new_unqualified(COL_SUBJECT))
            && schema.has_column(&Column::new_unqualified(COL_PREDICATE))
            && schema.has_column(&Column::new_unqualified(COL_OBJECT))
    }

    /// Returns the schema of the current plan.
    pub fn schema(&self) -> &DFSchemaRef {
        self.plan_builder.schema()
    }

    /// Returns the schema of the current plan.
    pub fn decoded_schema(&self) -> &DFSchemaRef {
        self.decoded_schema.get_or_init(|| {
            create_decoded_schema(
                self.plan_builder.schema(),
                self.context.encodings().object_id().map(|v| v.as_ref()),
            )
        })
    }

    /// Returns the builder context.
    pub fn context(&self) -> &RdfFusionLogicalPlanBuilderContext {
        &self.context
    }

    /// Consumes the builder and returns the inner `LogicalPlanBuilder`.
    pub fn into_inner(self) -> LogicalPlanBuilder {
        self.plan_builder
    }

    /// Builds the `LogicalPlan`.
    pub fn build(self) -> DFResult<LogicalPlan> {
        self.plan_builder.build()
    }

    /// Returns a new [RdfFusionExprBuilderContext].
    pub fn expr_builder_root(&self) -> RdfFusionExprBuilderContext<'_> {
        let schema = self.decoded_schema().as_ref();
        self.context.expr_builder_context_with_schema(schema)
    }

    /// Returns a new [RdfFusionExprBuilder] for a given expression.
    pub fn expr_builder(&self, expr: Expr) -> DFResult<RdfFusionExprBuilder<'_>> {
        self.expr_builder_root().try_create_builder(expr)
    }

    /// Aligns all the encodings of the overlapping column (i.e., join columns) of the current
    /// graph pattern and `rhs`.
    fn align_encodings_of_common_columns(
        mut self,
        mut rhs: LogicalPlan,
    ) -> DFResult<(Self, LogicalPlan)> {
        let join_columns = compute_sparql_join_columns(
            self.context.encodings(),
            self.schema().as_ref(),
            rhs.schema().as_ref(),
        )?;

        if join_columns.is_empty() {
            return Ok((self, rhs));
        }

        // Before doing alignment projections, decode any ObjectId column if it is mixed
        // with other encodings.
        let mut lhs_decoded_cols = Vec::new();
        let mut rhs_decoded_cols = Vec::new();

        for (col_name, encodings) in &join_columns {
            if encodings.len() > 1 && encodings.contains(&EncodingName::ObjectId) {
                let column = Column::new_unqualified(col_name);
                // Check LHS
                if let Ok(field) = self.schema().field_from_column(&column)
                    && matches!(
                        field.data_type(),
                        DataType::Int32 | DataType::Int64 | DataType::FixedSizeBinary(_)
                    )
                {
                    lhs_decoded_cols.push(col(column.clone()));
                }
                // Check RHS
                if let Ok(field) = rhs.schema().field_from_column(&column)
                    && matches!(
                        field.data_type(),
                        DataType::Int32 | DataType::Int64 | DataType::FixedSizeBinary(_)
                    )
                {
                    rhs_decoded_cols.push(col(column));
                }
            }
        }

        if !lhs_decoded_cols.is_empty() {
            let new_self = self.decode_for_exprs(&lhs_decoded_cols)?;
            self = new_self;
        }
        if !rhs_decoded_cols.is_empty() {
            let rhs_builder = self.context.create(Arc::new(rhs));
            let rhs_builder = rhs_builder.decode_for_exprs(&rhs_decoded_cols)?;
            rhs = rhs_builder.build()?;
        }

        // Recompute join_columns since we might have changed the encodings
        let join_columns = compute_sparql_join_columns(
            self.context.encodings(),
            self.schema().as_ref(),
            rhs.schema().as_ref(),
        )?;

        if join_columns.is_empty() {
            let context = self.context.clone();
            let lhs = self.plan_builder.build()?;
            return Ok((Self::new(context, Arc::new(lhs)), rhs));
        }

        let lhs_expr_builder =
            self.context.expr_builder_context_with_schema(self.schema());
        let rhs_expr_builder =
            self.context.expr_builder_context_with_schema(rhs.schema());

        let lhs_projections =
            build_projections_for_encoding_alignment(lhs_expr_builder, &join_columns)?;
        let lhs = match lhs_projections {
            None => self.plan_builder.build()?,
            Some(projections) => self.plan_builder.project(projections)?.build()?,
        };

        let rhs_projections =
            build_projections_for_encoding_alignment(rhs_expr_builder, &join_columns)?;
        let rhs = match rhs_projections {
            None => rhs,
            Some(projections) => {
                LogicalPlanBuilder::new(rhs).project(projections)?.build()?
            }
        };

        let context = self.context.clone();
        Ok((Self::new(context, Arc::new(lhs)), rhs))
    }

    /// Decodes all columns that are still Object IDs if they are needed in `exprs`,
    /// and returns the updated plan builder.
    pub fn decode_for_exprs(self, exprs: &[Expr]) -> DFResult<Self> {
        self.decode_for_exprs_inner(exprs, false)
    }

    /// Decodes columns needed by a filter `expression`, keeping columns that are only compared
    /// for term equality against constant `PlainTerm` literals as `ObjectId`s and rewriting those
    /// literals to `ENCODE_OID(...)` placeholders.
    fn decode_for_filter(self, expression: Expr) -> DFResult<(Self, Expr)> {
        let decoded =
            self.decode_for_exprs_inner(std::slice::from_ref(&expression), true)?;
        let Some(encoding) = decoded.context.encodings().object_id() else {
            return Ok((decoded, expression));
        };
        let oid_type = encoding.data_type().clone();
        let schema = Arc::clone(decoded.schema());
        let rewritten = expression
            .transform_up(|expr| {
                let Expr::BinaryExpr(BinaryExpr {
                    left,
                    op: op @ (Operator::Eq | Operator::NotEq),
                    right,
                }) = expr
                else {
                    return Ok(Transformed::no(expr));
                };

                if let (Expr::Column(c), Expr::Literal(scalar, _)) =
                    (left.as_ref(), right.as_ref())
                    && is_non_null_plain_term_scalar(scalar)
                    && schema
                        .field_from_column(c)
                        .is_ok_and(|f| f.data_type() == &oid_type)
                {
                    let placeholder =
                        encode_object_id_constant(oid_type.clone(), scalar.clone());
                    return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                        left,
                        op,
                        Box::new(placeholder),
                    ))));
                }

                if let (Expr::Literal(scalar, _), Expr::Column(c)) =
                    (left.as_ref(), right.as_ref())
                    && is_non_null_plain_term_scalar(scalar)
                    && schema
                        .field_from_column(c)
                        .is_ok_and(|f| f.data_type() == &oid_type)
                {
                    let placeholder =
                        encode_object_id_constant(oid_type.clone(), scalar.clone());
                    return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(placeholder),
                        op,
                        right,
                    ))));
                }

                Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr::new(
                    left, op, right,
                ))))
            })?
            .data;
        Ok((decoded, rewritten))
    }

    fn decode_for_exprs_inner(
        self,
        exprs: &[Expr],
        allow_oid_constant_eq: bool,
    ) -> DFResult<Self> {
        let Some(encoding) = self.context.encodings().object_id() else {
            return Ok(self);
        };
        if !self
            .schema()
            .fields()
            .iter()
            .any(|f| f.data_type() == encoding.data_type())
        {
            return Ok(self);
        }

        // Collect referenced columns from the given expressions.
        let mut referenced_columns = BTreeSet::new();
        for expr in exprs {
            collect_referenced_columns(
                expr,
                encoding.data_type(),
                allow_oid_constant_eq,
                &mut referenced_columns,
            )?;
        }

        // Determine which of those columns are ObjectId typed.
        let schema = self.schema();
        let mut columns_to_decode = Vec::new();
        for col in referenced_columns {
            if let Ok(field) = schema.field_from_column(&col)
                && field.data_type() == encoding.data_type()
            {
                columns_to_decode.push(col);
            }
        }

        if columns_to_decode.is_empty() {
            return Ok(self);
        }

        let decode_node =
            DecodeObjectIdsNode::try_new(self.plan_builder.build()?, columns_to_decode)?;
        let new_builder = Self::new_with_builder(
            self.context.clone(),
            LogicalPlanBuilder::new(LogicalPlan::Extension(Extension {
                node: Arc::new(decode_node),
            })),
        );

        Ok(new_builder)
    }
}

/// Creates new [Expr] that ensures that the encodings of the `join_column` align. If a join column
/// does not align, both columns in the left and right side are converted into the
/// [`PlainTermEncoding`](rdf_fusion_encoding::plain_term::PlainTermEncoding).
pub(crate) fn build_projections_for_encoding_alignment(
    expr_builder_root: RdfFusionExprBuilderContext<'_>,
    join_columns: &HashMap<String, HashSet<EncodingName>>,
) -> DFResult<Option<Vec<Expr>>> {
    let projections = expr_builder_root
        .schema()
        .fields()
        .iter()
        .map(|f| {
            if let Some(encodings) = join_columns.get(f.name()) {
                let expr = col(Column::new_unqualified(f.name()));

                if encodings.len() > 1 {
                    let expr = expr_builder_root.try_create_builder(expr)?;
                    Ok(expr
                        .with_encoding(EncodingName::PlainTerm)?
                        .build()?
                        .alias(f.name()))
                } else {
                    Ok(expr)
                }
            } else {
                Ok(col(Column::new_unqualified(f.name())))
            }
        })
        .collect::<DFResult<Vec<_>>>()?;

    if projections.iter().all(|e| matches!(e, Expr::Column(_))) {
        Ok(None)
    } else {
        Ok(Some(projections))
    }
}

/// Replaces the untyped `NULL` literals that DataFusion's `union_by_name` uses for the columns
/// that are missing in an input of the `union` with `NULL` literals of the column's type.
///
/// Otherwise, DataFusion's analyzer must insert a cast for these literals, which is the only
/// reason for running the analyzer on most SPARQL queries.
fn type_union_nulls(union: LogicalPlan) -> DFResult<LogicalPlan> {
    let LogicalPlan::Union(Union { inputs, schema }) = union else {
        return Ok(union);
    };
    let inputs = inputs
        .into_iter()
        .map(|input| {
            let LogicalPlan::Projection(projection) = input.as_ref() else {
                return Ok(input);
            };
            let exprs = projection
                .expr
                .iter()
                .zip(projection.schema.fields())
                .map(|(expr, field)| match expr {
                    Expr::Alias(alias)
                        if matches!(
                            alias.expr.as_ref(),
                            Expr::Literal(ScalarValue::Null, None)
                        ) =>
                    {
                        let null = ScalarValue::try_from(field.data_type())?;
                        Ok(lit(null).alias(alias.name.clone()))
                    }
                    _ => Ok(expr.clone()),
                })
                .collect::<DFResult<Vec<_>>>()?;
            Ok(Arc::new(LogicalPlan::Projection(
                Projection::try_new_with_schema(
                    exprs,
                    Arc::clone(&projection.input),
                    Arc::clone(&projection.schema),
                )?,
            )))
        })
        .collect::<DFResult<Vec<_>>>()?;
    Ok(LogicalPlan::Union(Union { inputs, schema }))
}

/// Returns whether `expr` contains an `EXISTS` pattern.
fn contains_exists(expr: &Expr) -> DFResult<bool> {
    expr.exists(|e| Ok(matches!(e, Expr::Exists(_))))
}

/// Returns whether any of the `exprs` contains an `EXISTS` pattern.
fn contains_any_exists(exprs: &[Expr]) -> DFResult<bool> {
    exprs
        .iter()
        .map(contains_exists)
        .process_results(|mut results| results.any(|r| r))
}

/// Extracts a fixed number of expressions.
fn expect_expressions<const N: usize>(exprs: Vec<Expr>) -> DFResult<[Expr; N]> {
    exprs
        .try_into()
        .map_err(|_| internal_datafusion_err!("Unexpected number of expressions."))
}

/// Adds a Boolean column with the given `name` to `plan` that is true if the correlated
/// `subquery` has at least one result.
fn add_exists_column(
    plan: LogicalPlan,
    subquery: &LogicalPlan,
    name: &str,
/// Converts the columns in `expr` to their encodings in `original_schema`.
///
/// This is necessary if the encodings of the columns have changed since `expr` was created.
fn restore_encodings(
    builder: RdfFusionExprBuilderContext<'_>,
    original_schema: &DFSchema,
    expr: Expr,
) -> DFResult<Expr> {
    let encodings = builder.encodings();
    let result = expr.transform(|expr| {
        let Expr::Column(column) = &expr else {
            return Ok(Transformed::no(expr));
        };
        let (Ok(original), Ok(current)) = (
            original_schema.field_from_column(column),
            builder.schema().field_from_column(column),
        ) else {
            return Ok(Transformed::no(expr));
        };
        if original.data_type() == current.data_type() {
            return Ok(Transformed::no(expr));
        }
        let Some(encoding) = encodings.try_get_encoding_name(original.data_type()) else {
            return Ok(Transformed::no(expr));
        };
        let converted = builder
            .try_create_builder(expr)?
            .with_encoding(encoding)?
            .build()?;
        Ok(Transformed::new(converted, true, TreeNodeRecursion::Jump))
    })?;
    Ok(result.data)
}

/// Returns whether `expr` contains a scalar subquery.
fn contains_scalar_subquery(expr: &Expr) -> DFResult<bool> {
    expr.exists(|expr| Ok(matches!(expr, Expr::ScalarSubquery(_))))
}

/// Returns whether `plan` contains an aggregation without groups.
fn contains_global_aggregate(plan: &LogicalPlan) -> DFResult<bool> {
    plan.exists(|plan| {
        Ok(matches!(plan, LogicalPlan::Aggregate(a) if a.group_expr.is_empty()))
    })
}

) -> DFResult<LogicalPlan> {
    // See `RdfFusionExprBuilderContext::exists`.
    let LogicalPlan::Filter(filter) = subquery else {
        return internal_err!("The subquery of EXISTS must be a filter.");
    };
    let predicate = filter
        .predicate
        .clone()
        .transform(|expr| {
            Ok(match expr {
                Expr::Column(c) => Transformed::yes(col(c.with_relation(name.into()))),
                Expr::OuterReferenceColumn(_, c) => Transformed::yes(col(c)),
/// Returns whether `expr` contains a scalar subquery.
fn contains_scalar_subquery(expr: &Expr) -> DFResult<bool> {
    expr.exists(|expr| Ok(matches!(expr, Expr::ScalarSubquery(_))))
}

/// Returns whether `plan` contains an aggregation without groups.
fn contains_global_aggregate(plan: &LogicalPlan) -> DFResult<bool> {
    plan.exists(|plan| {
        Ok(matches!(plan, LogicalPlan::Aggregate(a) if a.group_expr.is_empty()))
    })
}

                expr => Transformed::no(expr),
            })
        })?
        .data;

    let columns = plan
        .schema()
        .columns()
        .into_iter()
        .map(col)
        .chain([col(Column::new(Some(name), "mark")).alias(name)])
        .collect::<Vec<_>>();
    let subquery = LogicalPlanBuilder::new_from_arc(Arc::clone(&filter.input))
        .alias(name)?
        .build()?;
    LogicalPlanBuilder::new(plan)
        .join_detailed(
            subquery,
            JoinType::LeftMark,
            (Vec::<Column>::new(), Vec::<Column>::new()),
            Some(predicate),
            NullEquality::NullEqualsNothing,
        )?
        .project(columns)?
        .build()
}

/// Creates a `LogicalPlanBuilder` from a user-defined logical node.
fn create_extension_plan(
    node: impl UserDefinedLogicalNode + 'static,
) -> LogicalPlanBuilder {
    LogicalPlanBuilder::new(LogicalPlan::Extension(Extension {
        node: Arc::new(node),
    }))
}

/// Creates the decoded schema, replacing the object id type with the plain term encoding type.
fn create_decoded_schema(
    schema: &DFSchemaRef,
    object_id_encoding: Option<&ObjectIdEncoding>,
) -> DFSchemaRef {
    let Some(encoding) = object_id_encoding else {
        return Arc::clone(schema);
    };

    let mut fields = Vec::new();
    let mut modified = false;
    for (qualifier, field) in schema.iter() {
        if field.data_type() == encoding.data_type() {
            let decoded_type = PLAIN_TERM_ENCODING.data_type();
            fields.push((
                qualifier.cloned(),
                Arc::new(field.as_ref().clone().with_data_type(decoded_type.clone())),
            ));
            modified = true;
        } else {
            fields.push((qualifier.cloned(), Arc::clone(field)));
        }
    }

    if modified {
        Arc::new(
            DFSchema::new_with_metadata(fields, DFSchema::metadata(schema).clone())
                .expect("Failed to create decoded schema"),
        )
    } else {
        Arc::clone(schema)
    }
}

/// Collects the columns referenced in `expr` that require decoding from object IDs.
///
/// Columns that are only referenced within an `EXISTS` subquery are only collected if the subquery
/// expects them to be decoded (i.e., the outer reference is not of the `object_id_type`). This
/// allows evaluating `EXISTS` subqueries directly on object ids.
///
/// Similarly, direct column arguments of `COUNT` (e.g., `COUNT(?x)` and `COUNT(DISTINCT ?x)`) are
/// not collected because `COUNT` only depends on nullness and term equality, both of which are
/// preserved by object IDs. Complex expressions inside `COUNT` (e.g., `COUNT(STR(?x))`) still
/// collect their referenced columns.
fn is_non_null_plain_term_scalar(scalar: &ScalarValue) -> bool {
    !scalar.is_null() && scalar.data_type() == *PLAIN_TERM_ENCODING.data_type()
}

fn collect_referenced_columns(
    expr: &Expr,
    object_id_type: &DataType,
    allow_oid_constant_eq: bool,
    columns: &mut BTreeSet<Column>,
) -> DFResult<()> {
    expr.apply(|e| {
        match e {
            Expr::BinaryExpr(bin)
                if allow_oid_constant_eq
                    && matches!(bin.op, Operator::Eq | Operator::NotEq)
                    && (matches!(
                        (bin.left.as_ref(), bin.right.as_ref()),
                        (Expr::Column(_), Expr::Literal(s, _)) if is_non_null_plain_term_scalar(s)
                    ) || matches!(
                        (bin.left.as_ref(), bin.right.as_ref()),
                        (Expr::Literal(s, _), Expr::Column(_)) if is_non_null_plain_term_scalar(s)
                    ) || (matches!(bin.left.as_ref(), Expr::Column(_))
                        && try_extract_encode_object_id_constant(&bin.right).is_some())
                        || (try_extract_encode_object_id_constant(&bin.left).is_some()
                            && matches!(bin.right.as_ref(), Expr::Column(_)))) =>
            {
                return Ok(TreeNodeRecursion::Jump);
            }
            Expr::Column(c) => {
                columns.insert(c.clone());
            }
            Expr::OuterReferenceColumn(_, c) => {
                columns.insert(c.clone());
            }
            Expr::AggregateFunction(agg)
                if matches!(
                    BuiltinName::try_from(agg.func.name()),
                    Ok(BuiltinName::Count)
                ) =>
            {
                for arg in &agg.params.args {
                    match arg {
                        Expr::Column(_) => {}
                        Expr::ScalarFunction(sf) if sf.func.name() == "struct" => {
                            for field_arg in &sf.args {
                                if !matches!(field_arg, Expr::Column(_)) {
                                    collect_referenced_columns(
                                        field_arg,
                                        object_id_type,
                                        allow_oid_constant_eq,
                                        columns,
                                    )?;
                                }
                            }
                        }
                        _ => collect_referenced_columns(
                            arg,
                            object_id_type,
                            allow_oid_constant_eq,
                            columns,
                        )?,
                    }
                }
                if let Some(filter) = &agg.params.filter {
                    collect_referenced_columns(
                        filter,
                        object_id_type,
                        allow_oid_constant_eq,
                        columns,
                    )?;
                }
                for sort_expr in &agg.params.order_by {
                    collect_referenced_columns(
                        &sort_expr.expr,
                        object_id_type,
                        allow_oid_constant_eq,
                        columns,
                    )?;
                }
                return Ok(TreeNodeRecursion::Jump);
            }
            Expr::Exists(exists) => {
                for outer_ref in &exists.subquery.outer_ref_columns {
                    if let Expr::OuterReferenceColumn(field, c) = outer_ref
                        && field.data_type() != object_id_type
                    {
                        columns.insert(c.clone());
                    }
                }
            }
            Expr::InSubquery(datafusion::logical_expr::expr::InSubquery {
                expr, ..
            }) => {
                collect_referenced_columns(
                    expr,
                    object_id_type,
                    allow_oid_constant_eq,
                    columns,
                )?;
            }
            Expr::ScalarSubquery(_) => {}
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}
