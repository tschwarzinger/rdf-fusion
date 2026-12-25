use crate::RdfFusionExprBuilder;
use crate::RdfFusionLogicalPlanBuilderContext;
use crate::expr::expr_data_type;
use crate::join::compute_sparql_join_columns;
use crate::logical_plan_builder::{
    build_projections_for_encoding_alignment, create_decoded_schema,
};
use crate::schema::merge_schema;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::ExprSchema;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    Column, DFSchema, DFSchemaRef, Spans, exec_datafusion_err, plan_datafusion_err,
    plan_err,
};
use datafusion::functions_aggregate::count::count;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::utils::COUNT_STAR_EXPANSION;
use datafusion::logical_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, ReturnFieldArgs, ScalarUDF, Subquery, and,
    col, exists, lit, not_exists,
};
use rdf_fusion_common::DFResult;
use rdf_fusion_common::{TermRef, ThinError, VariableRef};
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_encoding::plain_term::encoders::DefaultPlainTermEncoder;
use rdf_fusion_encoding::{
    EncodingName, EncodingScalar, RdfFusionEncodings, TermEncoder, TermEncoding,
};
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_extensions::functions::{
    BuiltinName, FunctionName, RdfFusionFunctionRegistry,
};
use std::collections::HashSet;
use std::sync::Arc;
/// An expression builder for creating SPARQL expressions.
///
/// This is the builder context, which can be used to create expression builders. Each builder
/// context has an associated schema. This schema is used for, for example, inferring the type of
/// built expressions and is therefore crucial.
///
/// Furthermore, the context holds a reference to an [RdfFusionFunctionRegistry] that is used to
/// resolve the registered built-ins and user-defined functions.
#[derive(Debug, Clone, Copy)]
pub struct RdfFusionExprBuilderContext<'context> {
    /// Provides access to the RDF Fusion configuration.
    rdf_fusion_context: &'context RdfFusionContextView,
    /// The schema of the input data. Necessary for inferring the encodings of RDF terms.
    schema: &'context DFSchema,
}

impl<'context> RdfFusionExprBuilderContext<'context> {
    /// Creates a new expression builder context.
    pub fn new(
        rdf_fusion_context: &'context RdfFusionContextView,
        schema: &'context DFSchema,
    ) -> Self {
        Self {
            rdf_fusion_context,
            schema,
        }
    }

    /// Returns the schema of the input data.
    pub fn schema(&self) -> &DFSchema {
        self.schema
    }

    /// Returns a reference to the RDF Fusion context.
    pub fn rdf_fusion_context(&self) -> &RdfFusionContextView {
        self.rdf_fusion_context
    }

    /// Returns a reference to the used function registry.
    pub fn registry(&self) -> &dyn RdfFusionFunctionRegistry {
        self.rdf_fusion_context.functions().as_ref()
    }

    /// Returns a reference to the used object id encoding.
    pub fn encodings(&self) -> &'context RdfFusionEncodings {
        self.rdf_fusion_context.encodings()
    }

    /// Creates a new [RdfFusionExprBuilder] from an existing [Expr].
    pub fn try_create_builder(
        &self,
        expr: Expr,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        RdfFusionExprBuilder::try_new_from_context(*self, expr)
    }

    /// Creates a new [RdfFusionExprBuilder] from an existing [Expr].
    pub fn try_create_builder_for_udf(
        &self,
        name: &FunctionName,
        args: Vec<Expr>,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let udf = self.rdf_fusion_context.functions().udf(name)?;

        if args.is_empty() {
            return self.try_create_builder(udf.call(vec![]));
        }

        // The function might only accept constant arguments which don't have to be an RDF term.
        let first_arg_encoding = self.get_encodings(&args[..1]);
        if first_arg_encoding.is_err() {
            return self.try_create_builder(udf.call(args));
        }

        let expr = self.apply_with_args_no_builder(name, args)?;
        self.try_create_builder(expr)
    }

    /// Creates a new expression that evaluates to the first argument that does not produce an
    /// error.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Coalesce](https://www.w3.org/TR/sparql11-query/#func-coalesce)
    pub fn coalesce(&self, args: Vec<Expr>) -> DFResult<RdfFusionExprBuilder<'context>> {
        self.try_create_builder_for_udf(
            &FunctionName::Builtin(BuiltinName::Coalesce),
            args,
        )
    }

    /// Creates an expression that generates a new blank node.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - BNODE](https://www.w3.org/TR/sparql11-query/#func-bnode)
    pub fn bnode(&self) -> DFResult<RdfFusionExprBuilder<'context>> {
        let udf = self.create_builtin_udf(BuiltinName::BNode)?;
        self.try_create_builder(udf.call(vec![]))
    }

    /// Creates an expression that computes a fresh IRI from the `urn:uuid:` scheme.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - UUID](https://www.w3.org/TR/sparql11-query/#func-uuid)
    pub fn uuid(&self) -> DFResult<RdfFusionExprBuilder<'context>> {
        let udf = self.create_builtin_udf(BuiltinName::Uuid)?;
        self.try_create_builder(udf.call(vec![]))
    }

    /// Creates an expression that computes a string literal representation of a UUID.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - STRUUID](https://www.w3.org/TR/sparql11-query/#func-struuid)
    pub fn str_uuid(&self) -> DFResult<RdfFusionExprBuilder<'context>> {
        let udf = self.create_builtin_udf(BuiltinName::StrUuid)?;
        self.try_create_builder(udf.call(vec![]))
    }

    /// Creates an expression that concatenates the string representations of its arguments.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - CONCAT](https://www.w3.org/TR/sparql11-query/#func-concat)
    pub fn concat(&self, args: Vec<Expr>) -> DFResult<RdfFusionExprBuilder<'context>> {
        self.apply_builtin(BuiltinName::Concat, args)
    }

    /// Creates an aggregate expression for `COUNT(*)` or `COUNT(DISTINCT *)`.
    ///
    /// For `COUNT(*)` (or `COUNT(DISTINCT *)` on a zero-column schema), a non-null constant literal
    /// is counted so that empty solution mappings are still counted.
    ///
    /// For `COUNT(DISTINCT *)` with one or more columns, all columns in the current schema are
    /// normalized to a term-equality-preserving encoding and packed into a non-null `struct(...)`.
    /// Because the outer struct is never `NULL`, solution mappings where some or all variables are
    /// unbound (`NULL`) are preserved and deduplicated accurately instead of being skipped.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Count](https://www.w3.org/TR/sparql11-query/#defn_aggCount)
    pub fn count_star(&self, distinct: bool) -> DFResult<RdfFusionExprBuilder<'context>> {
        if !distinct || self.schema.fields().is_empty() {
            let lit = self
                .literal(&rdf_fusion_common::Literal::from(1))?
                .build()?;
            return self.try_create_builder(lit)?.count(distinct);
        }

        let columns = self
            .schema
            .columns()
            .into_iter()
            .map(|c| {
                self.try_create_builder(Expr::Column(c))?
                    .with_any_encoding(&[
                        EncodingName::PlainTerm,
                        EncodingName::String,
                        EncodingName::ObjectId,
                    ])?
                    .build()
            })
            .collect::<DFResult<Vec<_>>>()?;

        let row_struct = datafusion::functions::core::expr_fn::r#struct(columns);
        self.apply_udaf(
            FunctionName::Builtin(BuiltinName::Count),
            vec![row_struct],
            true,
        )
    }

    /// Creates an expression that computes a pseudo-random value between 0 and 1.
    ///
    /// The data type of the value is `xsd:double`.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Rand](https://www.w3.org/TR/sparql11-query/#idp2130040)
    pub fn rand(&self) -> DFResult<RdfFusionExprBuilder<'context>> {
        let udf = self.create_builtin_udf(BuiltinName::Rand)?;
        self.try_create_builder(udf.call(vec![]))
    }

    /// Creates an expression from a SPARQL variable.
    ///
    /// If the variable is not bound in the current context (i.e., not in the schema),
    /// the expression evaluates to a null literal.
    pub fn variable(
        &self,
        variable: VariableRef<'_>,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let column = Column::new_unqualified(variable.as_str());
        let expr = if self.schema.has_column(&column) {
            Expr::from(column)
        } else {
            let null = DefaultPlainTermEncoder.encode_term(ThinError::expected())?;
            lit(null.into_scalar_value())
        };

        self.try_create_builder(expr)
    }

    /// Creates a literal expression from an RDF term.
    ///
    /// The term is encoded using the [PlainTermEncoding](rdf_fusion_encoding::plain_term::PlainTermEncoding).
    pub fn literal<'lit>(
        &self,
        term: impl Into<TermRef<'lit>>,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let scalar = DefaultPlainTermEncoder.encode_term(Ok(term.into()))?;
        self.try_create_builder(lit(scalar.into_scalar_value()))
    }

    /// Creates a null literal expression.
    ///
    /// This is used to represent unbound variables or errors.
    pub fn null_literal(&self) -> DFResult<RdfFusionExprBuilder<'context>> {
        let scalar = DefaultPlainTermEncoder.encode_term(ThinError::expected())?;
        self.try_create_builder(lit(scalar.into_scalar_value()))
    }

    /// Creates a new exists filter operator. This operator takes another graph pattern (as a
    /// [LogicalPlan]) that is checked against the current graph pattern. Only solutions that have
    /// at least one compatible solution in the `EXISTS` graph pattern pass this filter.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - NOT EXISTS and EXISTS](https://www.w3.org/TR/sparql11-query/#func-filter-exists)
    pub fn exists(
        self,
        exists_plan: LogicalPlan,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        self.exists_with_filter(exists_plan, None, false)
    }

    /// Creates a new not exists filter operator. This operator takes another graph pattern (as a
    /// [LogicalPlan]) that is checked against the current graph pattern. Only solutions that have
    /// no compatible solution in the `EXISTS` graph pattern pass this filter.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - NOT EXISTS and EXISTS](https://www.w3.org/TR/sparql11-query/#func-filter-exists)
    pub fn not_exists(
        self,
        exists_plan: LogicalPlan,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        self.exists_with_filter(exists_plan, None, true)
    }

    /// Returns the schema for building the filter of [`Self::exists_with_filter`]. It contains the
    /// variables of the current graph pattern and the variables of the `EXISTS` graph pattern.
    pub fn exists_filter_schema(&self, exists_schema: &DFSchemaRef) -> DFSchema {
        let object_id = self.encodings().object_id().map(|v| v.as_ref());
        let outer_schema = Arc::new(self.schema.clone());
        let mut schema = create_decoded_schema(exists_schema, object_id)
            .as_ref()
            .clone();
        merge_schema(
            &mut schema,
            create_decoded_schema(&outer_schema, object_id).as_ref(),
        );
        schema
    }

    /// Creates a new (not) exists filter operator with an additional `filter` on the solutions of
    /// the `EXISTS` graph pattern. Contrary to a filter within `exists_plan`, it can use the
    /// variables of the current graph pattern.
    ///
    /// The `filter` must be a native boolean and must be created for the schema that is returned
    /// by [`Self::exists_filter_schema`].
    pub fn exists_with_filter(
        self,
        mut exists_plan: LogicalPlan,
        filter: Option<Expr>,
        is_not: bool,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let filter = filter
            .map(|filter| {
                let schema = self.exists_filter_schema(exists_plan.schema());
                let context = RdfFusionLogicalPlanBuilderContext::new(
                    self.rdf_fusion_context().clone(),
                );
                let input = std::mem::take(&mut exists_plan);
                exists_plan = context
                    .create(Arc::new(input))
                    .decode_for_exprs(std::slice::from_ref(&filter))?
                    .build()?;
                DFResult::Ok((filter, schema))
            })
            .transpose()?;

        let outer_schema = self.schema();

        let outer_keys: HashSet<_> = outer_schema
            .columns()
            .into_iter()
            .map(|c| c.name().to_owned())
            .collect();
        let exists_keys: HashSet<_> = exists_plan
            .schema()
            .columns()
            .into_iter()
            .map(|c| c.name().to_owned())
            .collect();

        // This check is necessary to avoid a crash during query planning. However, we don't know
        // whether this is our fault or it is a bug in DataFusion.
        // TODO: Investigate why this causes issues and file an issue if necessary
        if filter.is_none() && outer_keys.is_disjoint(&exists_keys) {
            let group_expr: [Expr; 0] = [];
            let exists_pattern = LogicalPlanBuilder::new(exists_plan);
            let count = exists_pattern.aggregate(
                group_expr,
                [count(Expr::Literal(COUNT_STAR_EXPANSION, None))],
            )?;
            let subquery = Subquery {
                subquery: count.build()?.into(),
                outer_ref_columns: vec![],
                spans: Spans(vec![]),
            };

            let count = Expr::ScalarSubquery(subquery);
            let result = if is_not {
                count.eq(lit(0i64))
            } else {
                count.gt(lit(0i64))
            };
            return self.native_boolean_as_term(result);
        }

        let join_columns = compute_sparql_join_columns(
            self.encodings(),
            outer_schema,
            exists_plan.schema().as_ref(),
        )?;

        let mut inner_decoded_cols = Vec::new();
        for (col_name, encodings) in &join_columns {
            if encodings.len() > 1 && encodings.contains(&EncodingName::ObjectId) {
                let column = Column::new_unqualified(col_name);
                if let Ok(field) = exists_plan.schema().field_from_column(&column)
                    && matches!(
                        field.data_type(),
                        DataType::Int32 | DataType::Int64 | DataType::FixedSizeBinary(_)
                    )
                {
                    inner_decoded_cols.push(col(column));
                }
            }
        }

        if !inner_decoded_cols.is_empty() {
            let builder_context = RdfFusionLogicalPlanBuilderContext::new(
                self.rdf_fusion_context().clone(),
            );
            let exists_builder = builder_context.create(Arc::new(exists_plan));
            let exists_builder = exists_builder.decode_for_exprs(&inner_decoded_cols)?;
            exists_plan = exists_builder.build()?;
        }

        let join_columns = compute_sparql_join_columns(
            self.encodings(),
            outer_schema,
            exists_plan.schema().as_ref(),
        )?;

        if !join_columns.is_empty() {
            let exists_expr_builder = RdfFusionExprBuilderContext::new(
                self.rdf_fusion_context(),
                exists_plan.schema().as_ref(),
            );
            let projections = build_projections_for_encoding_alignment(
                exists_expr_builder,
                &join_columns,
            )?;
            if let Some(projections) = projections {
                exists_plan = LogicalPlanBuilder::new(exists_plan)
                    .project(projections)?
                    .build()?;
            }
        }

        let exists_pattern = LogicalPlanBuilder::new(exists_plan);

        // TODO: Investigate why we need this renaming and cannot refer to the unqualified column
        let projections = exists_pattern
            .schema()
            .columns()
            .into_iter()
            .map(|c| Expr::from(c.clone()).alias(format!("__inner__{}", c.name())))
            .collect::<Vec<_>>();
        let exists_pattern = exists_pattern.project(projections)?;
        let exists_expr_builder_root = RdfFusionExprBuilderContext::new(
            self.rdf_fusion_context(),
            exists_pattern.schema(),
        );

        let mut join_columns = outer_keys.intersection(&exists_keys).collect::<Vec<_>>();
        join_columns.sort(); // Stable output

        let compatible_filters = join_columns
            .into_iter()
            .map(|k| Self::build_exists_filter(exists_expr_builder_root, outer_schema, k))
            .collect::<DFResult<Vec<_>>>()?;
        let filter = filter
            .map(|(filter, filter_schema)| {
                Self::rewrite_exists_filter(
                    exists_expr_builder_root,
                    outer_schema,
                    &filter_schema,
                    filter,
                )
            })
            .transpose()?;
        let compatible_filter = compatible_filters
            .into_iter()
            .chain(filter)
            .reduce(and)
            .unwrap_or_else(|| lit(true));

        let subquery = Arc::new(exists_pattern.filter(compatible_filter)?.build()?);
        if is_not {
            self.native_boolean_as_term(not_exists(subquery))
        } else {
            self.native_boolean_as_term(exists(subquery))
        }
    }

    /// Replaces the variables in `filter` with references to the outer plan and to the columns of
    /// the `EXISTS` pattern.
    fn rewrite_exists_filter(
        expr_builder_ctx: RdfFusionExprBuilderContext,
        outer_schema: &DFSchema,
        filter_schema: &DFSchema,
        filter: Expr,
    ) -> DFResult<Expr> {
        let encodings = expr_builder_ctx.encodings();
        let object_id_type = encodings.object_id().map(|v| v.data_type());
        let result = filter.transform(|expr| {
            let Expr::Column(column) = &expr else {
                return Ok(Transformed::no(expr));
            };
            let data_type = filter_schema.field_from_column(column)?.data_type();
            let Some(encoding) = encodings.try_get_encoding_name(data_type) else {
                return plan_err!("Variable '{}' is not an RDF term.", column.name());
            };

            let inner_column =
                Column::new_unqualified(format!("__inner__{}", column.name()));
            let inner = match expr_builder_ctx.schema.field_from_column(&inner_column) {
                Ok(field) => {
                    let expr = expr_builder_ctx
                        .try_create_builder(Expr::Column(inner_column))?
                        .with_encoding(encoding)?;
                    Some((expr, field.is_nullable()))
                }
                Err(_) => None,
            };
            let outer = outer_schema
                .fields()
                .iter()
                .find(|field| field.name() == column.name())
                .map(|field| {
                    // The outer plan decodes the column (see `build_exists_filter`).
                    let field = if Some(field.data_type()) == object_id_type {
                        let data_type = PLAIN_TERM_ENCODING.data_type().clone();
                        Arc::new(field.as_ref().clone().with_data_type(data_type))
                    } else {
                        Arc::clone(field)
                    };
                    expr_builder_ctx
                        .try_create_builder(Expr::OuterReferenceColumn(
                            field,
                            column.clone(),
                        ))?
                        .with_encoding(encoding)
                })
                .transpose()?;

            let result = match (inner, outer) {
                (Some((inner, true)), Some(outer)) => {
                    inner.coalesce(vec![outer.build()?])?
                }
                (Some((inner, _)), _) => inner,
                (None, Some(outer)) => outer,
                (None, None) => {
                    return plan_err!("Unknown variable '{}'.", column.name());
                }
            };
            Ok(Transformed::new(
                result.build()?,
                true,
                TreeNodeRecursion::Jump,
            ))
        })?;
        Ok(result.data)
    }

    fn build_exists_filter(
        expr_builder_ctx: RdfFusionExprBuilderContext,
        outer_schema: &DFSchema,
        k: &String,
    ) -> DFResult<Expr> {
        let outer_field = outer_schema.field_with_name(None, k).map_err(|_| {
            plan_datafusion_err!("Could not find column {} in schema.", k)
        })?;
        let inner_column = Column::new_unqualified(format!("__inner__{k}"));

        let inner_field = expr_builder_ctx
            .schema()
            .field_with_name(None, inner_column.name())?;

        let encodings = expr_builder_ctx.rdf_fusion_context.encodings();
        let get_encoding = |data_type: &DataType| {
            encodings.try_get_encoding_name(data_type).ok_or_else(|| {
                plan_datafusion_err!("Field '{k}' in exists filter is not an RDF term.")
            })
        };
        let outer_encoding = get_encoding(outer_field.data_type())?;
        let inner_encoding = get_encoding(inner_field.data_type())?;

        // Object IDs cannot be decoded within an expression. If the inner column is no longer an
        // object id (e.g., it has been decoded for evaluating a filter), the outer reference
        // expects the decoded column. The outer plan must then decode this column, which is done
        // when building the filter (see `RdfFusionLogicalPlanBuilder::decode_for_exprs`).
        let (outer_field, encoding) = if outer_encoding == EncodingName::ObjectId
            && inner_encoding != EncodingName::ObjectId
        {
            let decoded_field = outer_field
                .as_ref()
                .clone()
                .with_data_type(PLAIN_TERM_ENCODING.data_type().clone());
            (Arc::new(decoded_field), EncodingName::PlainTerm)
        } else {
            (Arc::clone(outer_field), outer_encoding)
        };

        // If both fields are not nullable, we can use an equality.
        let outer_nullability = outer_field.is_nullable();
        let inner_nullability = inner_field.is_nullable();

        let outer_ref_column = expr_builder_ctx.try_create_builder(
            Expr::OuterReferenceColumn(outer_field, Column::new_unqualified(k)),
        )?;
        let inner_expr = expr_builder_ctx
            .try_create_builder(Expr::Column(Column::new_unqualified(format!(
                "__inner__{k}"
            ))))?
            .with_encoding(encoding)?
            .build()?;

        if !outer_nullability && !inner_nullability {
            Ok(outer_ref_column.build()?.eq(inner_expr))
        } else {
            outer_ref_column.build_is_compatible(inner_expr)
        }
    }

    //
    // Native to Term
    //

    /// Creates an expression that converts a native `i64` value into an RDF term.
    ///
    /// This is done by encoding the literal and calling [BuiltinName::NativeInt64AsTerm].
    pub fn native_int64_as_term(
        &self,
        expr: Expr,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let data_type = expr_data_type(&expr, self.schema)?;
        if data_type != DataType::Int64 {
            return plan_err!(
                "Expected Int64 argument for {}, got {}",
                BuiltinName::NativeInt64AsTerm,
                data_type
            );
        }

        let udf = self.create_builtin_udf(BuiltinName::NativeInt64AsTerm)?;
        self.try_create_builder(udf.call(vec![expr]))
    }

    /// Creates an expression that converts a native boolean value into an RDF term.
    ///
    /// This is done by encoding the literal and calling [BuiltinName::NativeBooleanAsTerm].
    pub fn native_boolean_as_term(
        &self,
        expr: Expr,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let data_type = expr_data_type(&expr, self.schema)?;
        if data_type != DataType::Boolean {
            return plan_err!(
                "Expected boolean arguments for {}, got {}",
                BuiltinName::NativeBooleanAsTerm,
                data_type
            );
        }

        self.wrap_native_boolean_as_term(expr)
    }

    pub(crate) fn wrap_native_boolean_as_term(
        &self,
        expr: Expr,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let udf = self.create_builtin_udf(BuiltinName::NativeBooleanAsTerm)?;
        Ok(RdfFusionExprBuilder::new_with_encoding(
            *self,
            udf.call(vec![expr]),
            EncodingName::TypedFamily,
        ))
    }

    //
    // Logical
    //

    /// Creates a SPARQL logical AND expression.
    ///
    /// This differs from a standard AND by its error treatment.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Logical-and](https://www.w3.org/TR/sparql11-query/#func-logical-and)
    /// - [SPARQL 1.1 - Filter Evaluation](https://www.w3.org/TR/sparql11-query/#evaluation)
    pub fn and(&self, lhs: Expr, rhs: Expr) -> DFResult<RdfFusionExprBuilder<'context>> {
        let lhs_type = expr_data_type(&lhs, self.schema)?;
        let rhs_type = expr_data_type(&rhs, self.schema)?;
        if lhs_type != DataType::Boolean || rhs_type != DataType::Boolean {
            return plan_err!(
                "Expected boolean arguments for and, got {} and {}",
                lhs_type,
                rhs_type
            );
        }

        self.wrap_native_boolean_as_term(lhs.and(rhs))
    }

    /// Creates a SPARQL logical OR expression.
    ///
    /// This differs from a standard OR by its error treatment.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Logical-or](https://www.w3.org/TR/sparql11-query/#func-logical-or)
    /// - [SPARQL 1.1 - Filter Evaluation](https://www.w3.org/TR/sparql11-query/#evaluation)
    pub fn sparql_or(
        self,
        lhs: Expr,
        rhs: Expr,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let lhs_type = expr_data_type(&lhs, self.schema)?;
        let rhs_type = expr_data_type(&rhs, self.schema)?;
        if lhs_type != DataType::Boolean || rhs_type != DataType::Boolean {
            return plan_err!(
                "Expected boolean arguments for and, got {} and {}",
                lhs_type,
                rhs_type
            );
        }

        self.wrap_native_boolean_as_term(lhs.or(rhs))
    }

    //
    // Built-Ins
    //

    /// Applies a built-in or user-defined SPARQL aggregate function to a list of arguments.
    pub(crate) fn apply_udaf(
        &self,
        name: FunctionName,
        args: Vec<Expr>,
        distinct: bool,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let udaf = self.registry().udaf(&name)?;

        // Currently, UDAFs are only supported for typed values (we have an exception for count).
        // In the future we should solve this similar to the scalar functions
        let args = if let FunctionName::Builtin(bname) = name
            && matches!(bname, BuiltinName::Count)
        {
            args
        } else {
            args.into_iter()
                .map(|e| {
                    self.try_create_builder(e)?
                        .with_encoding(EncodingName::TypedFamily)?
                        .build()
                })
                .collect::<DFResult<Vec<_>>>()?
        };

        let expr = Expr::AggregateFunction(AggregateFunction::new_udf(
            udaf,
            args,
            distinct,
            None,
            Vec::new(),
            None,
        ));

        self.try_create_builder(expr)
    }

    /// Applies a built-in SPARQL function to a list of arguments.
    pub(crate) fn apply_builtin(
        &self,
        name: BuiltinName,
        further_args: Vec<Expr>,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        self.apply_builtin_with_args(name, further_args)
    }

    /// Applies a built-in SPARQL function to a list of arguments, with additional arguments
    /// for the user-defined function itself.
    ///
    /// This can be used to support functions like `IRI` that requires a base IRI.
    pub(crate) fn apply_builtin_with_args(
        &self,
        name: BuiltinName,
        args: Vec<Expr>,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let encodings = self.get_encodings(&args)?;
        self.apply_builtin_with_known_encodings(name, args, encodings)
    }

    /// Like [`Self::apply_builtin_with_args`], when the encodings of `args` are already known.
    pub(crate) fn apply_builtin_with_known_encodings(
        &self,
        name: BuiltinName,
        args: Vec<Expr>,
        encodings: Vec<EncodingName>,
    ) -> DFResult<RdfFusionExprBuilder<'context>> {
        let function_name = FunctionName::Builtin(name);
        let (udf, args, input_encoding) =
            self.prepare_udf_call(&function_name, args, encodings)?;
        if args.is_empty() {
            return self.try_create_builder(udf.call(args));
        }
        let arg_data_type = self
            .encodings()
            .get_data_types(&[input_encoding])
            .into_iter()
            .next()
            .ok_or_else(|| {
                plan_datafusion_err!("Encoding '{input_encoding:?}' is not available")
            })?;
        let arg_types = vec![arg_data_type; args.len()];
        let arg_refs = args.iter().collect::<Vec<_>>();
        let return_encoding =
            self.infer_udf_return_encoding(&udf, &arg_types, &arg_refs)?;
        Ok(RdfFusionExprBuilder::new_with_encoding(
            *self,
            udf.call(args),
            return_encoding,
        ))
    }

    /// Similar to [Self::apply_builtin_with_args] but does not wrap the resulting expression
    /// in a builder. Therefore, this method can be used to create expressions that do not evaluate
    /// to an RDF term.
    pub(crate) fn apply_with_args_no_builder(
        &self,
        name: &FunctionName,
        args: Vec<Expr>,
    ) -> DFResult<Expr> {
        let encodings = self.get_encodings(&args)?;
        let (udf, args, _) = self.prepare_udf_call(name, args, encodings)?;
        Ok(udf.call(args))
    }

    pub(crate) fn prepare_udf_call(
        &self,
        name: &FunctionName,
        args: Vec<Expr>,
        encodings: Vec<EncodingName>,
    ) -> DFResult<(Arc<ScalarUDF>, Vec<Expr>, EncodingName)> {
        let udf = self.rdf_fusion_context.functions().udf(name)?;
        let supported_encodings = self.registry().udf_supported_encodings(name)?;

        if supported_encodings.is_empty() {
            return plan_err!("No supported encodings for builtin '{}'", name);
        }

        let input_encoding = decide_input_encoding(&supported_encodings, &encodings)?;

        let args = args
            .into_iter()
            .zip(encodings)
            .map(|(expr, encoding)| {
                RdfFusionExprBuilder::new_with_encoding(*self, expr, encoding)
                    .with_encoding(input_encoding)?
                    .build()
            })
            .collect::<DFResult<Vec<_>>>()?;

        Ok((udf, args, input_encoding))
    }

    fn infer_udf_return_encoding(
        &self,
        udf: &ScalarUDF,
        arg_types: &[DataType],
        args: &[&Expr],
    ) -> DFResult<EncodingName> {
        let arg_fields = arg_types
            .iter()
            .map(|dt| Arc::new(Field::new("", dt.clone(), true)))
            .collect::<Vec<_>>();
        let scalar_arguments = args
            .iter()
            .map(|arg| match arg {
                Expr::Literal(sv, _) => Some(sv),
                _ => None,
            })
            .collect::<Vec<_>>();
        let field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &scalar_arguments,
        })?;
        self.encodings()
            .try_get_encoding_name(field.data_type())
            .ok_or_else(|| {
                plan_datafusion_err!(
                    "UDF '{}' does not return a valid RDF term encoding. Data Type: {}",
                    udf.name(),
                    field.data_type()
                )
            })
    }

    //
    // Helper Functions
    //

    pub(crate) fn create_builtin_udf(
        &self,
        name: BuiltinName,
    ) -> DFResult<Arc<ScalarUDF>> {
        self.registry().udf(&FunctionName::Builtin(name))
    }

    /// Gets all encodings of the given `args`.
    ///
    /// # Errors
    ///
    /// Returns an error if any [Expr] does not evaluate to an RDF term.
    pub(crate) fn get_encodings(&self, args: &[Expr]) -> DFResult<Vec<EncodingName>> {
        args.iter()
            .map(|expr| {
                let data_type = expr_data_type(expr, self.schema)?;
                self.encodings()
                    .try_get_encoding_name(&data_type)
                    .ok_or_else(|| {
                        exec_datafusion_err!(
                            "Data type is not an RDF term '{}'",
                            data_type
                        )
                    })
            })
            .collect::<DFResult<Vec<_>>>()
    }
}

/// Returns one of the given supported encodings based on the given actual encodings.
pub(crate) fn decide_input_encoding(
    supported_encodings: &[EncodingName],
    actual_encodings: &[EncodingName],
) -> DFResult<EncodingName> {
    if supported_encodings.is_empty() {
        return plan_err!("No supported encodings");
    }

    // If all arguments have a supported encoding we choose this one.
    for supported_encoding in supported_encodings {
        if actual_encodings.iter().all(|e| e == supported_encoding) {
            return Ok(*supported_encoding);
        }
    }

    // Otherwise we currently return the first encoding.
    supported_encodings
        .iter()
        .filter_map(|enc| match enc {
            // We cannot convert to the object ID encoding
            EncodingName::ObjectId => None,
            enc => Some(*enc),
        })
        .next()
        .ok_or_else(|| plan_datafusion_err!("No supported encodings"))
}
