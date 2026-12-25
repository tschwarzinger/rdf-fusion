use crate::bgp::BgpNode;
use crate::expr::scalars::try_extract_scalar_term;
use crate::expr::{expr_data_type, unwrap_encoding_changes};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, DFSchemaRef, plan_datafusion_err};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, lit};
use datafusion::optimizer::utils::NamePreserver;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use rdf_fusion_common::{DFResult, Term};
use rdf_fusion_encoding::{EncodingName, EncodingScalar, RdfFusionEncodings};
use rdf_fusion_extensions::functions::{
    BuiltinName, FunctionName, RdfFusionFunctionRegistry,
};
use std::sync::Arc;

/// An optimizer rule that tries to optimize SPARQL expressions.
///
/// Currently, the following transformations are implemented:
/// - `IS_COMPATIBLE(A, B)` => `sameTerm(A, B)`, if A and B are not nullable
/// - `A = B` => `sameTerm(A, B)`, if possible
/// - `EFFECTIVE_BOOLEAN_VALUE(BOOLEAN_AS_TERM(X))` => `X`
#[derive(Debug)]
pub struct SimplifySparqlExpressionsRule {
    encodings: RdfFusionEncodings,
    function_registry: Arc<dyn RdfFusionFunctionRegistry>,
}

impl SimplifySparqlExpressionsRule {
    /// Creates a new [SimplifySparqlExpressionsRule].
    pub fn new(
        encodings: RdfFusionEncodings,
        function_registry: Arc<dyn RdfFusionFunctionRegistry>,
    ) -> Self {
        Self {
            encodings,
            function_registry,
        }
    }

    /// Rewrites the RDF Fusion built-ins in an [Expr].
    fn try_rewrite_expression(
        &self,
        expr: Expr,
        input_schema: &DFSchema,
    ) -> DFResult<Transformed<Expr>> {
        expr.transform_up(|expr| match expr {
            Expr::ScalarFunction(scalar_function) => {
                self.try_rewrite_scalar_function(scalar_function, input_schema)
            }
            _ => Ok(Transformed::no(expr)),
        })
    }

    /// Rewrites the RDF Fusion UDFs.
    fn try_rewrite_scalar_function(
        &self,
        scalar_function: ScalarFunction,
        input_schema: &DFSchema,
    ) -> DFResult<Transformed<Expr>> {
        let Some(candidate) = RewriteCandidate::from_name(scalar_function.func.name())
        else {
            return Ok(Transformed::no(Expr::ScalarFunction(scalar_function)));
        };

        match candidate {
            RewriteCandidate::IsCompatible => {
                try_replace_is_compatible_with_equality(scalar_function, input_schema)
            }
            RewriteCandidate::Equal => try_replace_equality_with_same_term(
                &self.encodings,
                self.function_registry.as_ref(),
                input_schema,
                scalar_function,
            ),
            RewriteCandidate::EffectiveBooleanValue => {
                try_replace_boolean_round_trip(scalar_function)
            }
            RewriteCandidate::DecodeTerm => {
                if let Some(arg) = scalar_function.args.first() {
                    let dt = expr_data_type(arg, input_schema);
                    if let Ok(datafusion::arrow::datatypes::DataType::Struct(_)) = dt {
                        return Ok(Transformed::yes(scalar_function.args[0].clone()));
                    }
                }
                Ok(Transformed::no(Expr::ScalarFunction(scalar_function)))
            }
        }
    }
}

/// The built-ins that [`SimplifySparqlExpressionsRule`] may rewrite.
///
/// This enum is the single source of truth for the rewrite candidates. It is used for quickly
/// checking whether a plan node must be processed at all (see [`contains_rewrite_candidate`]) and
/// for dispatching the rewrites (see [`SimplifySparqlExpressionsRule::try_rewrite_expression`]).
/// Adding a rewrite for another built-in requires adding a variant here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RewriteCandidate {
    IsCompatible,
    Equal,
    EffectiveBooleanValue,
    DecodeTerm,
}

impl RewriteCandidate {
    /// All rewrite candidates.
    const ALL: [RewriteCandidate; 4] = [
        RewriteCandidate::IsCompatible,
        RewriteCandidate::Equal,
        RewriteCandidate::EffectiveBooleanValue,
        RewriteCandidate::DecodeTerm,
    ];

    /// Returns the corresponding [`BuiltinName`].
    #[cfg(test)]
    fn builtin(self) -> BuiltinName {
        match self {
            RewriteCandidate::IsCompatible => BuiltinName::IsCompatible,
            RewriteCandidate::Equal => BuiltinName::Equal,
            RewriteCandidate::EffectiveBooleanValue => BuiltinName::EffectiveBooleanValue,
            RewriteCandidate::DecodeTerm => BuiltinName::DecodeTerm,
        }
    }

    /// Returns the name of the built-in, as used by its UDF.
    fn name(self) -> &'static str {
        match self {
            RewriteCandidate::IsCompatible => "IS_COMPATIBLE",
            RewriteCandidate::Equal => "EQ",
            RewriteCandidate::EffectiveBooleanValue => "EBV",
            RewriteCandidate::DecodeTerm => "DECODE_PT",
        }
    }

    /// Returns the rewrite candidate for the UDF with the given `name`.
    ///
    /// Like [`BuiltinName::try_from`], the comparison ignores the case. However, it does not
    /// allocate, as it is called for every function in every plan node.
    fn from_name(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|candidate| candidate.name().eq_ignore_ascii_case(name))
    }
}

impl OptimizerRule for SimplifySparqlExpressionsRule {
    fn name(&self) -> &str {
        "simplify-sparql-expressions"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        // Computing the input schema and preserving the names of the expressions is expensive.
        // Hence, we first check whether the plan contains an expression that could be rewritten.
        if !contains_rewrite_candidate(&plan)? {
            return Ok(Transformed::no(plan));
        }

        let schema = if let LogicalPlan::Extension(extension) = &plan
            && let Some(bgp) = extension.node.as_any().downcast_ref::<BgpNode>()
        {
            bgp.compute_filter_schema()
        } else if !plan.inputs().is_empty() {
            DFSchemaRef::new(crate::schema::merge_input_schemas(&plan.inputs()))
        } else if let LogicalPlan::TableScan(_) = &plan {
            // There is special handling in DF for this. We just bail out for now.
            return Ok(Transformed::no(plan));
        } else {
            Arc::new(DFSchema::empty())
        };

        // Changing the expression might lead to a name change in the schema.
        let name_preserver = NamePreserver::new(&plan);
        plan.map_expressions(|expr| {
            let name = name_preserver.save(&expr);
            let expr = self.try_rewrite_expression(expr, &schema)?;
            let data = if expr.transformed {
                name.restore(expr.data)
            } else {
                expr.data
            };
            Ok(Transformed::new_transformed(data, expr.transformed))
        })
    }
}

/// Returns whether any expression of `plan` (excluding its inputs) contains a function call that
/// may be rewritten by [`SimplifySparqlExpressionsRule`].
fn contains_rewrite_candidate(plan: &LogicalPlan) -> DFResult<bool> {
    let mut found = false;
    plan.apply_expressions(|expr| {
        found = expr.exists(|expr| {
            Ok(match expr {
                Expr::ScalarFunction(scalar_function) => {
                    match RewriteCandidate::from_name(scalar_function.func.name()) {
                        Some(RewriteCandidate::EffectiveBooleanValue) => matches!(
                            scalar_function.args.first(),
                            Some(Expr::ScalarFunction(inner))
                                if inner.func.name().eq_ignore_ascii_case("BOOLEAN_AS_TERM")
                        ),
                        Some(RewriteCandidate::Equal) => {
                            scalar_function.args.len() == 2
                                && (matches!(
                                    unwrap_encoding_changes(&scalar_function.args[0]),
                                    Expr::Literal(_, _)
                                ) || matches!(
                                    unwrap_encoding_changes(&scalar_function.args[1]),
                                    Expr::Literal(_, _)
                                ))
                        }
                        Some(
                            RewriteCandidate::IsCompatible | RewriteCandidate::DecodeTerm,
                        ) => true,
                        None => false,
                    }
                }
                _ => false,
            })
        })?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

/// Replacing `IS_COMPATIBLE` with `=` is a crucial transformation for our queries as DataFusion's
/// built-in optimizers and join algorithms can handle the equality operator.
///
/// # DataFusion Native Approach
///
/// There is also a [ticket](https://github.com/apache/datafusion/issues/15891) that talks about
/// how DataFusion could natively support `IS_COMPATIBLE` semantics. However, this would be a
/// significant investment to actually support it in join algorithms etc.
fn try_replace_is_compatible_with_equality(
    scalar_function: ScalarFunction,
    input_schema: &DFSchema,
) -> DFResult<Transformed<Expr>> {
    let lhs_nullable = scalar_function.args[0].nullable(input_schema)?;
    let rhs_nullable = scalar_function.args[1].nullable(input_schema)?;

    if lhs_nullable || rhs_nullable {
        return Ok(Transformed::no(Expr::ScalarFunction(scalar_function)));
    }

    let [lhs, rhs] =
        TryInto::<[Expr; 2]>::try_into(scalar_function.args).map_err(|_| {
            plan_datafusion_err!("Unexpected number of args for IS_COMPATIBLE")
        })?;
    Ok(Transformed::yes(lhs.eq(rhs)))
}

/// In certain cases, an equality comparison can be changed to a `sameTerm` comparison.
/// This is only performed if we know that both sides can only be equal if they are the same
/// term.
///
/// For example, comparing to a known IRI literal allows replacing equality with `sameTerm`.
/// The rule is not applied if RDF lexical representation could differ.
///
/// Some examples:
/// - `?country = <Austria>` -> `sameTerm(?country, <Austria>)`
/// - `?value = "1"^^xsd:integer`, no optimization opportunity, as, for example, `"01"^^xsd:integer`
///   is also equal to the literal
fn try_replace_equality_with_same_term(
    encodings: &RdfFusionEncodings,
    registry: &dyn RdfFusionFunctionRegistry,
    schema: &DFSchema,
    scalar_function: ScalarFunction,
) -> DFResult<Transformed<Expr>> {
    let lhs_term = try_extract_scalar_term(encodings, &scalar_function.args[0]);
    let rhs_term = try_extract_scalar_term(encodings, &scalar_function.args[1]);

    let (term, other_expression) = match (lhs_term, rhs_term) {
        (Some(lhs_term), None)
            if lhs_term.is_named_node() || lhs_term.is_blank_node() =>
        {
            (lhs_term, &scalar_function.args[1])
        }
        (None, Some(rhs_term))
            if rhs_term.is_named_node() || rhs_term.is_blank_node() =>
        {
            (rhs_term, &scalar_function.args[0])
        }
        _ => return Ok(Transformed::no(Expr::ScalarFunction(scalar_function))),
    };

    let other_expression = unwrap_encoding_changes(other_expression);
    let data_type = expr_data_type(other_expression, schema)?;
    let encoding = encodings
        .try_get_encoding_name(&data_type)
        .ok_or_else(|| plan_datafusion_err!("Expected comparison with RDF terms"))?;

    if encoding == EncodingName::TypedFamily || encoding == EncodingName::ObjectId {
        return Ok(Transformed::no(Expr::ScalarFunction(scalar_function)));
    }

    replace_equality_with_same_term(encodings, registry, encoding, term, other_expression)
}

/// Execute the replacement for [try_replace_equality_with_same_term] when all preconditions are
/// met. May swap the order of the arguments, but this is fine due to the commutativity of `=` and
/// `sameTerm`.
fn replace_equality_with_same_term(
    encodings: &RdfFusionEncodings,
    registry: &dyn RdfFusionFunctionRegistry,
    encoding_name: EncodingName,
    term: Term,
    other_expression: &Expr,
) -> DFResult<Transformed<Expr>> {
    let scalar = match encoding_name {
        EncodingName::PlainTerm => encodings
            .plain_term()
            .encode_term(Ok(term.as_ref()))?
            .into_scalar_value(),
        EncodingName::String => encodings
            .string_encoding()
            .encode_term(Ok(term.as_ref()))?
            .into_scalar_value(),
        EncodingName::TypedFamily | EncodingName::ObjectId => {
            unreachable!("Handled in caller")
        }
    };

    let boolean_as_term =
        registry.udf(&FunctionName::Builtin(BuiltinName::NativeBooleanAsTerm))?;

    Ok(Transformed::yes(
        boolean_as_term.call(vec![lit(scalar).eq(other_expression.clone())]),
    ))
}

/// Tries to replace EBV(BOOLEAN_AS_TERM(X)) with X. This can be a crucial optimization in query
/// plans that use such expressions in filters, as the conversion functions can hinder the optimizer
/// from pushing down parts of filters (e.g., A && B).
fn try_replace_boolean_round_trip(
    scalar_function: ScalarFunction,
) -> DFResult<Transformed<Expr>> {
    let Expr::ScalarFunction(inner_function) = &scalar_function.args[0] else {
        return Ok(Transformed::no(Expr::ScalarFunction(scalar_function)));
    };
    if !inner_function
        .func
        .name()
        .eq_ignore_ascii_case("BOOLEAN_AS_TERM")
    {
        return Ok(Transformed::no(Expr::ScalarFunction(scalar_function)));
    }
    assert_eq!(
        inner_function.args.len(),
        1,
        "Unexpected number of args for BOOLEAN_AS_TERM"
    );
    Ok(Transformed::yes(inner_function.args[0].clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RdfFusionExprBuilderContext;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::common::{DFSchema, DFSchemaRef};
    use datafusion::logical_expr::{EmptyRelation, LogicalPlan, LogicalPlanBuilder, col};
    use datafusion::optimizer::OptimizerContext;
    use insta::assert_snapshot;
    use rdf_fusion_common::{BlankNodeRef, Literal, NamedNodeRef, TermRef};
    use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
    use rdf_fusion_encoding::string::STRING_ENCODING;
    use rdf_fusion_encoding::typed_family::TypedFamilyEncoding;
    use rdf_fusion_encoding::{
        EncodingName, QuadStorageEncoding, RdfFusionEncodings, TermEncoding,
    };
    use rdf_fusion_extensions::RdfFusionContextView;
    use rdf_fusion_extensions::functions::FunctionName;
    use rdf_fusion_functions::registry::DefaultRdfFusionFunctionRegistry;

    #[test]
    fn test_rewrite_candidate_names_match_builtins() {
        for candidate in RewriteCandidate::ALL {
            assert_eq!(candidate.builtin().to_string(), candidate.name());
            assert_eq!(
                BuiltinName::try_from(candidate.name()).ok(),
                Some(candidate.builtin())
            );
            assert_eq!(
                RewriteCandidate::from_name(&candidate.name().to_ascii_lowercase()),
                Some(candidate)
            );
        }
        assert_eq!(RewriteCandidate::from_name("ENC_TF"), None);
    }

    #[test]
    fn test_is_compatible_rewrite_when_not_nullable() {
        let schema = make_schema(EncodingName::PlainTerm, false, false);
        let rewritten = execute_test_for_builtin(&schema, BuiltinName::IsCompatible);
        assert_snapshot!(rewritten.data, @r"
        Projection: column1 = column2 AS IS_COMPATIBLE(column1,column2)
          EmptyRelation: rows=0
        ");
    }

    #[test]
    fn test_is_compatible_does_not_rewrite_when_nullable() {
        let schema = make_schema(EncodingName::PlainTerm, false, true);
        let rewritten = execute_test_for_builtin(&schema, BuiltinName::IsCompatible);
        assert_snapshot!(rewritten.data, @r"
        Projection: IS_COMPATIBLE(column1, column2)
          EmptyRelation: rows=0
        ");
    }

    #[test]
    fn test_equality_rewrite_to_same_term_iri() {
        let rewritten = run_literal_equality_test(TermRef::NamedNode(
            NamedNodeRef::new_unchecked("http://example.com/term"),
        ));
        assert_snapshot!(rewritten.data, @r"
        Projection: BOOLEAN_AS_TERM(Struct({term_type:0,value:http://example.com/term,data_type:,language_tag:}) = column1) AS EQ(ENC_TF(column1),ENC_TF(Struct({term_type:0,value:http://example.com/term,data_type:,language_tag:})))
          EmptyRelation: rows=0
        ");
    }

    #[test]
    fn test_equality_rewrite_to_same_term_blank_node() {
        let rewritten = run_literal_equality_test(TermRef::BlankNode(
            BlankNodeRef::new_unchecked("abc"),
        ));
        assert_snapshot!(rewritten.data, @r"
        Projection: BOOLEAN_AS_TERM(Struct({term_type:1,value:abc,data_type:,language_tag:}) = column1) AS EQ(ENC_TF(column1),ENC_TF(Struct({term_type:1,value:abc,data_type:,language_tag:})))
          EmptyRelation: rows=0
        ");
    }

    #[test]
    fn test_equality_rewrite_to_same_term_literal() {
        let rewritten =
            run_literal_equality_test(TermRef::Literal(Literal::from(1).as_ref()));
        assert_snapshot!(rewritten.data, @r"
        Projection: EQ(ENC_TF(column1), ENC_TF(Struct({term_type:2,value:1,data_type:http://www.w3.org/2001/XMLSchema#integer,language_tag:})))
          EmptyRelation: rows=0
        ");
    }

    #[test]
    fn test_equality_does_not_rewrite_when_not_applicable() {
        let schema = make_schema(EncodingName::TypedFamily, false, false);
        let rewritten = execute_test_for_builtin(&schema, BuiltinName::Equal);
        assert_snapshot!(rewritten.data, @r"
        Projection: EQ(column1, column2)
          EmptyRelation: rows=0
        ");
    }

    #[test]
    fn test_boolean_round_trip_rewrite() -> DFResult<()> {
        let context = create_context();
        let schema = make_schema(EncodingName::PlainTerm, false, true);
        let not_expr = RdfFusionExprBuilderContext::new(&context, &schema)
            .try_create_builder(col("column1"))?
            .not()?
            .build()?;
        let ebv_udf = context
            .functions()
            .udf(&FunctionName::Builtin(BuiltinName::EffectiveBooleanValue))?;
        let expr = ebv_udf.call(vec![not_expr]);

        // Ensure the unsimplified expression exercises the optimizer rule directly.
        assert_eq!(
            expr.to_string(),
            "EBV(BOOLEAN_AS_TERM(NOT EBV(ENC_TF(column1))))"
        );

        let rewritten = execute_test_for_expr(&schema, expr);
        assert_snapshot!(rewritten.data, @r"
        Projection: NOT EBV(ENC_TF(column1)) AS EBV(BOOLEAN_AS_TERM(NOT EBV(ENC_TF(column1))))
          EmptyRelation: rows=0
        ");
        Ok(())
    }

    fn run_literal_equality_test(term: TermRef<'_>) -> Transformed<LogicalPlan> {
        let context = create_context();
        let schema = make_schema(EncodingName::PlainTerm, false, false);
        let enc_tf = context
            .functions()
            .udf(&FunctionName::Builtin(BuiltinName::WithTypedFamilyEncoding))
            .unwrap();
        let eq_udf = context
            .functions()
            .udf(&FunctionName::Builtin(BuiltinName::Equal))
            .unwrap();
        let pt_scalar = context
            .encodings()
            .plain_term()
            .encode_term(Ok(term))
            .unwrap()
            .into_scalar_value();
        let expression = eq_udf.call(vec![
            enc_tf.call(vec![col("column1")]),
            enc_tf.call(vec![lit(pt_scalar)]),
        ]);

        execute_test_for_expr(&schema, expression)
    }

    fn execute_test_for_builtin(
        schema: &DFSchemaRef,
        builtin: BuiltinName,
    ) -> Transformed<LogicalPlan> {
        execute_test_for_builtin_with_args(
            schema,
            builtin,
            vec![col("column1"), col("column2")],
        )
    }

    fn execute_test_for_builtin_with_args(
        schema: &DFSchemaRef,
        builtin: BuiltinName,
        args: Vec<Expr>,
    ) -> Transformed<LogicalPlan> {
        let registry = create_context();
        let expr = Expr::ScalarFunction(ScalarFunction {
            func: registry
                .functions()
                .udf(&FunctionName::Builtin(builtin))
                .unwrap(),
            args,
        });
        execute_test_for_expr(schema, expr)
    }

    fn execute_test_for_expr(
        schema: &DFSchemaRef,
        expr: Expr,
    ) -> Transformed<LogicalPlan> {
        let registry = create_context();
        let plan = create_plan(schema)
            .project(vec![expr])
            .unwrap()
            .build()
            .unwrap();
        let rule = SimplifySparqlExpressionsRule::new(
            registry.encodings().clone(),
            Arc::clone(registry.functions()),
        );
        rule.rewrite(plan, &OptimizerContext::new()).unwrap()
    }

    fn create_context() -> RdfFusionContextView {
        let encodings = RdfFusionEncodings::new(
            Arc::clone(&PLAIN_TERM_ENCODING),
            Arc::new(TypedFamilyEncoding::default()),
            None,
            Arc::clone(&STRING_ENCODING),
        );
        let registry = Arc::new(DefaultRdfFusionFunctionRegistry::new(encodings.clone()));
        RdfFusionContextView::new(registry, encodings, QuadStorageEncoding::PlainTerm)
    }

    fn make_schema(
        encoding: EncodingName,
        column1_nullable: bool,
        column2_nullable: bool,
    ) -> DFSchemaRef {
        let context = create_context();
        let data_type = match encoding {
            EncodingName::PlainTerm => context.encodings().plain_term().data_type(),
            EncodingName::TypedFamily => context.encodings().typed_family().data_type(),
            _ => panic!("Unsupported encoding"),
        };
        DFSchemaRef::new(
            DFSchema::try_from(Schema::new(vec![
                Field::new("column1", data_type.clone(), column1_nullable),
                Field::new("column2", data_type.clone(), column2_nullable),
            ]))
            .unwrap(),
        )
    }

    fn create_plan(schema: &DFSchemaRef) -> LogicalPlanBuilder {
        LogicalPlanBuilder::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::clone(schema),
        }))
    }
}
