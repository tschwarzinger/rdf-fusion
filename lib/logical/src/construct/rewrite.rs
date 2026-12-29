use crate::construct::ConstructNode;
use crate::substitute::{
    SubstituteTripleTemplateNode, TripleTemplateTerm, compute_triple_schema,
};
use crate::{RdfFusionLogicalPlanBuilder, RdfFusionLogicalPlanBuilderContext};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Column, DFSchema, DFSchemaRef, plan_err};
use datafusion::logical_expr::{EmptyRelation, Extension, LogicalPlan, col};
use itertools::Itertools;
use rdf_fusion_common::{DFResult, TermPattern, TriplePattern};
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_encoding::string::StringEncoding;
use rdf_fusion_encoding::{EncodingName, RdfFusionEncodings, TermEncoding};
use rdf_fusion_extensions::RdfFusionContextView;
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

/// Computes the output schema of a [`ConstructNode`] for `input_schema` and `template`.
///
/// The schema matches the schema produced by [`rewrite_construct_node`].
pub(crate) fn compute_construct_schema(
    input_schema: &DFSchema,
    template: &[TriplePattern],
    encodings: &RdfFusionEncodings,
) -> DFResult<DFSchemaRef> {
    let valid_templates = filter_valid_templates(input_schema, template);
    if valid_templates.is_empty() {
        let data_type = PLAIN_TERM_ENCODING.data_type();
        return compute_triple_schema([
            data_type.clone(),
            data_type.clone(),
            data_type.clone(),
        ]);
    }

    let (output_encodings, _) =
        compute_plan_encodings(input_schema, &valid_templates, encodings)?;
    let data_types = [
        encoding_data_type(output_encodings[0], encodings)?,
        encoding_data_type(output_encodings[1], encodings)?,
        encoding_data_type(output_encodings[2], encodings)?,
    ];
    compute_triple_schema(data_types)
}

/// Lowers a [`ConstructNode`] to `Distinct(SubstituteTripleTemplate(...))` (or an empty relation
/// when no template can produce valid triples).
///
/// Object ids are only decoded if necessary, so `Distinct` can remove duplicates based on object
/// ids. Because the object ids of constants and freshly generated blank nodes are not known, a
/// column position is decoded if any template has a constant or blank node at that position.
pub fn rewrite_construct_node(
    node: &ConstructNode,
    context: &RdfFusionContextView,
) -> DFResult<LogicalPlan> {
    let builder_context = RdfFusionLogicalPlanBuilderContext::new(context.clone());
    let input = builder_context.create(Arc::new(node.input().clone()));

    let valid_templates = filter_valid_templates(input.schema(), node.template());
    if valid_templates.is_empty() {
        let data_type = PLAIN_TERM_ENCODING.data_type();
        return Ok(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: compute_triple_schema([
                data_type.clone(),
                data_type.clone(),
                data_type.clone(),
            ])?,
        }));
    }

    let (output_encodings, columns_to_decode) =
        compute_plan_encodings(input.schema(), &valid_templates, context.encodings())?;

    let input = project_used_variables(input, &valid_templates)?;
    let decode_exprs = columns_to_decode
        .into_iter()
        .map(|name| col(Column::new_unqualified(name)))
        .collect::<Vec<_>>();
    let input = input.decode_for_exprs(&decode_exprs)?;

    let templates = valid_templates
        .iter()
        .map(|[subject, predicate, object]| {
            Ok([
                create_term(&input, subject, output_encodings[0])?,
                create_term(&input, predicate, output_encodings[1])?,
                create_term(&input, object, output_encodings[2])?,
            ])
        })
        .collect::<DFResult<Vec<_>>>()?;

    let substitute = SubstituteTripleTemplateNode::try_new(input.build()?, templates)?;
    builder_context
        .create(Arc::new(LogicalPlan::Extension(Extension {
            node: Arc::new(substitute),
        })))
        .distinct()?
        .build()
}

/// Filters `template` to patterns that can produce valid triples against `input_schema`.
fn filter_valid_templates(
    input_schema: &DFSchema,
    template: &[TriplePattern],
) -> Vec<[TermPattern; 3]> {
    template
        .iter()
        .map(|pattern| {
            [
                pattern.subject.clone(),
                pattern.predicate.clone().into(),
                pattern.object.clone(),
            ]
        })
        .filter(|pattern| can_create_triples(input_schema, pattern))
        .collect()
}

/// Returns whether `pattern` can result in a valid triple.
///
/// This is not the case if a variable is never bound or if the subject is a literal.
fn can_create_triples(input_schema: &DFSchema, pattern: &[TermPattern; 3]) -> bool {
    let all_bound = pattern.iter().all(|term| match term {
        TermPattern::Variable(variable) => {
            input_schema.has_column(&Column::new_unqualified(variable.as_str()))
        }
        _ => true,
    });
    all_bound && !matches!(pattern[0], TermPattern::Literal(_))
}

/// Computes the output [`EncodingName`] for each triple position and the set of input object-id
/// columns that must be decoded prior to template substitution.
fn compute_plan_encodings(
    input_schema: &DFSchema,
    template: &[[TermPattern; 3]],
    encodings: &RdfFusionEncodings,
) -> DFResult<([EncodingName; 3], BTreeSet<String>)> {
    let mut to_decode = BTreeSet::new();
    let mut decoded_positions = [false; 3];
    loop {
        let mut changed = false;
        for (position, is_decoded) in decoded_positions.iter_mut().enumerate() {
            if *is_decoded {
                continue;
            }

            let mut keep_object_ids = true;
            for pattern in template {
                keep_object_ids &= match &pattern[position] {
                    TermPattern::Variable(variable) => {
                        !to_decode.contains(variable.as_str())
                            && schema_encoding_of(
                                input_schema,
                                variable.as_str(),
                                encodings,
                            )? == EncodingName::ObjectId
                    }
                    _ => false,
                };
            }
            if keep_object_ids {
                continue;
            }

            *is_decoded = true;
            changed = true;
            for pattern in template {
                if let TermPattern::Variable(variable) = &pattern[position] {
                    to_decode.insert(variable.as_str().to_owned());
                }
            }
        }

        if !changed {
            break;
        }
    }

    let mut output_encodings = [EncodingName::PlainTerm; 3];
    for (position, output_encoding) in output_encodings.iter_mut().enumerate() {
        let mut position_encodings = Vec::new();
        for pattern in template {
            match &pattern[position] {
                TermPattern::Variable(variable) => {
                    let enc =
                        schema_encoding_of(input_schema, variable.as_str(), encodings)?;
                    let effective = if enc == EncodingName::ObjectId
                        && to_decode.contains(variable.as_str())
                    {
                        EncodingName::PlainTerm
                    } else {
                        enc
                    };
                    position_encodings.push(effective);
                }
                TermPattern::BlankNode(_) => {
                    position_encodings.push(EncodingName::PlainTerm);
                }
                // Constants can be encoded in any encoding.
                TermPattern::NamedNode(_) | TermPattern::Literal(_) => {}
            }
        }

        // Terms are only equal if their encoded values are equal in the returned encoding, which is
        // necessary for removing duplicates.
        *output_encoding = match position_encodings.iter().all_equal_value() {
            Ok(encoding @ (EncodingName::ObjectId | EncodingName::String)) => *encoding,
            _ => EncodingName::PlainTerm,
        };
    }

    Ok((output_encodings, to_decode))
}

fn schema_encoding_of(
    input_schema: &DFSchema,
    name: &str,
    encodings: &RdfFusionEncodings,
) -> DFResult<EncodingName> {
    let field = input_schema.field_with_unqualified_name(name)?;
    encodings
        .try_get_encoding_name(field.data_type())
        .ok_or_else(|| {
            datafusion::common::DataFusionError::Plan(format!(
                "Column '{name}' has unsupported RDF term data type: {}",
                field.data_type()
            ))
        })
}

fn encoding_data_type(
    encoding: EncodingName,
    encodings: &RdfFusionEncodings,
) -> DFResult<DataType> {
    match encoding {
        EncodingName::PlainTerm => Ok(encodings.plain_term().data_type().clone()),
        EncodingName::String => Ok(StringEncoding::data_type()),
        EncodingName::ObjectId => Ok(encodings
            .object_id()
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Plan(
                    "ObjectId encoding is not configured.".to_owned(),
                )
            })?
            .data_type()
            .clone()),
        EncodingName::TypedFamily => {
            plan_err!("TypedFamily encoding cannot be used as Construct output encoding.")
        }
    }
}

/// Drops input columns not referenced by `template`, preserving the input schema's column order so
/// that [`BgpPushdownRule`](crate::bgp::BgpPushdownRule) can push the projection into `QuadPattern`
/// and `BasicGraphPattern` nodes without introducing unnecessary column reordering.
fn project_used_variables(
    input: RdfFusionLogicalPlanBuilder,
    template: &[[TermPattern; 3]],
) -> DFResult<RdfFusionLogicalPlanBuilder> {
    let used: HashSet<&str> = template
        .iter()
        .flatten()
        .filter_map(|term| match term {
            TermPattern::Variable(variable) => Some(variable.as_str()),
            _ => None,
        })
        .collect();

    if used.len() == input.schema().fields().len() {
        return Ok(input);
    }

    let exprs = input
        .schema()
        .fields()
        .iter()
        .filter(|field| used.contains(field.name().as_str()))
        .map(|field| col(Column::new_unqualified(field.name())))
        .collect::<Vec<_>>();

    let context = input.context().clone();
    let plan = input.into_inner().project(exprs)?.build()?;
    Ok(context.create(Arc::new(plan)))
}

fn create_term(
    input: &RdfFusionLogicalPlanBuilder,
    term: &TermPattern,
    encoding: EncodingName,
) -> DFResult<TripleTemplateTerm> {
    if let TermPattern::BlankNode(blank_node) = term {
        return Ok(TripleTemplateTerm::BlankNode(blank_node.clone()));
    }

    let context = input
        .context()
        .expr_builder_context_with_schema(input.schema());
    let builder = match term {
        TermPattern::Variable(variable) => {
            context.try_create_builder(col(Column::new_unqualified(variable.as_str())))?
        }
        TermPattern::BlankNode(_) => unreachable!(),
        TermPattern::NamedNode(named_node) => context.literal(named_node)?,
        TermPattern::Literal(literal) => context.literal(literal)?,
    };
    Ok(TripleTemplateTerm::Expr(
        builder.with_encoding(encoding)?.build()?,
    ))
}
