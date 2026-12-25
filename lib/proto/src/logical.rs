use crate::convert::{
    active_graph_from_proto, active_graph_to_proto, decode_message,
    graph_name_from_proto, graph_name_to_proto, indices_from_proto, indices_to_proto,
    object_id_type_from_arrow, path_from_proto, path_to_proto, quad_pattern_from_proto,
    quad_pattern_to_proto, required, storage_encoding_from_proto,
    storage_encoding_to_proto, term_pattern_from_proto, term_pattern_to_proto, to_usize,
};
use crate::functions::{decode_udaf, decode_udf, encode_udaf, encode_udf};
use crate::models as pb;
use crate::operator::OperatorNode;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::common::{
    Column, DFSchemaRef, DataFusionError, TableReference, internal_err, not_impl_err,
    plan_datafusion_err, plan_err,
};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{
    AggregateUDF, EmptyRelation, Extension, Filter, Limit, LogicalPlan, Projection,
    ScalarUDF, Sort, Union, UserDefinedLogicalNode, Values,
};
use datafusion_proto::logical_plan::LogicalExtensionCodec;
use datafusion_proto::logical_plan::from_proto::{parse_expr, parse_exprs, parse_sorts};
use datafusion_proto::logical_plan::to_proto::{
    serialize_expr, serialize_exprs, serialize_sorts,
};
use datafusion_proto_common::protobuf_common::{self, DfSchema};
use prost::Message;
use rdf_fusion_common::{
    BlankNodeMatchingMode, DFResult, Iri, RdfFormat, RdfInputSource, Variable,
};
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_logical::bgp::BgpNode;
use rdf_fusion_logical::encoding::object_id::{
    DecodeObjectIdsNode, EncodeAsObjectIdNode,
};
use rdf_fusion_logical::extend::ExtendNode;
use rdf_fusion_logical::join::{SparqlJoinNode, SparqlJoinType};
use rdf_fusion_logical::minus::MinusNode;
use rdf_fusion_logical::paths::{KleenePlusClosureNode, PropertyPathNode};
use rdf_fusion_logical::patterns::PatternNode;
use rdf_fusion_logical::quad_pattern::QuadPatternNode;
use rdf_fusion_storage::rdf_files::{
    BlankNodeRenamer, ParseRdfFileNode, RdfFileScanOptions,
};
use std::sync::Arc;
use url::Url;

/// Serializes the logical nodes and functions of RDF Fusion.
///
/// See the [crate documentation](crate) for details.
#[derive(Debug, Clone)]
pub struct RdfFusionLogicalCodec {
    context: RdfFusionContextView,
}

impl RdfFusionLogicalCodec {
    /// Creates a new [`RdfFusionLogicalCodec`] that resolves the encodings and functions of plans in
    /// the given `context`.
    pub fn new(context: RdfFusionContextView) -> Self {
        Self { context }
    }

    fn node_to_proto(
        &self,
        node: &dyn UserDefinedLogicalNode,
    ) -> DFResult<pb::LogicalNodeKind> {
        let node = node.as_any();
        Ok(if let Some(node) = node.downcast_ref::<QuadPatternNode>() {
            pb::LogicalNodeKind::QuadPattern(pb::QuadPatternNode {
                storage_encoding: Some(storage_encoding_to_proto(
                    node.storage_encoding(),
                )?),
                pattern: Some(quad_pattern_to_proto(node.quad_pattern())),
                projection: node.projection.as_deref().map(indices_to_proto),
            })
        } else if let Some(node) = node.downcast_ref::<BgpNode>() {
            pb::LogicalNodeKind::Bgp(pb::BgpNode {
                filters: serialize_exprs(&node.filters, self)?,
                projection: node.projection.as_deref().map(|columns| pb::Columns {
                    columns: columns.iter().map(Into::into).collect(),
                }),
                columns_to_decode: node
                    .columns_to_decode
                    .iter()
                    .map(Into::into)
                    .collect(),
            })
        } else if let Some(node) = node.downcast_ref::<SparqlJoinNode>() {
            pb::LogicalNodeKind::SparqlJoin(pb::SparqlJoinNode {
                filter: node
                    .filter()
                    .map(|expr| serialize_expr(expr, self))
                    .transpose()?,
                is_left: match node.join_type() {
                    SparqlJoinType::Inner => false,
                    SparqlJoinType::Left => true,
                },
            })
        } else if node.is::<MinusNode>() {
            pb::LogicalNodeKind::Minus(pb::Empty {})
        } else if let Some(node) = node.downcast_ref::<ExtendNode>() {
            pb::LogicalNodeKind::Extend(pb::ExtendNode {
                variable: node.variable().as_str().to_owned(),
                expression: Some(serialize_expr(node.expression(), self)?),
            })
        } else if let Some(node) = node.downcast_ref::<PatternNode>() {
            pb::LogicalNodeKind::Pattern(pb::PatternNode {
                patterns: node
                    .patterns()
                    .iter()
                    .map(|pattern| pb::OptionalTerm {
                        term: pattern.as_ref().map(term_pattern_to_proto),
                    })
                    .collect(),
            })
        } else if let Some(node) = node.downcast_ref::<PropertyPathNode>() {
            pb::LogicalNodeKind::PropertyPath(pb::PropertyPathNode {
                encoding: Some(storage_encoding_to_proto(node.encoding())?),
                active_graph: Some(active_graph_to_proto(node.active_graph())),
                graph_variable: node.graph_name_var().map(|v| v.as_str().to_owned()),
                subject: Some(term_pattern_to_proto(node.subject())),
                path: Some(path_to_proto(node.path())),
                object: Some(term_pattern_to_proto(node.object())),
            })
        } else if let Some(node) = node.downcast_ref::<KleenePlusClosureNode>() {
            pb::LogicalNodeKind::KleenePlusClosure(pb::KleenePlusClosureNode {
                disallow_cross_graph_paths: node.disallow_cross_graph_paths(),
            })
        } else if let Some(node) = node.downcast_ref::<EncodeAsObjectIdNode>() {
            let data_type = node.object_id_type().term_type();
            pb::LogicalNodeKind::EncodeAsObjectId((&data_type).try_into()?)
        } else if let Some(node) = node.downcast_ref::<DecodeObjectIdsNode>() {
            let columns = node.columns_to_decode().iter().map(Into::into).collect();
            pb::LogicalNodeKind::DecodeObjectIds(pb::Columns { columns })
        } else if let Some(node) = node.downcast_ref::<ParseRdfFileNode>() {
            pb::LogicalNodeKind::ParseRdfFile(parse_rdf_file_to_proto(node)?)
        } else if let Some(node) = node.downcast_ref::<OperatorNode>() {
            pb::LogicalNodeKind::Operator(self.operator_to_proto(node)?)
        } else {
            return not_impl_err!("Unsupported logical extension node");
        })
    }

    fn node_from_proto(
        &self,
        node: pb::LogicalNodeKind,
        inputs: &[LogicalPlan],
        ctx: &TaskContext,
    ) -> DFResult<Arc<dyn UserDefinedLogicalNode>> {
        Ok(match node {
            pb::LogicalNodeKind::QuadPattern(proto) => {
                no_input(inputs)?;
                Arc::new(self.quad_pattern_from_proto(proto)?)
            }
            pb::LogicalNodeKind::Bgp(proto) => Arc::new(BgpNode::try_new(
                inputs.to_vec(),
                parse_exprs(&proto.filters, ctx, self)?,
                proto.projection.map(|proto| columns(proto.columns)),
                columns(proto.columns_to_decode),
            )?),
            pb::LogicalNodeKind::SparqlJoin(proto) => {
                let [lhs, rhs] = two_inputs(inputs)?;
                Arc::new(SparqlJoinNode::try_new(
                    self.context.encodings().clone(),
                    lhs,
                    rhs,
                    proto
                        .filter
                        .map(|expr| parse_expr(&expr, ctx, self))
                        .transpose()?,
                    match proto.is_left {
                        true => SparqlJoinType::Left,
                        false => SparqlJoinType::Inner,
                    },
                )?)
            }
            pb::LogicalNodeKind::Minus(_) => {
                let [lhs, rhs] = two_inputs(inputs)?;
                Arc::new(MinusNode::new(lhs, rhs))
            }
            pb::LogicalNodeKind::Extend(proto) => {
                let expr = required(proto.expression, "ExtendNode.expression")?;
                Arc::new(ExtendNode::try_new(
                    single_input(inputs)?,
                    Variable::new_unchecked(proto.variable),
                    parse_expr(&expr, ctx, self)?,
                )?)
            }
            pb::LogicalNodeKind::Pattern(proto) => Arc::new(PatternNode::try_new(
                single_input(inputs)?,
                proto
                    .patterns
                    .into_iter()
                    .map(|pattern| pattern.term.map(term_pattern_from_proto).transpose())
                    .collect::<DFResult<_>>()?,
            )?),
            pb::LogicalNodeKind::PropertyPath(proto) => {
                no_input(inputs)?;
                Arc::new(PropertyPathNode::new(
                    &storage_encoding_from_proto(
                        required(proto.encoding, "PropertyPathNode.encoding")?,
                        self.context.storage_encoding(),
                    )?,
                    active_graph_from_proto(required(
                        proto.active_graph,
                        "PropertyPathNode.active_graph",
                    )?)?,
                    proto.graph_variable.map(Variable::new_unchecked),
                    term_pattern_from_proto(required(
                        proto.subject,
                        "PropertyPathNode.subject",
                    )?)?,
                    path_from_proto(required(proto.path, "PropertyPathNode.path")?)?,
                    term_pattern_from_proto(required(
                        proto.object,
                        "PropertyPathNode.object",
                    )?)?,
                ))
            }
            pb::LogicalNodeKind::KleenePlusClosure(proto) => {
                Arc::new(KleenePlusClosureNode::try_new(
                    single_input(inputs)?,
                    proto.disallow_cross_graph_paths,
                )?)
            }
            pb::LogicalNodeKind::EncodeAsObjectId(data_type) => {
                let data_type = DataType::try_from(&data_type)?;
                Arc::new(EncodeAsObjectIdNode::try_new(
                    single_input(inputs)?,
                    object_id_type_from_arrow(&data_type)?,
                )?)
            }
            pb::LogicalNodeKind::DecodeObjectIds(proto) => {
                Arc::new(DecodeObjectIdsNode::try_new(
                    single_input(inputs)?,
                    columns(proto.columns),
                )?)
            }
            pb::LogicalNodeKind::ParseRdfFile(proto) => {
                no_input(inputs)?;
                Arc::new(parse_rdf_file_from_proto(proto)?)
            }
            pb::LogicalNodeKind::Operator(proto) => {
                Arc::new(self.operator_from_proto(proto, inputs, ctx)?)
            }
        })
    }

    fn operator_to_proto(&self, node: &OperatorNode) -> DFResult<pb::OperatorNode> {
        let kind = match node.operator() {
            LogicalPlan::EmptyRelation(plan) => {
                pb::OperatorKind::EmptyRelation(pb::EmptyRelation {
                    schema: Some((&plan.schema).try_into()?),
                    produce_one_row: plan.produce_one_row,
                })
            }
            LogicalPlan::Values(plan) => {
                let rows = plan
                    .values
                    .iter()
                    .map(|row| {
                        Ok(pb::Exprs {
                            exprs: serialize_exprs(row, self)?,
                        })
                    })
                    .collect::<DFResult<_>>()?;
                pb::OperatorKind::Values(pb::Values {
                    schema: Some((&plan.schema).try_into()?),
                    rows,
                })
            }
            LogicalPlan::Projection(plan) => {
                pb::OperatorKind::Projection(pb::Projection {
                    schema: Some((&plan.schema).try_into()?),
                    exprs: serialize_exprs(&plan.expr, self)?,
                })
            }
            LogicalPlan::Filter(plan) => {
                pb::OperatorKind::Filter(serialize_expr(&plan.predicate, self)?)
            }
            LogicalPlan::Sort(plan) => pb::OperatorKind::Sort(pb::Sort {
                exprs: serialize_sorts(&plan.expr, self)?,
                fetch: plan.fetch.map(|fetch| fetch as u64),
            }),
            LogicalPlan::Union(plan) => {
                pb::OperatorKind::Union((&plan.schema).try_into()?)
            }
            LogicalPlan::Limit(Limit {
                skip, fetch: None, ..
            }) => pb::OperatorKind::Offset(pb::Offset {
                skip: skip
                    .as_ref()
                    .map(|skip| serialize_expr(skip, self))
                    .transpose()?,
            }),
            other => return internal_err!("Unexpected operator: {}", other.display()),
        };
        Ok(pb::OperatorNode { kind: Some(kind) })
    }

    fn operator_from_proto(
        &self,
        proto: pb::OperatorNode,
        inputs: &[LogicalPlan],
        ctx: &TaskContext,
    ) -> DFResult<OperatorNode> {
        let input = || single_input(inputs).map(Arc::new);
        let operator = match required(proto.kind, "OperatorNode.kind")? {
            pb::OperatorKind::EmptyRelation(proto) => {
                no_input(inputs)?;
                LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: proto.produce_one_row,
                    schema: schema_from_proto(proto.schema)?,
                })
            }
            pb::OperatorKind::Values(proto) => {
                no_input(inputs)?;
                let schema = schema_from_proto(proto.schema)?;
                let values = proto
                    .rows
                    .iter()
                    .map(|row| Ok(parse_exprs(&row.exprs, ctx, self)?))
                    .collect::<DFResult<Vec<_>>>()?;
                if values.iter().any(|row| row.len() != schema.fields().len()) {
                    return plan_err!("The rows of VALUES do not match the schema");
                }
                LogicalPlan::Values(Values { schema, values })
            }
            pb::OperatorKind::Projection(proto) => {
                LogicalPlan::Projection(Projection::try_new_with_schema(
                    parse_exprs(&proto.exprs, ctx, self)?,
                    input()?,
                    schema_from_proto(proto.schema)?,
                )?)
            }
            pb::OperatorKind::Filter(proto) => {
                let predicate = parse_expr(&proto, ctx, self)?;
                let mut filter = Filter::try_new(predicate.clone(), input()?)?;
                filter.predicate = predicate; // Without removing nested aliases
                LogicalPlan::Filter(filter)
            }
            pb::OperatorKind::Sort(proto) => LogicalPlan::Sort(Sort {
                expr: parse_sorts(&proto.exprs, ctx, self)?,
                input: input()?,
                fetch: proto.fetch.map(to_usize).transpose()?,
            }),
            pb::OperatorKind::Union(schema) => LogicalPlan::Union(Union {
                inputs: inputs.iter().cloned().map(Arc::new).collect(),
                schema: schema_from_proto(Some(schema))?,
            }),
            pb::OperatorKind::Offset(proto) => LogicalPlan::Limit(Limit {
                skip: proto
                    .skip
                    .map(|skip| parse_expr(&skip, ctx, self).map(Box::new))
                    .transpose()?,
                fetch: None,
                input: input()?,
            }),
        };
        Ok(OperatorNode::new(operator))
    }

    fn quad_pattern_from_proto(
        &self,
        proto: pb::QuadPatternNode,
    ) -> DFResult<QuadPatternNode> {
        let encoding = storage_encoding_from_proto(
            required(proto.storage_encoding, "QuadPatternNode.storage_encoding")?,
            self.context.storage_encoding(),
        )?;
        let pattern =
            quad_pattern_from_proto(required(proto.pattern, "QuadPatternNode.pattern")?)?;
        let create = match pattern.blank_node_mode {
            BlankNodeMatchingMode::Variable => QuadPatternNode::new,
            BlankNodeMatchingMode::Filter => {
                QuadPatternNode::new_with_blank_nodes_as_filter
            }
        };
        let node = create(
            encoding,
            pattern.active_graph,
            pattern.graph_variable,
            pattern.triple_pattern,
        );

        let Some(projection) = proto.projection else {
            return Ok(node);
        };
        let projection = indices_from_proto(projection)?;
        let num_columns = UserDefinedLogicalNode::schema(&node).fields().len();
        if projection.iter().any(|idx| *idx >= num_columns) {
            return plan_err!("Invalid projection of a quad pattern: {projection:?}");
        }
        node.with_projection(projection)
    }
}

impl LogicalExtensionCodec for RdfFusionLogicalCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[LogicalPlan],
        ctx: &TaskContext,
    ) -> DFResult<Extension> {
        let proto = decode_message::<pb::LogicalNode>(buf)?;
        let kind = required(proto.kind, "LogicalNode.kind")?;
        let node = self.node_from_proto(kind, inputs, ctx)?;
        Ok(Extension { node })
    }

    fn try_encode(&self, node: &Extension, buf: &mut Vec<u8>) -> DFResult<()> {
        let kind = self.node_to_proto(node.node.as_ref())?;
        buf.extend(pb::LogicalNode { kind: Some(kind) }.encode_to_vec());
        Ok(())
    }

    fn try_decode_table_provider(
        &self,
        _buf: &[u8],
        table_ref: &TableReference,
        _schema: SchemaRef,
        _ctx: &TaskContext,
    ) -> DFResult<Arc<dyn TableProvider>> {
        not_impl_err!("Deserializing the table {table_ref} is not supported")
    }

    fn try_encode_table_provider(
        &self,
        table_ref: &TableReference,
        _node: Arc<dyn TableProvider>,
        _buf: &mut Vec<u8>,
    ) -> DFResult<()> {
        not_impl_err!("Serializing the table {table_ref} is not supported")
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> DFResult<Arc<ScalarUDF>> {
        decode_udf(&self.context, name, buf)
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> DFResult<()> {
        encode_udf(&self.context, node, buf)
    }

    fn try_decode_udaf(&self, name: &str, buf: &[u8]) -> DFResult<Arc<AggregateUDF>> {
        decode_udaf(&self.context, name, buf)
    }

    fn try_encode_udaf(&self, node: &AggregateUDF, buf: &mut Vec<u8>) -> DFResult<()> {
        encode_udaf(&self.context, node, buf)
    }
}

fn no_input(inputs: &[LogicalPlan]) -> DFResult<()> {
    match inputs {
        [] => Ok(()),
        _ => plan_err!("Expected no input but got {}", inputs.len()),
    }
}

fn single_input(inputs: &[LogicalPlan]) -> DFResult<LogicalPlan> {
    match inputs {
        [input] => Ok(input.clone()),
        _ => plan_err!("Expected 1 input but got {}", inputs.len()),
    }
}

fn two_inputs(inputs: &[LogicalPlan]) -> DFResult<[LogicalPlan; 2]> {
    match inputs {
        [lhs, rhs] => Ok([lhs.clone(), rhs.clone()]),
        _ => plan_err!("Expected 2 inputs but got {}", inputs.len()),
    }
}

fn columns(columns: Vec<protobuf_common::Column>) -> Vec<Column> {
    columns.into_iter().map(Into::into).collect()
}

fn parse_rdf_file_to_proto(node: &ParseRdfFileNode) -> DFResult<pb::ParseRdfFileNode> {
    let ParseRdfFileNode {
        source,
        options,
        schema,
    } = node;
    let Some(url) = source.url() else {
        return not_impl_err!("Serializing a scan of an RDF stream is not supported");
    };

    let media_type = options.format.media_type();
    if RdfFormat::from_media_type(media_type) != Some(options.format) {
        return not_impl_err!(
            "Serializing the format {} is not supported",
            options.format
        );
    }

    Ok(pb::ParseRdfFileNode {
        url: url.to_string(),
        media_type: media_type.to_owned(),
        base_iri: options.base_iri.as_ref().map(|iri| iri.as_str().to_owned()),
        blank_node_renamer_seed: options
            .blank_node_renamer
            .as_ref()
            .map(|renamer| renamer.seed().to_owned()),
        default_graph: options.default_graph.as_ref().map(graph_name_to_proto),
        without_named_graphs: options.without_named_graphs,
        schema: Some(schema.try_into()?),
    })
}

fn parse_rdf_file_from_proto(proto: pb::ParseRdfFileNode) -> DFResult<ParseRdfFileNode> {
    let url =
        Url::parse(&proto.url).map_err(|err| DataFusionError::External(Box::new(err)))?;
    let format = RdfFormat::from_media_type(&proto.media_type).ok_or_else(|| {
        plan_datafusion_err!("Unknown RDF media type {}", proto.media_type)
    })?;
    let options = RdfFileScanOptions {
        format,
        base_iri: proto
            .base_iri
            .map(Iri::parse)
            .transpose()
            .map_err(|err| DataFusionError::External(Box::new(err)))?,
        blank_node_renamer: proto
            .blank_node_renamer_seed
            .map(BlankNodeRenamer::from_seed),
        default_graph: proto.default_graph.map(graph_name_from_proto).transpose()?,
        without_named_graphs: proto.without_named_graphs,
    };
    Ok(ParseRdfFileNode::new(
        RdfInputSource::from_url(url),
        options,
        schema_from_proto(proto.schema)?,
    ))
}

fn schema_from_proto(schema: Option<DfSchema>) -> DFResult<DFSchemaRef> {
    Ok(required(schema, "schema")?.try_into()?)
}
