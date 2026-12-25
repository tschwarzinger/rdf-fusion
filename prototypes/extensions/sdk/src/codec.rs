//! The logical and physical plans of RDF Fusion as protobuf.
//!
//! `ForeignLogicalExtensionCodec` of `datafusion-ffi` does not support extension nodes. This codec is
//! linked into the host and into the extension instead, and only bytes cross the boundary. Both
//! sides must use the same [`PLAN_FORMAT`](crate::abi::PLAN_FORMAT) and DataFusion version, as
//! DataFusion does not guarantee compatibility between versions of its protobuf messages.
//!
//! The codec supports the logical nodes that remain after RDF Fusion's lowering rule.

use crate::context::PlanContext;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{
    Column, DFSchemaRef, TableReference, internal_datafusion_err, not_impl_err, plan_err,
};
use datafusion::datasource::TableProvider;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore,
};
use datafusion_proto::logical_plan::from_proto::parse_expr;
use datafusion_proto::logical_plan::to_proto::serialize_expr;
use datafusion_proto::logical_plan::{AsLogicalPlan, LogicalExtensionCodec};
use datafusion_proto::protobuf::{LogicalExprNode, LogicalPlanNode};
use datafusion_proto_common::protobuf_common;
use prost::Message;
use rdf_fusion_common::{
    ActiveGraph, BlankNode, BlankNodeMatchingMode, DFResult, GraphName, NamedNode,
    NamedNodePattern, QuadPattern, Term, TermPattern, TriplePattern, Variable,
};
use rdf_fusion_logical::bgp::BgpNode;
use rdf_fusion_logical::encoding::object_id::DecodeObjectIdsNode;
use rdf_fusion_logical::paths::KleenePlusClosureNode;
use rdf_fusion_logical::quad_pattern::QuadPatternNode;
use std::cmp::Ordering;
use std::fmt::Formatter;
use std::str::FromStr;
use std::sync::Arc;

//
// Quad patterns
//

/// A quad pattern. Terms use the syntax of SPARQL (e.g., `?x`, `<iri>`, `"a"@en`).
#[derive(Clone, PartialEq, Eq, Hash, Message)]
pub struct PatternMessage {
    /// 0: default graph, 1: all graphs, 2: union of `graphs`, 3: any named graph.
    #[prost(uint32, tag = "1")]
    pub active_graph: u32,
    /// The empty string is the default graph.
    #[prost(string, repeated, tag = "2")]
    pub graphs: Vec<String>,
    #[prost(string, optional, tag = "3")]
    pub graph_variable: Option<String>,
    #[prost(string, tag = "4")]
    pub subject: String,
    #[prost(string, tag = "5")]
    pub predicate: String,
    #[prost(string, tag = "6")]
    pub object: String,
    #[prost(bool, tag = "7")]
    pub blank_nodes_as_filter: bool,
}

impl From<&QuadPattern> for PatternMessage {
    fn from(pattern: &QuadPattern) -> Self {
        let (active_graph, graphs) = match &pattern.active_graph {
            ActiveGraph::DefaultGraph => (0, Vec::new()),
            ActiveGraph::AllGraphs => (1, Vec::new()),
            ActiveGraph::Union(graphs) => (
                2,
                graphs
                    .iter()
                    .map(|graph| match graph {
                        GraphName::DefaultGraph => String::new(),
                        graph => graph.to_string(),
                    })
                    .collect(),
            ),
            ActiveGraph::AnyNamedGraph => (3, Vec::new()),
        };
        Self {
            active_graph,
            graphs,
            graph_variable: pattern
                .graph_variable
                .as_ref()
                .map(|variable| variable.as_str().to_owned()),
            subject: pattern.triple_pattern.subject.to_string(),
            predicate: pattern.triple_pattern.predicate.to_string(),
            object: pattern.triple_pattern.object.to_string(),
            blank_nodes_as_filter: pattern.blank_node_mode
                == BlankNodeMatchingMode::Filter,
        }
    }
}

fn parse_term(value: &str) -> DFResult<TermPattern> {
    if let Some(variable) = value.strip_prefix('?') {
        return Ok(TermPattern::Variable(Variable::new_unchecked(variable)));
    }
    let term = Term::from_str(value)
        .map_err(|error| internal_datafusion_err!("Invalid term {value}: {error}"))?;
    Ok(match term {
        Term::NamedNode(node) => TermPattern::NamedNode(node),
        Term::BlankNode(node) => TermPattern::BlankNode(node),
        Term::Literal(literal) => TermPattern::Literal(literal),
    })
}

impl TryFrom<&PatternMessage> for QuadPattern {
    type Error = datafusion::common::DataFusionError;

    fn try_from(message: &PatternMessage) -> DFResult<Self> {
        let active_graph = match message.active_graph {
            0 => ActiveGraph::DefaultGraph,
            1 => ActiveGraph::AllGraphs,
            2 => ActiveGraph::Union(
                message
                    .graphs
                    .iter()
                    .map(|graph| match graph.as_str() {
                        "" => Ok(GraphName::DefaultGraph),
                        graph => match parse_term(graph)? {
                            TermPattern::NamedNode(node) => Ok(node.into()),
                            TermPattern::BlankNode(node) => Ok(node.into()),
                            _ => plan_err!("Invalid graph: {graph}"),
                        },
                    })
                    .collect::<DFResult<Vec<_>>>()?,
            ),
            3 => ActiveGraph::AnyNamedGraph,
            other => return plan_err!("Unknown active graph: {other}"),
        };
        let predicate = match parse_term(&message.predicate)? {
            TermPattern::NamedNode(node) => NamedNodePattern::NamedNode(node),
            TermPattern::Variable(variable) => NamedNodePattern::Variable(variable),
            other => return plan_err!("Invalid predicate: {other}"),
        };
        Ok(QuadPattern::new(
            active_graph,
            message.graph_variable.as_ref().map(Variable::new_unchecked),
            TriplePattern {
                subject: parse_term(&message.subject)?,
                predicate,
                object: parse_term(&message.object)?,
            },
            match message.blank_nodes_as_filter {
                true => BlankNodeMatchingMode::Filter,
                false => BlankNodeMatchingMode::Variable,
            },
        ))
    }
}

pub fn encode_pattern(pattern: &QuadPattern) -> Vec<u8> {
    PatternMessage::from(pattern).encode_to_vec()
}

pub fn decode_pattern(bytes: &[u8]) -> DFResult<QuadPattern> {
    QuadPattern::try_from(&decode::<PatternMessage>(bytes)?)
}

pub fn decode<T: Message + Default>(bytes: &[u8]) -> DFResult<T> {
    T::decode(bytes).map_err(|error| internal_datafusion_err!("Invalid message: {error}"))
}

/// Prevents unused import warnings for types that only appear in patterns.
pub type GraphTerms = (NamedNode, BlankNode);

//
// ExtensionScanNode
//

/// A leaf that reads from a [`ScanSource`](crate::scan::ScanSource).
///
/// If the source cannot answer the request at planning time (e.g., as an index is stale), the host
/// uses the `fallback`.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ExtensionScanNode {
    pub source: String,
    pub payload: Vec<u8>,
    pub schema: DFSchemaRef,
    pub fallback: Option<Arc<LogicalPlan>>,
}

impl std::fmt::Debug for ExtensionScanNode {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl PartialOrd for ExtensionScanNode {
    fn partial_cmp(&self, _: &Self) -> Option<Ordering> {
        None
    }
}

impl UserDefinedLogicalNodeCore for ExtensionScanNode {
    fn name(&self) -> &str {
        "ExtensionScan"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        Vec::new()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "ExtensionScan: source={}", self.source)
    }

    fn with_exprs_and_inputs(&self, _: Vec<Expr>, _: Vec<LogicalPlan>) -> DFResult<Self> {
        Ok(self.clone())
    }
}

//
// Codec
//

#[derive(Clone, PartialEq, Message)]
struct ColumnMessage {
    #[prost(string, optional, tag = "1")]
    relation: Option<String>,
    #[prost(string, tag = "2")]
    name: String,
}

impl From<&Column> for ColumnMessage {
    fn from(column: &Column) -> Self {
        Self {
            relation: column
                .relation
                .as_ref()
                .map(|relation| relation.to_string()),
            name: column.name.clone(),
        }
    }
}

impl From<ColumnMessage> for Column {
    fn from(message: ColumnMessage) -> Self {
        Column::new(message.relation.map(TableReference::from), message.name)
    }
}

#[derive(Clone, PartialEq, Message)]
struct ColumnsMessage {
    #[prost(message, repeated, tag = "1")]
    columns: Vec<ColumnMessage>,
}

impl ColumnsMessage {
    fn new(columns: &[Column]) -> Self {
        Self {
            columns: columns.iter().map(ColumnMessage::from).collect(),
        }
    }

    fn into_columns(self) -> Vec<Column> {
        self.columns.into_iter().map(Column::from).collect()
    }
}

#[derive(Clone, PartialEq, Message)]
struct ProjectionMessage {
    #[prost(uint32, repeated, tag = "1")]
    columns: Vec<u32>,
}

#[derive(Clone, PartialEq, Message)]
struct QuadPatternMessage {
    #[prost(message, required, tag = "1")]
    pattern: PatternMessage,
    #[prost(message, optional, tag = "2")]
    projection: Option<ProjectionMessage>,
    /// Quad patterns that return all quads use the names of the quad table instead of variables.
    #[prost(bool, tag = "3")]
    all_quads: bool,
}

#[derive(Clone, PartialEq, Message)]
struct BgpMessage {
    #[prost(message, repeated, tag = "1")]
    filters: Vec<LogicalExprNode>,
    #[prost(message, optional, tag = "2")]
    projection: Option<ColumnsMessage>,
    #[prost(message, required, tag = "3")]
    columns_to_decode: ColumnsMessage,
}

#[derive(Clone, PartialEq, Message)]
struct ScanMessage {
    #[prost(string, tag = "1")]
    source: String,
    #[prost(bytes = "vec", tag = "2")]
    payload: Vec<u8>,
    #[prost(message, required, tag = "3")]
    schema: protobuf_common::DfSchema,
    #[prost(message, optional, tag = "4")]
    fallback: Option<LogicalPlanNode>,
}

#[derive(Clone, PartialEq, Message)]
struct NodeMessage {
    #[prost(oneof = "NodeKind", tags = "1, 2, 3, 4, 5")]
    kind: Option<NodeKind>,
}

#[allow(clippy::large_enum_variant, reason = "Only exists while encoding")]
#[derive(Clone, PartialEq, prost::Oneof)]
enum NodeKind {
    #[prost(message, tag = "1")]
    QuadPattern(QuadPatternMessage),
    #[prost(message, tag = "2")]
    Bgp(BgpMessage),
    #[prost(message, tag = "3")]
    DecodeObjectIds(ColumnsMessage),
    /// Whether paths across graphs are disallowed.
    #[prost(bool, tag = "4")]
    KleenePlus(bool),
    #[prost(message, tag = "5")]
    Scan(ScanMessage),
}

/// Encodes the logical nodes of RDF Fusion.
#[derive(Debug)]
pub struct RdfFusionLogicalCodec {
    context: PlanContext,
}

impl RdfFusionLogicalCodec {
    pub fn new(context: PlanContext) -> Self {
        Self { context }
    }

    pub fn encode_plan(&self, plan: &LogicalPlan) -> DFResult<Vec<u8>> {
        let node = LogicalPlanNode::try_from_logical_plan(plan, self)?;
        Ok(node.encode_to_vec())
    }

    pub fn decode_plan(&self, bytes: &[u8]) -> DFResult<LogicalPlan> {
        decode::<LogicalPlanNode>(bytes)?
            .try_into_logical_plan(&self.context.task_context, self)
    }
}

impl LogicalExtensionCodec for RdfFusionLogicalCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[LogicalPlan],
        ctx: &TaskContext,
    ) -> DFResult<Extension> {
        let kind = decode::<NodeMessage>(buf)?
            .kind
            .ok_or_else(|| internal_datafusion_err!("Unknown RDF Fusion node"))?;
        let node: Arc<dyn datafusion::logical_expr::UserDefinedLogicalNode> = match kind {
            NodeKind::QuadPattern(message) => {
                let encoding = self.context.view.storage_encoding().clone();
                let pattern = QuadPattern::try_from(&message.pattern)?;
                let node = match message.all_quads {
                    true => {
                        QuadPatternNode::new_all_quads(encoding, pattern.active_graph)
                    }
                    false => {
                        let create = match pattern.blank_node_mode {
                            BlankNodeMatchingMode::Variable => QuadPatternNode::new,
                            BlankNodeMatchingMode::Filter => {
                                QuadPatternNode::new_with_blank_nodes_as_filter
                            }
                        };
                        create(
                            encoding,
                            pattern.active_graph,
                            pattern.graph_variable,
                            pattern.triple_pattern,
                        )
                    }
                };
                Arc::new(match message.projection {
                    None => node,
                    Some(projection) => node.with_projection(
                        projection.columns.iter().map(|idx| *idx as usize).collect(),
                    )?,
                })
            }
            NodeKind::Bgp(message) => {
                let filters = message
                    .filters
                    .iter()
                    .map(|filter| Ok(parse_expr(filter, ctx, self)?))
                    .collect::<DFResult<Vec<_>>>()?;
                Arc::new(BgpNode::try_new(
                    inputs.to_vec(),
                    filters,
                    message.projection.map(ColumnsMessage::into_columns),
                    message.columns_to_decode.into_columns(),
                )?)
            }
            NodeKind::DecodeObjectIds(columns) => Arc::new(DecodeObjectIdsNode::try_new(
                inputs[0].clone(),
                columns.into_columns(),
            )?),
            NodeKind::KleenePlus(disallow_cross_graph_paths) => {
                Arc::new(KleenePlusClosureNode::try_new(
                    inputs[0].clone(),
                    disallow_cross_graph_paths,
                )?)
            }
            NodeKind::Scan(message) => Arc::new(ExtensionScanNode {
                source: message.source,
                payload: message.payload,
                schema: Arc::new((&message.schema).try_into()?),
                fallback: message
                    .fallback
                    .map(|plan| plan.try_into_logical_plan(ctx, self))
                    .transpose()?
                    .map(Arc::new),
            }),
        };
        Ok(Extension { node })
    }

    fn try_encode(&self, node: &Extension, buf: &mut Vec<u8>) -> DFResult<()> {
        let any = node.node.as_any();
        let kind = if let Some(node) = any.downcast_ref::<QuadPatternNode>() {
            let pattern = node.quad_pattern();
            let all_quads = pattern.graph_variable.as_ref().is_some_and(|variable| {
                variable.as_str() == rdf_fusion_common::quads::COL_GRAPH
            });
            NodeKind::QuadPattern(QuadPatternMessage {
                pattern: pattern.into(),
                projection: node.projection.as_ref().map(|projection| {
                    ProjectionMessage {
                        columns: projection.iter().map(|idx| *idx as u32).collect(),
                    }
                }),
                all_quads,
            })
        } else if let Some(node) = any.downcast_ref::<BgpNode>() {
            NodeKind::Bgp(BgpMessage {
                filters: node
                    .filters
                    .iter()
                    .map(|filter| Ok(serialize_expr(filter, self)?))
                    .collect::<DFResult<Vec<_>>>()?,
                projection: node.projection.as_deref().map(ColumnsMessage::new),
                columns_to_decode: ColumnsMessage::new(&node.columns_to_decode),
            })
        } else if let Some(node) = any.downcast_ref::<DecodeObjectIdsNode>() {
            NodeKind::DecodeObjectIds(ColumnsMessage::new(node.columns_to_decode()))
        } else if let Some(node) = any.downcast_ref::<KleenePlusClosureNode>() {
            NodeKind::KleenePlus(node.disallow_cross_graph_paths())
        } else if let Some(node) = any.downcast_ref::<ExtensionScanNode>() {
            NodeKind::Scan(ScanMessage {
                source: node.source.clone(),
                payload: node.payload.clone(),
                schema: (&node.schema).try_into()?,
                fallback: node
                    .fallback
                    .as_ref()
                    .map(|plan| LogicalPlanNode::try_from_logical_plan(plan, self))
                    .transpose()?,
            })
        } else {
            return not_impl_err!("The node {} cannot be serialized", node.node.name());
        };
        NodeMessage { kind: Some(kind) }
            .encode(buf)
            .map_err(|error| internal_datafusion_err!("{error}"))
    }

    fn try_decode_table_provider(
        &self,
        _: &[u8],
        table: &TableReference,
        _: SchemaRef,
        _: &TaskContext,
    ) -> DFResult<Arc<dyn TableProvider>> {
        not_impl_err!("The table {table} cannot be deserialized")
    }

    fn try_encode_table_provider(
        &self,
        table: &TableReference,
        _: Arc<dyn TableProvider>,
        _: &mut Vec<u8>,
    ) -> DFResult<()> {
        not_impl_err!("The table {table} cannot be serialized")
    }
}
