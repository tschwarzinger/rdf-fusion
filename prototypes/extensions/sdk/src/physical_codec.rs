//! Physical plans as protobuf.
//!
//! Nodes that `datafusion-proto` does not know (e.g., quad scans) are replaced by references. The
//! library that encodes the plan keeps the nodes and restores them when it decodes the result.

use crate::codec::{decode, decode_pattern, encode_pattern};
use crate::context::PlanContext;
use crate::data::FfiStream;
use crate::ffi_object;
use crate::object::FfiResult;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{internal_datafusion_err, internal_err, not_impl_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    FilterDescription, FilterPushdownPhase,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PhysicalExpr,
    PlanProperties,
};
use datafusion_proto::physical_plan::{
    AsExecutionPlan, PhysicalExtensionCodec, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::PhysicalPlanNode;
use datafusion_proto_common::protobuf_common;
use prost::Message;
use rdf_fusion_common::{DFResult, QuadPattern};
use stabby::vec::Vec as SVec;
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex};

/// A physical operator with one input that is implemented by an extension.
pub trait Operator: Debug + Send + Sync {
    fn execute(
        &self,
        payload: &[u8],
        partition: usize,
        input: SendableRecordBatchStream,
    ) -> DFResult<SendableRecordBatchStream>;
}

ffi_object! {
    FfiOperator for Arc<dyn Operator> {
        fn execute(
            this,
            payload: SVec<u8>,
            partition: u64,
            input: FfiStream,
        ) -> FfiResult<FfiStream> {
            input
                .import()
                .and_then(|input| {
                    this.execute(payload.as_slice(), partition as usize, input)
                })
                .map(FfiStream::export)
                .into()
        }
    }
}

#[derive(Debug)]
pub struct ForeignOperator(pub FfiOperator);

impl Operator for ForeignOperator {
    fn execute(
        &self,
        payload: &[u8],
        partition: usize,
        input: SendableRecordBatchStream,
    ) -> DFResult<SendableRecordBatchStream> {
        let schema = input.schema();
        let input = FfiStream::export(input);
        let stream =
            unsafe { (self.0.execute)(&self.0, payload.into(), partition as u64, input) };
        stream.into_result()?.import_with_schema(schema)
    }
}

/// Executes an [`Operator`]. The operator must not change the schema or the order.
#[derive(Debug)]
pub struct OperatorExec {
    pub name: String,
    pub payload: Vec<u8>,
    /// Whether filters on the output may be applied to the input instead. This is wrong for some
    /// operators, e.g., for a cache that is used by multiple queries.
    pub forwards_filters: bool,
    pub input: Arc<dyn ExecutionPlan>,
    /// Not set in the extension that creates the node.
    pub operator: Option<Arc<dyn Operator>>,
}

/// A quad pattern that is planned by the host.
#[derive(Debug)]
pub struct QuadPatternRefExec {
    pub pattern: QuadPattern,
    pub projection: Option<Vec<usize>>,
    properties: Arc<PlanProperties>,
}

impl QuadPatternRefExec {
    pub fn new(
        pattern: QuadPattern,
        projection: Option<Vec<usize>>,
        schema: SchemaRef,
    ) -> Self {
        let equivalences = EquivalenceProperties::new(schema);
        Self {
            pattern,
            projection,
            properties: Arc::new(properties(equivalences, 1)),
        }
    }
}

/// A node of the host. The extension only sees its properties.
#[derive(Debug)]
pub struct HostNodeExec {
    pub id: u32,
    pub name: String,
    children: Vec<Arc<dyn ExecutionPlan>>,
    properties: Arc<PlanProperties>,
}

fn properties(equivalences: EquivalenceProperties, partitions: usize) -> PlanProperties {
    PlanProperties::new(
        equivalences,
        Partitioning::UnknownPartitioning(partitions),
        EmissionType::Incremental,
        Boundedness::Bounded,
    )
}

macro_rules! display_as {
    ($type:ty, |$this:ident, $f:ident| $body:expr) => {
        impl DisplayAs for $type {
            fn fmt_as(
                &self,
                _: DisplayFormatType,
                $f: &mut Formatter<'_>,
            ) -> std::fmt::Result {
                let $this = self;
                $body
            }
        }
    };
}

display_as!(OperatorExec, |this, f| write!(
    f,
    "OperatorExec: {}",
    this.name
));
display_as!(HostNodeExec, |this, f| write!(
    f,
    "HostNodeExec: {}",
    this.name
));
display_as!(QuadPatternRefExec, |this, f| write!(
    f,
    "QuadPatternRefExec: {}",
    this.pattern.triple_pattern
));

impl ExecutionPlan for OperatorExec {
    fn name(&self) -> &str {
        "OperatorExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn gather_filters_for_pushdown(
        &self,
        _: FilterPushdownPhase,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _: &ConfigOptions,
    ) -> DFResult<FilterDescription> {
        match self.forwards_filters {
            true => FilterDescription::from_children(filters, &self.children()),
            false => Ok(FilterDescription::all_unsupported(
                &filters,
                &self.children(),
            )),
        }
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            name: self.name.clone(),
            payload: self.payload.clone(),
            forwards_filters: self.forwards_filters,
            input: children.remove(0),
            operator: self.operator.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let Some(operator) = &self.operator else {
            return internal_err!("The operator {} is not available", self.name);
        };
        let input = self.input.execute(partition, context)?;
        operator.execute(&self.payload, partition, input)
    }
}

macro_rules! placeholder {
    ($type:ty, $name:literal, |$this:ident| $children:expr, |$new:ident, $inputs:ident| $with:expr) => {
        impl ExecutionPlan for $type {
            fn name(&self) -> &str {
                $name
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                let $this = self;
                $children
            }

            fn apply_expressions(
                &self,
                _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
            ) -> DFResult<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }

            fn with_new_children(
                self: Arc<Self>,
                $inputs: Vec<Arc<dyn ExecutionPlan>>,
            ) -> DFResult<Arc<dyn ExecutionPlan>> {
                let $new = self;
                Ok($with)
            }

            fn execute(
                &self,
                _: usize,
                _: Arc<TaskContext>,
            ) -> DFResult<SendableRecordBatchStream> {
                internal_err!("{} is only a reference", $name)
            }
        }
    };
}

placeholder!(
    QuadPatternRefExec,
    "QuadPatternRefExec",
    |_this| Vec::new(),
    |this, _inputs| this
);
placeholder!(
    HostNodeExec,
    "HostNodeExec",
    |this| this.children.iter().collect(),
    |this, children| Arc::new(HostNodeExec {
        id: this.id,
        name: this.name.clone(),
        children,
        properties: Arc::clone(&this.properties),
    })
);

#[derive(Clone, PartialEq, Message)]
struct ReferenceMessage {
    #[prost(uint32, tag = "1")]
    id: u32,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(message, required, tag = "3")]
    schema: protobuf_common::Schema,
    #[prost(uint32, tag = "4")]
    partitions: u32,
    /// The columns of the first ordering: index, descending, nulls first.
    #[prost(uint32, repeated, tag = "5")]
    ordering: Vec<u32>,
}

#[derive(Clone, PartialEq, Message)]
struct OperatorMessage {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bytes = "vec", tag = "2")]
    payload: Vec<u8>,
    #[prost(bool, tag = "3")]
    forwards_filters: bool,
}

#[derive(Clone, PartialEq, Message)]
struct PatternRefMessage {
    #[prost(bytes = "vec", tag = "1")]
    pattern: Vec<u8>,
    #[prost(uint32, repeated, tag = "2")]
    projection: Vec<u32>,
    #[prost(bool, tag = "3")]
    has_projection: bool,
    #[prost(message, required, tag = "4")]
    schema: protobuf_common::Schema,
}

#[derive(Clone, PartialEq, Message)]
struct PhysicalNodeMessage {
    #[prost(oneof = "PhysicalNodeKind", tags = "1, 2, 3")]
    kind: Option<PhysicalNodeKind>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
enum PhysicalNodeKind {
    #[prost(message, tag = "1")]
    Reference(ReferenceMessage),
    #[prost(message, tag = "2")]
    Operator(OperatorMessage),
    #[prost(message, tag = "3")]
    Pattern(PatternRefMessage),
}

#[expect(
    deprecated,
    reason = "`replace_children` is not implemented by all nodes yet"
)]
pub fn with_children(
    node: Arc<dyn ExecutionPlan>,
    children: Vec<Arc<dyn ExecutionPlan>>,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    node.with_new_children(children)
}

/// One codec is used per plan, as it stores the referenced nodes.
#[derive(Debug)]
pub struct RdfFusionPhysicalCodec {
    context: PlanContext,
    nodes: Mutex<Vec<Arc<dyn ExecutionPlan>>>,
    operators: HashMap<String, Arc<dyn Operator>>,
}

impl RdfFusionPhysicalCodec {
    pub fn new(
        context: PlanContext,
        operators: HashMap<String, Arc<dyn Operator>>,
    ) -> Self {
        Self {
            context,
            nodes: Mutex::new(Vec::new()),
            operators,
        }
    }

    pub fn encode_plan(&self, plan: Arc<dyn ExecutionPlan>) -> DFResult<Vec<u8>> {
        Ok(PhysicalPlanNode::try_from_physical_plan(plan, self)?.encode_to_vec())
    }

    pub fn decode_plan(&self, bytes: &[u8]) -> DFResult<Arc<dyn ExecutionPlan>> {
        decode::<PhysicalPlanNode>(bytes)?
            .try_into_physical_plan(&self.context.task_context, self)
    }
}

impl PhysicalExtensionCodec for RdfFusionPhysicalCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _: &TaskContext,
        _: &dyn PhysicalProtoConverterExtension,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let kind = decode::<PhysicalNodeMessage>(buf)?
            .kind
            .ok_or_else(|| internal_datafusion_err!("Unknown RDF Fusion node"))?;
        match kind {
            PhysicalNodeKind::Reference(message) => {
                let node = self
                    .nodes
                    .lock()
                    .expect("Not poisoned")
                    .get(message.id as usize)
                    .cloned();
                // This library has encoded the plan before, so the node is restored.
                if let Some(node) = node {
                    return match inputs.is_empty() {
                        true => Ok(node),
                        false => with_children(node, inputs.to_vec()),
                    };
                }
                let schema = Arc::new(Schema::try_from(&message.schema)?);
                let mut equivalences = EquivalenceProperties::new(Arc::clone(&schema));
                let ordering = message.ordering.as_chunks::<3>().0.iter().map(|key| {
                    let idx = key[0] as usize;
                    PhysicalSortExpr::new(
                        Arc::new(Column::new(schema.field(idx).name(), idx)),
                        datafusion::arrow::compute::SortOptions {
                            descending: key[1] == 1,
                            nulls_first: key[2] == 1,
                        },
                    )
                });
                equivalences.add_ordering(ordering);
                Ok(Arc::new(HostNodeExec {
                    id: message.id,
                    name: message.name,
                    children: inputs.to_vec(),
                    properties: Arc::new(properties(
                        equivalences,
                        message.partitions as usize,
                    )),
                }))
            }
            PhysicalNodeKind::Operator(message) => Ok(Arc::new(OperatorExec {
                operator: self.operators.get(&message.name).cloned(),
                name: message.name,
                payload: message.payload,
                forwards_filters: message.forwards_filters,
                input: Arc::clone(&inputs[0]),
            })),
            PhysicalNodeKind::Pattern(message) => Ok(Arc::new(QuadPatternRefExec::new(
                decode_pattern(&message.pattern)?,
                message.has_projection.then(|| {
                    message.projection.iter().map(|idx| *idx as usize).collect()
                }),
                Arc::new(Schema::try_from(&message.schema)?),
            ))),
        }
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        _: &dyn PhysicalProtoConverterExtension,
    ) -> DFResult<()> {
        let kind = if let Some(node) = node.downcast_ref::<OperatorExec>() {
            PhysicalNodeKind::Operator(OperatorMessage {
                name: node.name.clone(),
                payload: node.payload.clone(),
                forwards_filters: node.forwards_filters,
            })
        } else if let Some(node) = node.downcast_ref::<QuadPatternRefExec>() {
            PhysicalNodeKind::Pattern(PatternRefMessage {
                pattern: encode_pattern(&node.pattern),
                projection: node
                    .projection
                    .iter()
                    .flatten()
                    .map(|idx| *idx as u32)
                    .collect(),
                has_projection: node.projection.is_some(),
                schema: node.schema().as_ref().try_into()?,
            })
        } else if let Some(host) = node.downcast_ref::<HostNodeExec>() {
            PhysicalNodeKind::Reference(ReferenceMessage {
                id: host.id,
                name: host.name.clone(),
                schema: node.schema().as_ref().try_into()?,
                partitions: node.output_partitioning().partition_count() as u32,
                ordering: Vec::new(),
            })
        } else {
            let ordering = node.output_ordering().map(|ordering| {
                ordering
                    .iter()
                    .map_while(|sort| {
                        Some([
                            sort.expr.downcast_ref::<Column>()?.index() as u32,
                            u32::from(sort.options.descending),
                            u32::from(sort.options.nulls_first),
                        ])
                    })
                    .flatten()
                    .collect::<Vec<_>>()
            });
            let mut nodes = self.nodes.lock().expect("Not poisoned");
            nodes.push(Arc::clone(&node));
            PhysicalNodeKind::Reference(ReferenceMessage {
                id: nodes.len() as u32 - 1,
                name: node.name().to_owned(),
                schema: node.schema().as_ref().try_into()?,
                partitions: node.output_partitioning().partition_count() as u32,
                ordering: ordering.unwrap_or_default(),
            })
        };
        if buf.is_empty() {
            return PhysicalNodeMessage { kind: Some(kind) }
                .encode(buf)
                .map_err(|error| internal_datafusion_err!("{error}"));
        }
        not_impl_err!("Expected an empty buffer")
    }
}
