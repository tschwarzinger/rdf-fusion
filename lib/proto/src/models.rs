//! The protobuf messages of RDF Fusion's operators and functions.
//!
//! Messages of DataFusion (e.g., expressions) are embedded directly.

use datafusion_proto::protobuf::{
    LogicalExprNode, LogicalPlanNode, PhysicalExprNode, PhysicalPlanNode, SortExprNode,
};
use datafusion_proto_common::protobuf_common::{ArrowType, Column, DfSchema, Field};
use prost::{Enumeration, Message, Oneof};

#[derive(Clone, PartialEq, Message)]
pub struct Empty {}

// RDF and SPARQL

/// Any kind of RDF term, variable, or graph name.
#[derive(Clone, PartialEq, Message)]
pub struct Term {
    #[prost(oneof = "TermKind", tags = "1, 2, 3, 4, 5")]
    pub kind: Option<TermKind>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum TermKind {
    #[prost(string, tag = "1")]
    NamedNode(String),
    #[prost(string, tag = "2")]
    BlankNode(String),
    #[prost(message, tag = "3")]
    Literal(Literal),
    #[prost(string, tag = "4")]
    Variable(String),
    #[prost(message, tag = "5")]
    DefaultGraph(Empty),
}

#[derive(Clone, PartialEq, Message)]
pub struct Literal {
    #[prost(string, tag = "1")]
    pub value: String,
    #[prost(string, optional, tag = "2")]
    pub language: Option<String>,
    /// Only set if there is no language.
    #[prost(string, optional, tag = "3")]
    pub datatype: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Enumeration)]
#[repr(i32)]
pub enum ActiveGraphKind {
    Unspecified = 0,
    DefaultGraph = 1,
    AllGraphs = 2,
    Union = 3,
    AnyNamedGraph = 4,
}

#[derive(Clone, PartialEq, Message)]
pub struct ActiveGraph {
    #[prost(enumeration = "ActiveGraphKind", tag = "1")]
    pub kind: i32,
    /// Only used for [`ActiveGraphKind::Union`].
    #[prost(message, repeated, tag = "2")]
    pub graphs: Vec<Term>,
}

#[derive(Clone, PartialEq, Message)]
pub struct QuadPattern {
    #[prost(message, optional, tag = "1")]
    pub active_graph: Option<ActiveGraph>,
    #[prost(string, optional, tag = "2")]
    pub graph_variable: Option<String>,
    #[prost(message, optional, tag = "3")]
    pub subject: Option<Term>,
    #[prost(message, optional, tag = "4")]
    pub predicate: Option<Term>,
    #[prost(message, optional, tag = "5")]
    pub object: Option<Term>,
    /// Whether blank nodes only match blank nodes with the same label.
    #[prost(bool, tag = "6")]
    pub blank_nodes_as_filter: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct Path {
    #[prost(oneof = "PathKind", tags = "1, 2, 3, 4, 5, 6, 7, 8")]
    pub kind: Option<PathKind>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum PathKind {
    #[prost(string, tag = "1")]
    NamedNode(String),
    #[prost(message, tag = "2")]
    Reverse(Box<Path>),
    #[prost(message, tag = "3")]
    Sequence(Box<PathPair>),
    #[prost(message, tag = "4")]
    Alternative(Box<PathPair>),
    #[prost(message, tag = "5")]
    ZeroOrMore(Box<Path>),
    #[prost(message, tag = "6")]
    OneOrMore(Box<Path>),
    #[prost(message, tag = "7")]
    ZeroOrOne(Box<Path>),
    #[prost(message, tag = "8")]
    NegatedPropertySet(NamedNodes),
}

#[derive(Clone, PartialEq, Message)]
pub struct PathPair {
    #[prost(message, optional, boxed, tag = "1")]
    pub lhs: Option<Box<Path>>,
    #[prost(message, optional, boxed, tag = "2")]
    pub rhs: Option<Box<Path>>,
}

#[derive(Clone, PartialEq, Message)]
pub struct NamedNodes {
    #[prost(string, repeated, tag = "1")]
    pub iris: Vec<String>,
}

/// The storage encoding. The object id encoding itself is provided by the storage.
#[derive(Clone, PartialEq, Message)]
pub struct StorageEncoding {
    #[prost(oneof = "StorageEncodingKind", tags = "1, 2, 3")]
    pub kind: Option<StorageEncodingKind>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum StorageEncodingKind {
    #[prost(message, tag = "1")]
    PlainTerm(Empty),
    #[prost(message, tag = "2")]
    String(Empty),
    /// The data type of the object ids.
    #[prost(message, tag = "3")]
    ObjectId(ArrowType),
}

/// A list of indices. A separate message allows distinguishing an empty list from no list.
#[derive(Clone, PartialEq, Message)]
pub struct Indices {
    #[prost(uint64, repeated, tag = "1")]
    pub indices: Vec<u64>,
}

/// A list of columns. A separate message allows distinguishing an empty list from no list.
#[derive(Clone, PartialEq, Message)]
pub struct Columns {
    #[prost(message, repeated, tag = "1")]
    pub columns: Vec<Column>,
}

// Logical nodes. The inputs of the nodes are serialized by DataFusion.

#[derive(Clone, PartialEq, Message)]
pub struct LogicalNode {
    #[prost(
        oneof = "LogicalNodeKind",
        tags = "1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12"
    )]
    pub kind: Option<LogicalNodeKind>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum LogicalNodeKind {
    #[prost(message, tag = "1")]
    QuadPattern(QuadPatternNode),
    #[prost(message, tag = "2")]
    Bgp(BgpNode),
    #[prost(message, tag = "3")]
    SparqlJoin(SparqlJoinNode),
    #[prost(message, tag = "4")]
    Minus(Empty),
    #[prost(message, tag = "5")]
    Extend(ExtendNode),
    #[prost(message, tag = "6")]
    Pattern(PatternNode),
    #[prost(message, tag = "7")]
    PropertyPath(PropertyPathNode),
    #[prost(message, tag = "8")]
    KleenePlusClosure(KleenePlusClosureNode),
    /// The data type of the object ids.
    #[prost(message, tag = "9")]
    EncodeAsObjectId(ArrowType),
    #[prost(message, tag = "10")]
    DecodeObjectIds(Columns),
    #[prost(message, tag = "11")]
    ParseRdfFile(ParseRdfFileNode),
    #[prost(message, tag = "12")]
    Operator(OperatorNode),
}

#[derive(Clone, PartialEq, Message)]
pub struct QuadPatternNode {
    #[prost(message, optional, tag = "1")]
    pub storage_encoding: Option<StorageEncoding>,
    #[prost(message, optional, tag = "2")]
    pub pattern: Option<QuadPattern>,
    #[prost(message, optional, tag = "3")]
    pub projection: Option<Indices>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BgpNode {
    #[prost(message, repeated, tag = "1")]
    pub filters: Vec<LogicalExprNode>,
    #[prost(message, optional, tag = "2")]
    pub projection: Option<Columns>,
    #[prost(message, repeated, tag = "3")]
    pub columns_to_decode: Vec<Column>,
}

#[derive(Clone, PartialEq, Message)]
pub struct SparqlJoinNode {
    #[prost(message, optional, tag = "1")]
    pub filter: Option<LogicalExprNode>,
    /// Whether this is a left join. Otherwise, this is an inner join.
    #[prost(bool, tag = "2")]
    pub is_left: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct ExtendNode {
    #[prost(string, tag = "1")]
    pub variable: String,
    #[prost(message, optional, tag = "2")]
    pub expression: Option<LogicalExprNode>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PatternNode {
    #[prost(message, repeated, tag = "1")]
    pub patterns: Vec<OptionalTerm>,
}

#[derive(Clone, PartialEq, Message)]
pub struct OptionalTerm {
    #[prost(message, optional, tag = "1")]
    pub term: Option<Term>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PropertyPathNode {
    #[prost(message, optional, tag = "1")]
    pub encoding: Option<StorageEncoding>,
    #[prost(message, optional, tag = "2")]
    pub active_graph: Option<ActiveGraph>,
    #[prost(string, optional, tag = "3")]
    pub graph_variable: Option<String>,
    #[prost(message, optional, tag = "4")]
    pub subject: Option<Term>,
    #[prost(message, optional, tag = "5")]
    pub path: Option<Path>,
    #[prost(message, optional, tag = "6")]
    pub object: Option<Term>,
}

#[derive(Clone, PartialEq, Message)]
pub struct KleenePlusClosureNode {
    #[prost(bool, tag = "1")]
    pub disallow_cross_graph_paths: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct ParseRdfFileNode {
    #[prost(string, tag = "1")]
    pub url: String,
    #[prost(string, tag = "2")]
    pub media_type: String,
    #[prost(string, optional, tag = "3")]
    pub base_iri: Option<String>,
    #[prost(string, optional, tag = "4")]
    pub blank_node_renamer_seed: Option<String>,
    #[prost(message, optional, tag = "5")]
    pub default_graph: Option<Term>,
    #[prost(bool, tag = "6")]
    pub without_named_graphs: bool,
    #[prost(message, optional, tag = "7")]
    pub schema: Option<DfSchema>,
}

/// An operator of DataFusion that is not retained by DataFusion's serialization.
#[derive(Clone, PartialEq, Message)]
pub struct OperatorNode {
    #[prost(oneof = "OperatorKind", tags = "1, 2, 3, 4, 5, 6, 7")]
    pub kind: Option<OperatorKind>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum OperatorKind {
    #[prost(message, tag = "1")]
    EmptyRelation(EmptyRelation),
    #[prost(message, tag = "2")]
    Values(Values),
    #[prost(message, tag = "3")]
    Projection(Projection),
    #[prost(message, tag = "4")]
    Filter(LogicalExprNode),
    #[prost(message, tag = "5")]
    Sort(Sort),
    /// The schema of the union.
    #[prost(message, tag = "6")]
    Union(DfSchema),
    /// The limit without a fetch.
    #[prost(message, tag = "7")]
    Offset(Offset),
}

#[derive(Clone, PartialEq, Message)]
pub struct EmptyRelation {
    #[prost(message, optional, tag = "1")]
    pub schema: Option<DfSchema>,
    #[prost(bool, tag = "2")]
    pub produce_one_row: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct Projection {
    #[prost(message, optional, tag = "1")]
    pub schema: Option<DfSchema>,
    #[prost(message, repeated, tag = "2")]
    pub exprs: Vec<LogicalExprNode>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Sort {
    #[prost(message, repeated, tag = "1")]
    pub exprs: Vec<SortExprNode>,
    #[prost(uint64, optional, tag = "2")]
    pub fetch: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Offset {
    #[prost(message, optional, tag = "1")]
    pub skip: Option<LogicalExprNode>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Values {
    #[prost(message, optional, tag = "1")]
    pub schema: Option<DfSchema>,
    #[prost(message, repeated, tag = "2")]
    pub rows: Vec<Exprs>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Exprs {
    #[prost(message, repeated, tag = "1")]
    pub exprs: Vec<LogicalExprNode>,
}

// Functions

/// The payload of a function that is not resolved by DataFusion.
#[derive(Clone, PartialEq, Message)]
pub struct Function {
    #[prost(oneof = "FunctionKind", tags = "1, 2, 3, 4")]
    pub kind: Option<FunctionKind>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum FunctionKind {
    /// A function in RDF Fusion's function registry.
    #[prost(message, tag = "1")]
    Registered(Empty),
    /// The `ENCODE_OID` placeholder with the given data type.
    #[prost(message, tag = "2")]
    EncodeObjectIdConstant(ArrowType),
    /// `GROUP_CONCAT` with the given separator.
    #[prost(string, tag = "3")]
    GroupConcat(String),
    /// A placeholder for an expression that is not supported by DataFusion.
    #[prost(message, tag = "4")]
    UnsupportedExpr(UnsupportedExpr),
}

#[derive(Clone, PartialEq, Message)]
pub struct UnsupportedExpr {
    /// The field of the result.
    #[prost(message, optional, tag = "1")]
    pub field: Option<Field>,
    /// An encoded [`SubqueryExpr`]. It is only decoded once a task context is available.
    #[prost(bytes = "vec", tag = "2")]
    pub expr: Vec<u8>,
}

/// An expression that is not supported by DataFusion.
#[derive(Clone, PartialEq, Message)]
pub struct SubqueryExpr {
    #[prost(oneof = "SubqueryExprKind", tags = "1, 2, 3")]
    pub kind: Option<SubqueryExprKind>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum SubqueryExprKind {
    #[prost(message, tag = "1")]
    Exists(Exists),
    #[prost(message, tag = "2")]
    InSubquery(InSubquery),
    #[prost(message, tag = "3")]
    OuterReferenceColumn(OuterReferenceColumn),
}

#[derive(Clone, PartialEq, Message)]
pub struct Subquery {
    #[prost(message, optional, tag = "1")]
    pub plan: Option<LogicalPlanNode>,
    #[prost(message, repeated, tag = "2")]
    pub outer_ref_columns: Vec<LogicalExprNode>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Exists {
    #[prost(message, optional, tag = "1")]
    pub subquery: Option<Subquery>,
    #[prost(bool, tag = "2")]
    pub negated: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct InSubquery {
    #[prost(message, optional, tag = "1")]
    pub expr: Option<LogicalExprNode>,
    #[prost(message, optional, tag = "2")]
    pub subquery: Option<Subquery>,
    #[prost(bool, tag = "3")]
    pub negated: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct OuterReferenceColumn {
    #[prost(message, optional, tag = "1")]
    pub field: Option<Field>,
    #[prost(message, optional, tag = "2")]
    pub column: Option<Column>,
}

// Physical operators. The inputs of the operators are serialized by DataFusion.

#[derive(Clone, PartialEq, Message)]
pub struct PhysicalNode {
    #[prost(oneof = "PhysicalNodeKind", tags = "1, 2, 3, 4, 5, 6")]
    pub kind: Option<PhysicalNodeKind>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum PhysicalNodeKind {
    #[prost(message, tag = "1")]
    DecodeObjectIds(DecodeObjectIdsExec),
    #[prost(message, tag = "2")]
    KleenePlusClosure(KleenePlusClosureExec),
    #[prost(message, tag = "3")]
    SortedDistinct(SortedDistinctExec),
    #[prost(message, tag = "4")]
    MaterializedQuadPattern(MaterializedQuadPatternExec),
    #[prost(message, tag = "5")]
    MemoryQuadScan(MemoryQuadScanExec),
    #[prost(message, tag = "6")]
    ParquetQuadScan(ParquetQuadScanExec),
}

#[derive(Clone, PartialEq, Message)]
pub struct DecodeObjectIdsExec {
    #[prost(message, repeated, tag = "1")]
    pub projections: Vec<ObjectIdProjection>,
    #[prost(string, tag = "2")]
    pub udf_name: String,
    #[prost(bytes = "vec", tag = "3")]
    pub udf_payload: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ObjectIdProjection {
    #[prost(string, tag = "1")]
    pub source_column: String,
    #[prost(string, tag = "2")]
    pub target_column: String,
    #[prost(bool, tag = "3")]
    pub decode: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct KleenePlusClosureExec {
    #[prost(bool, tag = "1")]
    pub allow_cross_graph_paths: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct SortedDistinctExec {
    #[prost(message, repeated, tag = "1")]
    pub sort_exprs: Vec<SortRequirement>,
}

#[derive(Clone, PartialEq, Message)]
pub struct SortRequirement {
    #[prost(message, optional, tag = "1")]
    pub expr: Option<PhysicalExprNode>,
    #[prost(message, optional, tag = "2")]
    pub options: Option<SortOptions>,
}

#[derive(Clone, PartialEq, Message)]
pub struct SortOptions {
    #[prost(bool, tag = "1")]
    pub descending: bool,
    #[prost(bool, tag = "2")]
    pub nulls_first: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct MaterializedQuadPatternExec {
    #[prost(message, optional, boxed, tag = "1")]
    pub source: Option<Box<PhysicalPlanNode>>,
    /// The results as an Arrow IPC stream.
    #[prost(bytes = "vec", optional, tag = "2")]
    pub batch: Option<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
pub struct MemoryQuadScanExec {
    #[prost(message, optional, tag = "1")]
    pub pattern: Option<QuadPattern>,
    #[prost(message, repeated, tag = "2")]
    pub columns: Vec<QuadColumn>,
    #[prost(uint64, tag = "3")]
    pub batch_size: u64,
    #[prost(message, repeated, tag = "4")]
    pub dynamic_filters: Vec<PhysicalExprNode>,
}

#[derive(Clone, PartialEq, Message)]
pub struct QuadColumn {
    /// The index of the component in the order graph, subject, predicate, object.
    #[prost(uint32, tag = "1")]
    pub component: u32,
    #[prost(string, tag = "2")]
    pub name: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ParquetQuadScanExec {
    #[prost(message, optional, tag = "1")]
    pub pattern: Option<QuadPattern>,
    /// The inner scan as serialized by DataFusion.
    #[prost(message, optional, boxed, tag = "2")]
    pub scan: Option<Box<PhysicalPlanNode>>,
    /// The result of the eager pruning for each file, in the order of the file groups of the scan.
    /// DataFusion does not serialize it.
    #[prost(message, repeated, tag = "3")]
    pub pruned_files: Vec<PrunedFile>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PrunedFile {
    #[prost(message, optional, tag = "1")]
    pub access_plan: Option<AccessPlan>,
    #[prost(message, optional, tag = "2")]
    pub row_group_rows: Option<Indices>,
}

#[derive(Clone, PartialEq, Message)]
pub struct AccessPlan {
    #[prost(message, repeated, tag = "1")]
    pub row_groups: Vec<RowGroupAccess>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RowGroupAccess {
    #[prost(oneof = "RowGroupAccessKind", tags = "1, 2, 3")]
    pub kind: Option<RowGroupAccessKind>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum RowGroupAccessKind {
    #[prost(message, tag = "1")]
    Skip(Empty),
    #[prost(message, tag = "2")]
    Scan(Empty),
    /// The lengths of alternating runs of skipped and selected rows, starting with skipped rows.
    #[prost(message, tag = "3")]
    Selection(Indices),
}

/// A physical expression. The children are serialized by DataFusion.
#[derive(Clone, PartialEq, Message)]
pub struct PhysicalExpr {
    #[prost(oneof = "PhysicalExprKind", tags = "1, 2")]
    pub kind: Option<PhysicalExprKind>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum PhysicalExprKind {
    #[prost(message, tag = "1")]
    PrunedPredicate(Empty),
    /// A cast to the type, nullability, and metadata of the given field.
    #[prost(message, tag = "2")]
    CastToField(Field),
}
