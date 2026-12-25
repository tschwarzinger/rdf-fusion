//! Tests for operators and errors that are not covered by the W3C SPARQL tests.
//!
//! The test suite (`rdf-fusion-testsuite`) checks the round trip of all plans of the W3C SPARQL
//! tests.

use datafusion::arrow::array::{RecordBatch, new_null_array};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::Schema;
use datafusion::logical_expr::{
    Extension, LogicalPlan, LogicalPlanBuilder, UserDefinedLogicalNode,
};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexRequirement, PhysicalSortRequirement};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use rdf_fusion_common::{
    BlankNode, DFResult, GraphName, NamedNode, RdfFormat, RdfInputSource, Variable,
};
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_encoding::object_id::ObjectIdDataType;
use rdf_fusion_execution::{RdfFusionContext, RdfFusionContextBuilder};
use rdf_fusion_logical::encoding::object_id::EncodeAsObjectIdNode;
use rdf_fusion_logical::patterns::PatternNode;
use rdf_fusion_physical::distinct::SortedDistinctExec;
use rdf_fusion_physical::quad_pattern::MaterializedQuadPatternExec;
use rdf_fusion_proto::{
    RdfFusionLogicalCodec, RdfFusionPhysicalCodec, logical_plan_from_bytes,
    logical_plan_to_bytes, physical_plan_from_bytes, physical_plan_to_bytes,
};
use rdf_fusion_storage::rdf_files::{ParseRdfFileNode, RdfFileScanOptions};
use std::sync::Arc;
use url::Url;

fn context() -> RdfFusionContext {
    RdfFusionContextBuilder::new().in_memory().build().unwrap()
}

fn extension(node: impl UserDefinedLogicalNode + 'static) -> LogicalPlan {
    LogicalPlan::Extension(Extension {
        node: Arc::new(node),
    })
}

fn parse_file(options: RdfFileScanOptions) -> LogicalPlan {
    let url = Url::parse("file:///data/file.nt").unwrap();
    extension(ParseRdfFileNode::new(
        RdfInputSource::from_url(url),
        options,
        QuadStorageEncoding::String.quad_schema(),
    ))
}

fn round_trip(plan: &LogicalPlan) -> DFResult<LogicalPlan> {
    let context = context();
    let codec = RdfFusionLogicalCodec::new(context.create_view());
    let bytes = logical_plan_to_bytes(plan, &codec)?;
    logical_plan_from_bytes(&bytes, &context.session_context().task_ctx(), &codec)
}

fn assert_round_trip(plan: &LogicalPlan) {
    let decoded = round_trip(plan).unwrap();
    assert_eq!(&decoded, plan);
    assert_eq!(decoded.schema(), plan.schema());
}

#[test]
fn parse_rdf_file() {
    let formats = [
        RdfFormat::N3,
        RdfFormat::NQuads,
        RdfFormat::NTriples,
        RdfFormat::RdfXml,
        RdfFormat::TriG,
        RdfFormat::Turtle,
    ];
    for format in formats {
        assert_round_trip(&parse_file(RdfFileScanOptions::with_format(format)));
    }

    let graph = NamedNode::new_unchecked("http://example.com/g");
    let options = RdfFileScanOptions::with_format(RdfFormat::Turtle)
        .with_base_iri("http://example.com/")
        .unwrap()
        .with_rename_blank_nodes(true)
        .without_named_graphs(true);
    for graph in [GraphName::DefaultGraph, graph.into()] {
        assert_round_trip(&parse_file(options.clone().with_default_graph(graph)));
    }
}

#[test]
fn pattern() {
    let input = parse_file(RdfFileScanOptions::with_format(RdfFormat::NTriples));
    let patterns = vec![
        None,
        Some(Variable::new_unchecked("s").into()),
        Some(NamedNode::new_unchecked("http://example.com/p").into()),
        Some(BlankNode::new_unchecked("o").into()),
    ];
    assert_round_trip(&extension(PatternNode::try_new(input, patterns).unwrap()));
}

#[test]
fn encode_as_object_id() {
    let types = [
        ObjectIdDataType::Int32,
        ObjectIdDataType::Int64,
        ObjectIdDataType::FixedSizeBinary(16),
    ];
    for object_id_type in types {
        let input = parse_file(RdfFileScanOptions::with_format(RdfFormat::NTriples));
        let node = EncodeAsObjectIdNode::try_new(input, object_id_type).unwrap();
        assert_round_trip(&extension(node));
    }
}

/// Creates a plan with `depth` nested operators.
fn nested_plan(depth: usize) -> LogicalPlan {
    let mut plan = parse_file(RdfFileScanOptions::with_format(RdfFormat::NTriples));
    for idx in 0..depth {
        plan = LogicalPlanBuilder::from(plan)
            .alias(format!("alias{idx}"))
            .unwrap()
            .build()
            .unwrap();
    }
    plan
}

/// The threads of tests have the same stack size as the workers of Tokio (2 MiB).
#[test]
fn nested_plans_do_not_overflow_the_stack() {
    assert_round_trip(&nested_plan(40));

    let err = round_trip(&nested_plan(200)).unwrap_err().to_string();
    assert!(err.contains("recursion limit"), "{err}");
}

#[test]
fn rdf_streams_are_rejected() {
    let plan = extension(ParseRdfFileNode::new(
        RdfInputSource::from_stream(&b""[..]),
        RdfFileScanOptions::with_format(RdfFormat::NTriples),
        QuadStorageEncoding::String.quad_schema(),
    ));
    let err = round_trip(&plan).unwrap_err().to_string();
    assert!(err.contains("RDF stream is not supported"), "{err}");
}

#[test]
fn invalid_bytes_are_rejected() {
    let context = context();
    let task_ctx = context.session_context().task_ctx();
    let logical = RdfFusionLogicalCodec::new(context.create_view());
    assert!(logical_plan_from_bytes(b"invalid", &task_ctx, &logical).is_err());
    let physical = RdfFusionPhysicalCodec::new(context.create_view());
    assert!(physical_plan_from_bytes(b"invalid", &task_ctx, &physical).is_err());
}

async fn scan_plan(context: &RdfFusionContext) -> Arc<dyn ExecutionPlan> {
    context
        .quads_for_pattern(None, None, None, None, None)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap()
}

/// Returns the decoded plan.
async fn assert_physical_round_trip(
    context: &RdfFusionContext,
    plan: Arc<dyn ExecutionPlan>,
) -> Arc<dyn ExecutionPlan> {
    let codec = RdfFusionPhysicalCodec::new(context.create_view())
        .with_snapshot(context.storage().snapshot().await.unwrap());
    let bytes = physical_plan_to_bytes(Arc::clone(&plan), &codec).unwrap();
    let task_ctx = context.session_context().task_ctx();
    let decoded = physical_plan_from_bytes(&bytes, &task_ctx, &codec).unwrap();
    assert_eq!(decoded.schema(), plan.schema());
    assert_eq!(
        displayable(decoded.as_ref()).indent(true).to_string(),
        displayable(plan.as_ref()).indent(true).to_string()
    );
    decoded
}

#[tokio::test]
async fn memory_scan_requires_snapshot() {
    let context = context();
    let plan = scan_plan(&context).await;
    assert_physical_round_trip(&context, Arc::clone(&plan)).await;

    let codec = RdfFusionPhysicalCodec::new(context.create_view());
    let bytes = physical_plan_to_bytes(plan, &codec).unwrap();
    let task_ctx = context.session_context().task_ctx();
    let err = physical_plan_from_bytes(&bytes, &task_ctx, &codec)
        .unwrap_err()
        .to_string();
    assert!(err.contains("requires a snapshot"), "{err}");
}

#[tokio::test]
async fn sorted_distinct() {
    let context = context();
    let scan = scan_plan(&context).await;
    let all_options = [
        None,
        Some(SortOptions::new(false, false)),
        Some(SortOptions::new(true, true)),
    ];
    let requirements = all_options.into_iter().enumerate().map(|(idx, options)| {
        let schema = scan.schema();
        let column = Column::new(schema.field(idx).name(), idx);
        PhysicalSortRequirement::new(Arc::new(column), options)
    });
    let requirements = LexRequirement::new(requirements).unwrap();

    let plan = SortedDistinctExec::new(scan, requirements.clone());
    let decoded = assert_physical_round_trip(&context, Arc::new(plan)).await;
    let decoded = decoded.downcast_ref::<SortedDistinctExec>().unwrap();
    assert_eq!(decoded.sort_exprs(), &requirements);
}

#[tokio::test]
async fn materialized_quad_pattern() {
    let context = context();
    let scan = scan_plan(&context).await;
    let fields = scan
        .schema()
        .fields()
        .iter()
        .map(|field| Arc::new(field.as_ref().clone().with_nullable(true)))
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let columns = schema
        .fields()
        .iter()
        .map(|field| new_null_array(field.data_type(), 2))
        .collect();
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();

    for batch in [None, Some(batch)] {
        let plan = MaterializedQuadPatternExec::try_from_batch(
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
            batch.clone(),
        )
        .unwrap();
        let decoded = assert_physical_round_trip(&context, Arc::new(plan)).await;
        let decoded = decoded
            .downcast_ref::<MaterializedQuadPatternExec>()
            .unwrap();
        assert_eq!(decoded.batch(), batch.as_ref());
    }
}
