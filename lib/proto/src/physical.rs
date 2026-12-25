use crate::convert::{
    decode_message, indices_from_proto, indices_to_proto, quad_pattern_from_proto,
    quad_pattern_to_proto, required, to_usize,
};
use crate::functions::{decode_udaf, decode_udf, encode_udaf, encode_udf};
use crate::models as pb;
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{not_impl_err, plan_datafusion_err, plan_err};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{AggregateUDF, ScalarUDF};
use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use datafusion::physical_expr::expressions::{CastExpr, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::{LexRequirement, PhysicalSortRequirement};
use datafusion::physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx;
use datafusion::physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
};
use prost::Message;
use rdf_fusion_common::{DFResult, QuadComponent};
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_extensions::storage::QuadStorageSnapshot;
use rdf_fusion_physical::distinct::SortedDistinctExec;
use rdf_fusion_physical::object_id::exec::{
    DecodeObjectIdsExec, ObjectIdDecodingExecProjection,
};
use rdf_fusion_physical::paths::KleenePlusClosureExec;
use rdf_fusion_physical::quad_pattern::MaterializedQuadPatternExec;
use rdf_fusion_storage::memory::{MemoryQuadScanExec, MemoryQuadStorageSnapshot};
use rdf_fusion_storage_parquet::{
    ParquetQuadScanExec, PrunedPredicateExpr, RowGroupRows,
};
use std::any::Any;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

/// Serializes the physical operators, expressions, and functions of RDF Fusion.
///
/// See the [crate documentation](crate) for details.
#[derive(Clone)]
pub struct RdfFusionPhysicalCodec {
    context: RdfFusionContextView,
    snapshot: Option<Arc<dyn QuadStorageSnapshot>>,
}

impl Debug for RdfFusionPhysicalCodec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RdfFusionPhysicalCodec")
            .field("context", &self.context)
            .field("has_snapshot", &self.snapshot.is_some())
            .finish()
    }
}

impl RdfFusionPhysicalCodec {
    /// Creates a new [`RdfFusionPhysicalCodec`] that resolves the functions of plans in the given
    /// `context`.
    pub fn new(context: RdfFusionContextView) -> Self {
        Self {
            context,
            snapshot: None,
        }
    }

    /// Sets the snapshot from which deserialized scans of the in-memory storage read.
    ///
    /// The snapshot is only required for deserializing plans that scan the in-memory storage. The
    /// caller must ensure that it has the contents that the plan is supposed to read.
    pub fn with_snapshot(mut self, snapshot: Arc<dyn QuadStorageSnapshot>) -> Self {
        self.snapshot = Some(snapshot);
        self
    }

    fn plan_to_proto(
        &self,
        plan: &dyn ExecutionPlan,
        converter: &dyn PhysicalProtoConverterExtension,
    ) -> DFResult<pb::PhysicalNodeKind> {
        Ok(
            if let Some(plan) = plan.downcast_ref::<DecodeObjectIdsExec>() {
                let mut udf_payload = Vec::new();
                encode_udf(&self.context, plan.decoding_udf(), &mut udf_payload)?;
                pb::PhysicalNodeKind::DecodeObjectIds(pb::DecodeObjectIdsExec {
                    projections: plan
                        .projections()
                        .iter()
                        .map(object_id_projection_to_proto)
                        .collect(),
                    udf_name: plan.decoding_udf().name().to_owned(),
                    udf_payload,
                })
            } else if let Some(plan) = plan.downcast_ref::<KleenePlusClosureExec>() {
                pb::PhysicalNodeKind::KleenePlusClosure(pb::KleenePlusClosureExec {
                    allow_cross_graph_paths: plan.allow_cross_graph_paths(),
                })
            } else if let Some(plan) = plan.downcast_ref::<SortedDistinctExec>() {
                let sort_exprs = plan
                    .sort_exprs()
                    .iter()
                    .map(|requirement| {
                        Ok(pb::SortRequirement {
                            expr: Some(
                                converter
                                    .physical_expr_to_proto(&requirement.expr, self)?,
                            ),
                            options: requirement.options.map(|options| pb::SortOptions {
                                descending: options.descending,
                                nulls_first: options.nulls_first,
                            }),
                        })
                    })
                    .collect::<DFResult<_>>()?;
                pb::PhysicalNodeKind::SortedDistinct(pb::SortedDistinctExec {
                    sort_exprs,
                })
            } else if let Some(plan) = plan.downcast_ref::<MaterializedQuadPatternExec>()
            {
                pb::PhysicalNodeKind::MaterializedQuadPattern(
                    pb::MaterializedQuadPatternExec {
                        source: Some(Box::new(
                            converter.execution_plan_to_proto(plan.source(), self)?,
                        )),
                        batch: plan.batch().map(batch_to_ipc).transpose()?,
                    },
                )
            } else if let Some(plan) = plan.downcast_ref::<MemoryQuadScanExec>() {
                pb::PhysicalNodeKind::MemoryQuadScan(pb::MemoryQuadScanExec {
                    pattern: Some(quad_pattern_to_proto(plan.pattern())),
                    columns: plan
                        .columns()
                        .iter()
                        .map(|(component, name)| pb::QuadColumn {
                            component: component.gspo_quad_table() as u32,
                            name: name.clone(),
                        })
                        .collect(),
                    batch_size: plan.batch_size() as u64,
                    dynamic_filters: plan
                        .dynamic_filters()
                        .into_iter()
                        .map(|filter| {
                            let filter = filter as Arc<dyn PhysicalExpr>;
                            converter.physical_expr_to_proto(&filter, self)
                        })
                        .collect::<DFResult<_>>()?,
                })
            } else if let Some(plan) = plan.downcast_ref::<ParquetQuadScanExec>() {
                let scan = Arc::clone(plan.inner_scan()) as Arc<dyn ExecutionPlan>;
                pb::PhysicalNodeKind::ParquetQuadScan(pb::ParquetQuadScanExec {
                    pattern: Some(quad_pattern_to_proto(plan.quad_pattern())),
                    scan: Some(Box::new(converter.execution_plan_to_proto(&scan, self)?)),
                    pruned_files: file_scan_config(plan.inner_scan())?
                        .file_groups
                        .iter()
                        .flat_map(FileGroup::iter)
                        .map(pruned_file_to_proto)
                        .collect(),
                })
            } else {
                return not_impl_err!(
                    "Serializing the operator {} is not supported",
                    plan.name()
                );
            },
        )
    }

    fn plan_from_proto(
        &self,
        plan: pb::PhysicalNodeKind,
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        converter: &dyn PhysicalProtoConverterExtension,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let decode_ctx = PhysicalPlanDecodeContext::new(ctx, self);
        Ok(match plan {
            pb::PhysicalNodeKind::DecodeObjectIds(proto) => {
                Arc::new(DecodeObjectIdsExec::try_new(
                    single_input(inputs)?,
                    proto
                        .projections
                        .into_iter()
                        .map(object_id_projection_from_proto)
                        .collect(),
                    decode_udf(&self.context, &proto.udf_name, &proto.udf_payload)?,
                )?)
            }
            pb::PhysicalNodeKind::KleenePlusClosure(proto) => {
                Arc::new(KleenePlusClosureExec::try_new(
                    single_input(inputs)?,
                    proto.allow_cross_graph_paths,
                )?)
            }
            pb::PhysicalNodeKind::SortedDistinct(proto) => {
                let input = single_input(inputs)?;
                let schema = input.schema();
                let sort_exprs = proto
                    .sort_exprs
                    .into_iter()
                    .map(|proto| {
                        let expr = required(proto.expr, "SortRequirement.expr")?;
                        Ok(PhysicalSortRequirement::new(
                            converter.proto_to_physical_expr(
                                &expr,
                                &schema,
                                &decode_ctx,
                            )?,
                            proto.options.map(|options| SortOptions {
                                descending: options.descending,
                                nulls_first: options.nulls_first,
                            }),
                        ))
                    })
                    .collect::<DFResult<Vec<_>>>()?;
                let sort_exprs = LexRequirement::new(sort_exprs).ok_or_else(|| {
                    plan_datafusion_err!("SortedDistinctExec requires an ordering")
                })?;
                Arc::new(SortedDistinctExec::new(input, sort_exprs))
            }
            pb::PhysicalNodeKind::MaterializedQuadPattern(proto) => {
                no_input(inputs)?;
                let source = required(proto.source, "MaterializedQuadPattern.source")?;
                let source = converter.proto_to_execution_plan(&source, &decode_ctx)?;
                let batch = proto.batch.as_deref().map(batch_from_ipc).transpose()?;
                Arc::new(MaterializedQuadPatternExec::try_from_batch(source, batch)?)
            }
            pb::PhysicalNodeKind::MemoryQuadScan(proto) => {
                no_input(inputs)?;
                self.memory_quad_scan_from_proto(proto, &decode_ctx, converter)?
            }
            pb::PhysicalNodeKind::ParquetQuadScan(proto) => {
                no_input(inputs)?;
                let pattern = required(proto.pattern, "ParquetQuadScanExec.pattern")?;
                let scan = required(proto.scan, "ParquetQuadScanExec.scan")?;
                let scan = converter.proto_to_execution_plan(&scan, &decode_ctx)?;
                let Some(scan) = scan.downcast_ref::<DataSourceExec>() else {
                    return plan_err!("ParquetQuadScanExec requires a DataSourceExec");
                };
                Arc::new(ParquetQuadScanExec::from_planned_scan(
                    quad_pattern_from_proto(pattern)?,
                    attach_pruned_files(scan, proto.pruned_files)?,
                ))
            }
        })
    }

    fn memory_quad_scan_from_proto(
        &self,
        proto: pb::MemoryQuadScanExec,
        decode_ctx: &PhysicalPlanDecodeContext<'_>,
        converter: &dyn PhysicalProtoConverterExtension,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let snapshot = self
            .snapshot
            .as_ref()
            .and_then(|snapshot| {
                (snapshot.as_ref() as &dyn Any)
                    .downcast_ref::<MemoryQuadStorageSnapshot>()
            })
            .ok_or_else(|| {
                plan_datafusion_err!(
                    "Deserializing a scan of the in-memory storage requires a snapshot of the storage (see RdfFusionPhysicalCodec::with_snapshot)"
                )
            })?;

        let components = QuadComponent::all();
        let columns = proto
            .columns
            .into_iter()
            .map(|column| match components.get(column.component as usize) {
                Some(component) => Ok((*component, column.name)),
                None => plan_err!("Invalid quad component {}", column.component),
            })
            .collect::<DFResult<_>>()?;
        let scan = MemoryQuadScanExec::new(
            snapshot.clone(),
            quad_pattern_from_proto(required(
                proto.pattern,
                "MemoryQuadScanExec.pattern",
            )?)?,
            columns,
            to_usize(proto.batch_size)?,
        );

        let schema: Arc<Schema> = scan.schema();
        let dynamic_filters = proto
            .dynamic_filters
            .iter()
            .map(|filter| {
                let filter =
                    converter.proto_to_physical_expr(filter, &schema, decode_ctx)?;
                Arc::downcast::<DynamicFilterPhysicalExpr>(filter).map_err(|_| {
                    plan_datafusion_err!("MemoryQuadScanExec requires dynamic filters")
                })
            })
            .collect::<DFResult<_>>()?;
        Ok(Arc::new(scan.with_dynamic_filters(dynamic_filters)))
    }
}

impl PhysicalExtensionCodec for RdfFusionPhysicalCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let proto = decode_message::<pb::PhysicalNode>(buf)?;
        let kind = required(proto.kind, "PhysicalNode.kind")?;
        self.plan_from_proto(kind, inputs, ctx, proto_converter)
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> DFResult<()> {
        let kind = self.plan_to_proto(node.as_ref(), proto_converter)?;
        buf.extend(pb::PhysicalNode { kind: Some(kind) }.encode_to_vec());
        Ok(())
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> DFResult<Arc<ScalarUDF>> {
        decode_udf(&self.context, name, buf)
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> DFResult<()> {
        encode_udf(&self.context, node, buf)
    }

    fn try_decode_expr(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn PhysicalExpr>],
        _ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> DFResult<Arc<dyn PhysicalExpr>> {
        let proto = decode_message::<pb::PhysicalExpr>(buf)?;
        match required(proto.kind, "PhysicalExpr.kind")? {
            pb::PhysicalExprKind::PrunedPredicate(_) => match inputs {
                [inner] => Ok(Arc::new(PrunedPredicateExpr::new(Arc::clone(inner)))),
                _ => plan_err!("PrunedPredicateExpr requires exactly one child"),
            },
            // Encoded by the RdfFusionProtoConverter
            pb::PhysicalExprKind::CastToField(field) => match inputs {
                [inner] => Ok(Arc::new(CastExpr::new_with_target_field(
                    Arc::clone(inner),
                    Arc::new(Field::try_from(&field)?),
                    None,
                ))),
                _ => plan_err!("CastExpr requires exactly one child"),
            },
        }
    }

    fn try_encode_expr(
        &self,
        node: &Arc<dyn PhysicalExpr>,
        buf: &mut Vec<u8>,
        _ctx: &PhysicalExprEncodeCtx<'_>,
    ) -> DFResult<()> {
        if !node.is::<PrunedPredicateExpr>() {
            return not_impl_err!("Serializing the expression {node} is not supported");
        }
        let kind = pb::PhysicalExprKind::PrunedPredicate(pb::Empty {});
        buf.extend(pb::PhysicalExpr { kind: Some(kind) }.encode_to_vec());
        Ok(())
    }

    fn try_decode_udaf(&self, name: &str, buf: &[u8]) -> DFResult<Arc<AggregateUDF>> {
        decode_udaf(&self.context, name, buf)
    }

    fn try_encode_udaf(&self, node: &AggregateUDF, buf: &mut Vec<u8>) -> DFResult<()> {
        encode_udaf(&self.context, node, buf)
    }
}

fn no_input(inputs: &[Arc<dyn ExecutionPlan>]) -> DFResult<()> {
    match inputs {
        [] => Ok(()),
        _ => plan_err!("Expected no input but got {}", inputs.len()),
    }
}

fn single_input(inputs: &[Arc<dyn ExecutionPlan>]) -> DFResult<Arc<dyn ExecutionPlan>> {
    match inputs {
        [input] => Ok(Arc::clone(input)),
        _ => plan_err!("Expected 1 input but got {}", inputs.len()),
    }
}

fn object_id_projection_to_proto(
    projection: &ObjectIdDecodingExecProjection,
) -> pb::ObjectIdProjection {
    let (source_column, target_column, decode) = match projection {
        ObjectIdDecodingExecProjection::Column {
            source_column,
            target_column,
        } => (source_column, target_column, false),
        ObjectIdDecodingExecProjection::Decode {
            source_column,
            target_column,
        } => (source_column, target_column, true),
    };
    pb::ObjectIdProjection {
        source_column: source_column.clone(),
        target_column: target_column.clone(),
        decode,
    }
}

fn object_id_projection_from_proto(
    projection: pb::ObjectIdProjection,
) -> ObjectIdDecodingExecProjection {
    let pb::ObjectIdProjection {
        source_column,
        target_column,
        decode,
    } = projection;
    match decode {
        true => ObjectIdDecodingExecProjection::Decode {
            source_column,
            target_column,
        },
        false => ObjectIdDecodingExecProjection::Column {
            source_column,
            target_column,
        },
    }
}

fn batch_to_ipc(batch: &RecordBatch) -> DFResult<Vec<u8>> {
    let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema())?;
    writer.write(batch)?;
    Ok(writer.into_inner()?)
}

fn batch_from_ipc(bytes: &[u8]) -> DFResult<RecordBatch> {
    let mut reader = StreamReader::try_new(bytes, None)?;
    match reader.next() {
        Some(batch) => Ok(batch?),
        None => plan_err!("Missing batch of a MaterializedQuadPatternExec"),
    }
}

fn file_scan_config(scan: &DataSourceExec) -> DFResult<&FileScanConfig> {
    scan.data_source()
        .downcast_ref::<FileScanConfig>()
        .ok_or_else(|| plan_datafusion_err!("Expected a scan of files"))
}

fn pruned_file_to_proto(file: &PartitionedFile) -> pb::PrunedFile {
    pb::PrunedFile {
        access_plan: file
            .extension::<ParquetAccessPlan>()
            .map(|plan| pb::AccessPlan {
                row_groups: plan.inner().iter().map(row_group_access_to_proto).collect(),
            }),
        row_group_rows: file
            .extension::<RowGroupRows>()
            .map(|RowGroupRows(rows)| indices_to_proto(rows)),
    }
}

/// Attaches the results of eager pruning to the files of the `scan`.
///
/// This is required for correctness, as conjuncts that have been proven by eager pruning are not
/// part of the predicate of the `scan`.
fn attach_pruned_files(
    scan: &DataSourceExec,
    pruned_files: Vec<pb::PrunedFile>,
) -> DFResult<Arc<DataSourceExec>> {
    let config = file_scan_config(scan)?;
    let num_files = config.file_groups.iter().map(FileGroup::len).sum::<usize>();
    if num_files != pruned_files.len() {
        return plan_err!(
            "Expected the pruning results of {num_files} files but got {}",
            pruned_files.len()
        );
    }

    let mut pruned_files = pruned_files.into_iter();
    let file_groups = config
        .file_groups
        .iter()
        .map(|group| {
            let files = group
                .iter()
                .zip(pruned_files.by_ref().take(group.len()))
                .map(|(file, pruned)| attach_pruned_file(file.clone(), pruned))
                .collect::<DFResult<_>>()?;
            Ok(FileGroup::new(files))
        })
        .collect::<DFResult<Vec<_>>>()?;
    let config = FileScanConfigBuilder::from(config.clone())
        .with_file_groups(file_groups)
        .build();
    Ok(DataSourceExec::from_data_source(config))
}

fn attach_pruned_file(
    mut file: PartitionedFile,
    pruned: pb::PrunedFile,
) -> DFResult<PartitionedFile> {
    if let Some(plan) = pruned.access_plan {
        let row_groups = plan
            .row_groups
            .into_iter()
            .map(row_group_access_from_proto)
            .collect::<DFResult<_>>()?;
        file = file.with_extension(ParquetAccessPlan::new(row_groups));
    }
    if let Some(rows) = pruned.row_group_rows {
        file = file.with_extension(RowGroupRows(indices_from_proto(rows)?));
    }
    Ok(file)
}

fn row_group_access_to_proto(access: &RowGroupAccess) -> pb::RowGroupAccess {
    let kind = match access {
        RowGroupAccess::Skip => pb::RowGroupAccessKind::Skip(pb::Empty {}),
        RowGroupAccess::Scan => pb::RowGroupAccessKind::Scan(pb::Empty {}),
        RowGroupAccess::Selection(selection) => {
            let mut runs: Vec<u64> = Vec::new();
            for selector in selection.iter() {
                // Skipped runs have an even index.
                if runs.len().is_multiple_of(2) != selector.skip {
                    runs.push(0);
                }
                runs.push(selector.row_count as u64);
            }
            pb::RowGroupAccessKind::Selection(pb::Indices { indices: runs })
        }
    };
    pb::RowGroupAccess { kind: Some(kind) }
}

fn row_group_access_from_proto(access: pb::RowGroupAccess) -> DFResult<RowGroupAccess> {
    Ok(match required(access.kind, "RowGroupAccess.kind")? {
        pb::RowGroupAccessKind::Skip(_) => RowGroupAccess::Skip,
        pb::RowGroupAccessKind::Scan(_) => RowGroupAccess::Scan,
        pb::RowGroupAccessKind::Selection(runs) => {
            let selectors = indices_from_proto(runs)?
                .into_iter()
                .enumerate()
                .map(|(idx, row_count)| match idx.is_multiple_of(2) {
                    true => RowSelector::skip(row_count),
                    false => RowSelector::select(row_count),
                })
                .collect::<Vec<_>>();
            RowGroupAccess::Selection(RowSelection::from(selectors))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_group_accesses_round_trip() {
        let selections = [
            vec![RowSelector::skip(3), RowSelector::select(2)],
            vec![RowSelector::select(2), RowSelector::skip(3)],
            vec![
                RowSelector::select(1),
                RowSelector::skip(1),
                RowSelector::select(4),
            ],
        ];
        let accesses = [RowGroupAccess::Skip, RowGroupAccess::Scan]
            .into_iter()
            .chain(
                selections
                    .into_iter()
                    .map(|s| RowGroupAccess::Selection(RowSelection::from(s))),
            );
        for access in accesses {
            let bytes = row_group_access_to_proto(&access).encode_to_vec();
            let decoded = decode_message(&bytes).unwrap();
            assert_eq!(row_group_access_from_proto(decoded).unwrap(), access);
        }
    }

    #[test]
    fn pruned_files_must_match_the_scan() {
        let file = PartitionedFile::new("file.parquet", 1)
            .with_extension(ParquetAccessPlan::new(vec![RowGroupAccess::Skip]))
            .with_extension(RowGroupRows(vec![7]));
        let proto = pruned_file_to_proto(&file);
        let decoded =
            attach_pruned_file(PartitionedFile::new("file.parquet", 1), proto).unwrap();
        assert_eq!(
            decoded.extension::<ParquetAccessPlan>(),
            file.extension::<ParquetAccessPlan>()
        );
        assert_eq!(
            decoded.extension::<RowGroupRows>(),
            file.extension::<RowGroupRows>()
        );
    }
}
