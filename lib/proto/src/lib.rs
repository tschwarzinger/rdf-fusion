#![doc(test(attr(deny(warnings))))]
#![doc(
    html_favicon_url = "https://codeberg.org/rdf-fusion/rdf-fusion/raw/branch/main/misc/logo/logo-thumbnail.png"
)]
#![doc(
    html_logo_url = "https://codeberg.org/rdf-fusion/rdf-fusion/raw/branch/main/misc/logo/logo.png"
)]

//! Protobuf serialization of [RDF Fusion](https://docs.rs/rdf-fusion/) plans.
//!
//! This crate builds on [`datafusion_proto`], which serializes the operators and expressions of
//! DataFusion. The [`RdfFusionLogicalCodec`] and the [`RdfFusionPhysicalCodec`] add the operators
//! and functions of RDF Fusion.
//!
//! Use the functions of this crate for converting plans. The codecs can also be passed to the
//! functions of [`datafusion_proto::bytes`], with the following restrictions:
//! - DataFusion does not support some subquery expressions (e.g., `EXISTS`) and changes some
//!   operators (e.g., it renames the columns of `VALUES`). Both are common in SPARQL.
//!   [`logical_plan_to_bytes`] supports them.
//! - By default, DataFusion does not retain that a dynamic filter is shared between a join and a
//!   scan, and scans cannot refer to the results of scalar subqueries. [`physical_plan_to_bytes`]
//!   supports both.
//!
//! # Example
//!
//! ```
//! use rdf_fusion_execution::RdfFusionContextBuilder;
//! use rdf_fusion_proto::*;
//!
//! # tokio::runtime::Runtime::new()?.block_on(async {
//! let context = RdfFusionContextBuilder::new().in_memory().build()?;
//! let task_ctx = context.session_context().task_ctx();
//! let quads = context.quads_for_pattern(None, None, None, None, None).await?;
//!
//! // Logical plans
//! let codec = RdfFusionLogicalCodec::new(context.create_view());
//! let bytes = logical_plan_to_bytes(quads.logical_plan(), &codec)?;
//! let plan = logical_plan_from_bytes(&bytes, &task_ctx, &codec)?;
//! assert_eq!(&plan, quads.logical_plan());
//!
//! // Physical plans
//! let codec = RdfFusionPhysicalCodec::new(context.create_view())
//!     .with_snapshot(context.storage().snapshot().await?);
//! let bytes = physical_plan_to_bytes(quads.create_physical_plan().await?, &codec)?;
//! let plan = physical_plan_from_bytes(&bytes, &task_ctx, &codec)?;
//! # let _ = plan;
//! # Ok::<_, Box<dyn std::error::Error>>(())
//! # })?;
//! # Ok::<_, Box<dyn std::error::Error>>(())
//! ```
//!
//! # What is Serialized
//!
//! The plans refer to the encodings, the functions, and the storage of an RDF Fusion instance
//! without containing them. Hence, the deserializing instance must be configured like the
//! serializing one (i.e., the same custom functions, typed families, and storage).
//!
//! - **Functions** are serialized by name and resolved in the function registry of the codec.
//! - **Scans of Parquet files** (also used by the Delta Lake storage) contain the list of files and
//!   the result of eager pruning. The object store must be registered in the runtime environment
//!   of the [`TaskContext`]. The block cache and the ability to switch to another quad table at
//!   execution time are lost. Neither affects the results.
//! - **Scans of the in-memory storage** only contain the pattern. They read from the snapshot given
//!   by [`RdfFusionPhysicalCodec::with_snapshot`].
//!
//! Plans that read from a stream (e.g., when loading an RDF file) and physical plans for writing to
//! a storage cannot be serialized.
//!
//! Protobuf messages can only have a nesting level of 100. Hence, deserializing deeply nested plans
//! (more than about 40 operators on top of each other) fails with an error.
//!
//! # Compatibility
//!
//! Like in DataFusion, plans can only be exchanged between instances with the same version.

mod convert;
mod converter;
mod functions;
mod logical;
mod models;
mod operator;
mod physical;
mod stack;
mod subquery;

pub use logical::RdfFusionLogicalCodec;
pub use physical::RdfFusionPhysicalCodec;

use converter::RdfFusionProtoConverter;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::bytes::{
    logical_plan_from_bytes_with_extension_codec,
    logical_plan_to_bytes_with_extension_codec,
    physical_plan_from_bytes_with_proto_converter,
    physical_plan_to_bytes_with_proto_converter,
};
use rdf_fusion_common::DFResult;
use stack::with_large_stack;
use std::sync::Arc;

/// Serializes a logical plan.
pub fn logical_plan_to_bytes(
    plan: &LogicalPlan,
    codec: &RdfFusionLogicalCodec,
) -> DFResult<Vec<u8>> {
    with_large_stack(|| {
        let plan = subquery::replace_unsupported(plan, codec)?;
        Ok(logical_plan_to_bytes_with_extension_codec(&plan, codec)?.into())
    })
}

/// Deserializes a logical plan that has been serialized with [`logical_plan_to_bytes`].
pub fn logical_plan_from_bytes(
    bytes: &[u8],
    ctx: &TaskContext,
    codec: &RdfFusionLogicalCodec,
) -> DFResult<LogicalPlan> {
    with_large_stack(|| {
        let plan = logical_plan_from_bytes_with_extension_codec(bytes, ctx, codec)?;
        subquery::restore_unsupported(plan, ctx, codec)
    })
}

/// Serializes a physical plan.
///
/// The state of the execution is not serialized. Hence, the plan should not have been executed.
pub fn physical_plan_to_bytes(
    plan: Arc<dyn ExecutionPlan>,
    codec: &RdfFusionPhysicalCodec,
) -> DFResult<Vec<u8>> {
    let converter = RdfFusionProtoConverter::default();
    with_large_stack(|| {
        Ok(physical_plan_to_bytes_with_proto_converter(plan, codec, &converter)?.into())
    })
}

/// Deserializes a physical plan that has been serialized with [`physical_plan_to_bytes`].
pub fn physical_plan_from_bytes(
    bytes: &[u8],
    ctx: &TaskContext,
    codec: &RdfFusionPhysicalCodec,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let converter = RdfFusionProtoConverter::default();
    with_large_stack(|| {
        physical_plan_from_bytes_with_proto_converter(bytes, ctx, codec, &converter)
    })
}
