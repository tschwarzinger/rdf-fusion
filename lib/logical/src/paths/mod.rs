mod kleene_plus;
mod path_node;

use datafusion::arrow::datatypes::{Field, Fields, Schema, SchemaRef};
use datafusion::common::{DFSchema, DFSchemaRef};
pub use kleene_plus::*;
pub use path_node::*;
use rdf_fusion_encoding::QuadStorageEncoding;
use std::clone::Clone;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

pub const COL_PATH_GRAPH: &str = "_graph";
pub const COL_PATH_SOURCE: &str = "_source";
pub const COL_PATH_TARGET: &str = "_target";

/// The plain-term schema of the paths produced by a property path.
///
/// Internally, paths are evaluated in the encoding of the storage layer where possible (see
/// `path_encoding_for` in the lowering). The result is always decoded into the plain term encoding.
pub static PATH_TABLE_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| Arc::clone(PATH_TABLE_DFSCHEMA.inner()));

pub static PATH_TABLE_DFSCHEMA: LazyLock<DFSchemaRef> =
    LazyLock::new(|| create_path_table_schema(&QuadStorageEncoding::PlainTerm));

/// Returns whether `schema` is a valid path table schema (`_graph`, `_source`, `_target` all
/// sharing the same term encoding `DataType`).
pub fn is_valid_path_schema(schema: &Schema) -> bool {
    let fields = schema.fields();
    if fields.len() != 3 {
        return false;
    }
    fields[0].name() == COL_PATH_GRAPH
        && fields[1].name() == COL_PATH_SOURCE
        && fields[2].name() == COL_PATH_TARGET
        && fields[0].data_type() == fields[1].data_type()
        && fields[1].data_type() == fields[2].data_type()
}

#[allow(clippy::expect_used)]
pub(crate) fn create_path_table_schema(
    storage_encoding: &QuadStorageEncoding,
) -> DFSchemaRef {
    let term_type = storage_encoding.term_type();
    Arc::new(
        DFSchema::from_unqualified_fields(
            Fields::from(vec![
                Field::new(COL_PATH_GRAPH, term_type.clone(), true),
                Field::new(COL_PATH_SOURCE, term_type.clone(), false),
                Field::new(COL_PATH_TARGET, term_type.clone(), false),
            ]),
            HashMap::new(),
        )
        .expect("Names fixed"),
    )
}
