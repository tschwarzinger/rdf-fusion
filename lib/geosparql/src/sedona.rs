//! Calls the `ST_*` functions of SedonaDB on arrays of WKB geometries.

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Float64Array, StringArray,
    new_empty_array,
};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType, Field, Float64Type};
use datafusion::common::ScalarValue;
use datafusion::config::ConfigOptions;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
};
use rdf_fusion_common::{AResult, DFResult};
use sedona_expr::scalar_udf::SedonaScalarUDF;
use sedona_schema::datatypes::WKB_GEOMETRY;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

/// The functions of SedonaDB that are implemented with GEOS and `ST_Envelope`.
static FUNCTIONS: LazyLock<HashMap<&'static str, Arc<ScalarUDF>>> = LazyLock::new(|| {
    // Overloads (e.g., of ST_Relate) are separate entries.
    let mut functions = HashMap::<&'static str, SedonaScalarUDF>::new();
    for (name, kernels) in sedona_geos::register::scalar_kernels() {
        functions
            .entry(name)
            .and_modify(|udf| udf.add_kernels(kernels.clone()))
            .or_insert_with(|| SedonaScalarUDF::from_impl(name, kernels));
    }
    functions.insert(
        "st_envelope",
        sedona_functions::st_envelope::st_envelope_udf(),
    );
    functions
        .into_iter()
        .map(|(name, udf)| (name, Arc::new(ScalarUDF::from(udf))))
        .collect()
});

/// Returns the function with the given (lower case) name.
///
/// # Panics
///
/// Panics if SedonaDB does not have such a function. The names are fixed in this crate.
pub fn st_function(name: &str) -> Arc<ScalarUDF> {
    Arc::clone(
        FUNCTIONS
            .get(name)
            .unwrap_or_else(|| panic!("SedonaDB does not implement {name}")),
    )
}

/// The field of a column with (planar) WKB geometries.
///
/// The type of the geometries is part of the field's metadata.
pub fn geometry_field(name: &str) -> Field {
    WKB_GEOMETRY
        .to_storage_field(name, true)
        .expect("WKB is a valid storage type")
}

/// An argument of a function: either an array or a single value for all rows.
#[derive(Debug, Clone)]
pub enum Arg {
    /// A geometry for each row.
    Geometry(BinaryArray),
    /// The same geometry for all rows.
    GeometryScalar(Option<Vec<u8>>),
    /// A number for each row.
    Double(Float64Array),
}

impl Arg {
    /// Returns whether the value for the given row is not null.
    pub fn is_valid(&self, row: usize) -> bool {
        match self {
            Arg::Geometry(array) => array.is_valid(row),
            Arg::GeometryScalar(value) => value.is_some(),
            Arg::Double(array) => array.is_valid(row),
        }
    }

    fn field(&self) -> Arc<Field> {
        Arc::new(match self {
            Arg::Geometry(_) | Arg::GeometryScalar(_) => geometry_field("arg"),
            Arg::Double(_) => Field::new("arg", DataType::Float64, true),
        })
    }

    fn value(&self) -> ColumnarValue {
        match self {
            Arg::Geometry(array) => ColumnarValue::Array(Arc::new(array.clone())),
            Arg::GeometryScalar(value) => {
                ColumnarValue::Scalar(ScalarValue::Binary(value.clone()))
            }
            Arg::Double(array) => ColumnarValue::Array(Arc::new(array.clone())),
        }
    }

    fn slice(&self, row: usize) -> Self {
        match self {
            Arg::Geometry(array) => Arg::Geometry(array.slice(row, 1)),
            Arg::GeometryScalar(value) => Arg::GeometryScalar(value.clone()),
            Arg::Double(array) => Arg::Double(array.slice(row, 1)),
        }
    }
}

/// Calls a function of SedonaDB. The result is null for rows that cannot be computed.
///
/// SedonaDB fails for the entire batch if GEOS reports an error (e.g., a topology exception).
/// SPARQL requires an expression error for the affected solutions only. Hence, the batch is
/// evaluated row by row if there is an error.
pub fn call(name: &str, args: &[Arg], num_rows: usize) -> AResult<ArrayRef> {
    let function = st_function(name);
    let fields = args.iter().map(Arg::field).collect::<Vec<_>>();
    let return_field = function
        .return_field_from_args(ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &vec![None; args.len()],
        })
        .map_err(into_arrow_error)?;
    let config = Arc::new(ConfigOptions::default());

    let invoke = |args: Vec<ColumnarValue>, number_rows: usize| -> DFResult<ArrayRef> {
        function
            .invoke_with_args(ScalarFunctionArgs {
                args,
                arg_fields: fields.clone(),
                number_rows,
                return_field: Arc::clone(&return_field),
                config_options: Arc::clone(&config),
            })?
            .into_array(number_rows)
    };

    if num_rows == 0 {
        return Ok(new_empty_array(return_field.data_type()));
    }
    if let Ok(result) = invoke(args.iter().map(Arg::value).collect(), num_rows) {
        return Ok(result);
    }

    let null = ScalarValue::try_from(return_field.data_type())
        .and_then(|null| null.to_array())
        .map_err(into_arrow_error)?;
    let rows = (0..num_rows)
        .map(|row| {
            let args = args.iter().map(|arg| arg.slice(row).value()).collect();
            invoke(args, 1).unwrap_or_else(|_| Arc::clone(&null))
        })
        .collect::<Vec<_>>();
    concat(&rows.iter().map(|row| row.as_ref()).collect::<Vec<_>>())
}

/// Like [`call`] for functions that return a boolean.
pub fn call_boolean(name: &str, args: &[Arg], num_rows: usize) -> AResult<BooleanArray> {
    Ok(call(name, args, num_rows)?.as_boolean().clone())
}

/// Like [`call`] for functions that return a geometry.
pub fn call_geometry(name: &str, args: &[Arg], num_rows: usize) -> AResult<BinaryArray> {
    Ok(call(name, args, num_rows)?.as_binary().clone())
}

/// Like [`call`] for functions that return a double.
pub fn call_double(name: &str, args: &[Arg], num_rows: usize) -> AResult<Float64Array> {
    Ok(call(name, args, num_rows)?
        .as_primitive::<Float64Type>()
        .clone())
}

/// Computes the DE-9IM matrices of the arguments.
pub fn call_relate(args: &[Arg], num_rows: usize) -> AResult<StringArray> {
    Ok(call("st_relate", args, num_rows)?.as_string().clone())
}

fn into_arrow_error(err: DataFusionError) -> datafusion::arrow::error::ArrowError {
    datafusion::arrow::error::ArrowError::ExternalError(Box::new(err))
}
