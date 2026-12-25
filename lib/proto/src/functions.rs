use crate::convert::{decode_message, required};
use crate::models as pb;
use crate::subquery::UnsupportedExprUdf;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{not_impl_err, plan_err};
use datafusion::logical_expr::{AggregateUDF, ScalarUDF};
use prost::Message;
use rdf_fusion_common::DFResult;
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_functions::aggregates::{
    group_concat_separator, group_concat_with_separator,
};
use rdf_fusion_logical::encoding::object_id::{
    encode_object_id_constant_type, encode_object_id_constant_udf,
};
use std::sync::Arc;

fn write_function(kind: pb::FunctionKind, buf: &mut Vec<u8>) {
    let function = pb::Function { kind: Some(kind) };
    buf.extend(function.encode_to_vec());
}

/// Writes the payload of `udf`.
///
/// Nothing is written for functions that are unknown to RDF Fusion (e.g., DataFusion's built-in
/// functions). DataFusion then resolves them by their name.
pub(crate) fn encode_udf(
    context: &RdfFusionContextView,
    udf: &ScalarUDF,
    buf: &mut Vec<u8>,
) -> DFResult<()> {
    if let Some(expr) = UnsupportedExprUdf::try_from_udf(udf) {
        write_function(pb::FunctionKind::UnsupportedExpr(expr.to_proto()?), buf);
    } else if let Some(data_type) = encode_object_id_constant_type(udf) {
        let data_type = data_type.try_into()?;
        write_function(pb::FunctionKind::EncodeObjectIdConstant(data_type), buf);
    } else if let Some(registered) = registered_udf(context, udf.name()) {
        // Otherwise, the plan would silently use another function after deserializing it.
        if registered.as_ref() != udf {
            return not_impl_err!(
                "The function {} differs from the registered function with the same name",
                udf.name()
            );
        }
        write_function(pb::FunctionKind::Registered(pb::Empty {}), buf);
    }
    Ok(())
}

pub(crate) fn decode_udf(
    context: &RdfFusionContextView,
    name: &str,
    buf: &[u8],
) -> DFResult<Arc<ScalarUDF>> {
    if buf.is_empty() {
        let mut functions = datafusion::functions::all_default_functions().into_iter();
        return match functions.find(|udf| udf.name() == name) {
            Some(udf) => Ok(udf),
            None => plan_err!("The scalar function {name} is not registered"),
        };
    }

    let function = decode_message::<pb::Function>(buf)?;
    match required(function.kind, "Function.kind")? {
        pb::FunctionKind::Registered(_) => match registered_udf(context, name) {
            Some(udf) => Ok(udf),
            None => plan_err!("The scalar function {name} is not registered"),
        },
        pb::FunctionKind::EncodeObjectIdConstant(data_type) => {
            let data_type = DataType::try_from(&data_type)?;
            Ok(Arc::new(encode_object_id_constant_udf(data_type)))
        }
        pb::FunctionKind::UnsupportedExpr(expr) => {
            Ok(Arc::new(UnsupportedExprUdf::try_from_proto(expr)?.into()))
        }
        pb::FunctionKind::GroupConcat(_) => {
            plan_err!("{name} is not a scalar function")
        }
    }
}

/// See [`encode_udf`].
pub(crate) fn encode_udaf(
    context: &RdfFusionContextView,
    udaf: &AggregateUDF,
    buf: &mut Vec<u8>,
) -> DFResult<()> {
    if let Some(separator) = group_concat_separator(udaf) {
        write_function(pb::FunctionKind::GroupConcat(separator.to_owned()), buf);
    } else if let Some(registered) = registered_udaf(context, udaf.name()) {
        if registered.as_ref() != udaf {
            return not_impl_err!(
                "The aggregate function {} differs from the registered function with the same name",
                udaf.name()
            );
        }
        write_function(pb::FunctionKind::Registered(pb::Empty {}), buf);
    }
    Ok(())
}

pub(crate) fn decode_udaf(
    context: &RdfFusionContextView,
    name: &str,
    buf: &[u8],
) -> DFResult<Arc<AggregateUDF>> {
    if buf.is_empty() {
        let mut functions =
            datafusion::functions_aggregate::all_default_aggregate_functions()
                .into_iter();
        return match functions.find(|udaf| udaf.name() == name) {
            Some(udaf) => Ok(udaf),
            None => plan_err!("The aggregate function {name} is not registered"),
        };
    }

    let function = decode_message::<pb::Function>(buf)?;
    match required(function.kind, "Function.kind")? {
        pb::FunctionKind::Registered(_) => match registered_udaf(context, name) {
            Some(udaf) => Ok(udaf),
            None => plan_err!("The aggregate function {name} is not registered"),
        },
        pb::FunctionKind::GroupConcat(separator) => {
            let encoding = Arc::clone(context.encodings().typed_family());
            Ok(Arc::new(group_concat_with_separator(encoding, separator)))
        }
        _ => plan_err!("{name} is not an aggregate function"),
    }
}

fn registered_udf(context: &RdfFusionContextView, name: &str) -> Option<Arc<ScalarUDF>> {
    let functions = context.functions().udfs();
    functions.into_iter().find(|udf| udf.name() == name)
}

fn registered_udaf(
    context: &RdfFusionContextView,
    name: &str,
) -> Option<Arc<AggregateUDF>> {
    let functions = context.functions().udafs();
    functions.into_iter().find(|udaf| udaf.name() == name)
}
