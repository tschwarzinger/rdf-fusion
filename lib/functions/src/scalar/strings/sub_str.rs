use crate::scalar::args::ScalarSparqlFunctionArgs;
use crate::scalar::error::SparqlUDFCreationError;
use crate::scalar::signature::SparqlUDFTypeSignatureBuilder;
use datafusion::arrow::array::{Array, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::exec_err;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use rdf_fusion_common::{AResult, DFResult, Integer, Numeric};
use rdf_fusion_encoding::typed_family::{
    DowncastTypedFamilyArray, NumericFamilyArray, StringFamily, StringFamilyArray,
    TypedFamily, TypedFamilyArray, TypedFamilyEncodingRef,
};
use rdf_fusion_encoding::{
    DowncastEncodingArgs, EncodingArray, EncodingName, RdfFusionEncodings, TermEncoding,
    detect_encoding_from_types,
};
use rdf_fusion_extensions::functions::BuiltinName;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

/// Implementation of the SPARQL `substr` function.
///
/// # Relevant Resources
/// - [SPARQL 1.1 - SUBSTR](https://www.w3.org/TR/sparql11-query/#func-substr)
pub fn sub_str_udf(
    encodings: RdfFusionEncodings,
) -> Result<ScalarUDF, SparqlUDFCreationError> {
    Ok(ScalarUDF::new_from_impl(SubStrSparqlUDF::new(encodings)))
}

#[derive(Clone, PartialEq, Eq)]
struct SubStrSparqlUDF {
    encodings: RdfFusionEncodings,
    name: String,
    signature: Signature,
}

// The signature is derived from the other fields and expensive to hash.
impl std::hash::Hash for SubStrSparqlUDF {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.encodings.hash(state);
        self.name.hash(state);
    }
}

impl Debug for SubStrSparqlUDF {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubStrSparqlUDF")
            .field("encodings", &self.encodings)
            .finish()
    }
}

impl SubStrSparqlUDF {
    /// Create a new [`SubStrSparqlUDF`].
    fn new(encodings: RdfFusionEncodings) -> Self {
        let type_signature = SparqlUDFTypeSignatureBuilder::new()
            .with_supported_encoding(encodings.typed_family().as_ref())
            .with_binary_arity()
            .with_ternary_arity()
            .build();
        Self {
            encodings,
            name: BuiltinName::SubStr.to_string(),
            signature: Signature::new(type_signature, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SubStrSparqlUDF {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        match detect_encoding_from_types(&self.encodings, arg_types)? {
            Some(EncodingName::TypedFamily) => {
                Ok(self.encodings.typed_family().data_type().clone())
            }
            _ => exec_err!("Unsupported encoding for SUBSTR return type"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let args_wrapped =
            ScalarSparqlFunctionArgs::try_from_args(&args, &self.encodings)?;
        let tf_encoding = self.encodings.typed_family();

        let result = match args_wrapped.downcast_arrays() {
            Some(DowncastEncodingArgs::TypedFamily(tf_args)) => tf_args
                .map_children_tf(|children| {
                    let family_len = children[0].to_array().len();
                    let children = children
                        .iter()
                        .map(|c| c.as_downcast_array())
                        .collect::<Vec<_>>();

                    match children.as_slice() {
                        [
                            DowncastTypedFamilyArray::String(s_arr),
                            DowncastTypedFamilyArray::Numeric(st_arr),
                        ] => substr_impl(tf_encoding, s_arr, st_arr, None),
                        [
                            DowncastTypedFamilyArray::String(s_arr),
                            DowncastTypedFamilyArray::Numeric(st_arr),
                            DowncastTypedFamilyArray::Numeric(l_arr),
                        ] => substr_impl(tf_encoding, s_arr, st_arr, Some(l_arr)),
                        _ => tf_encoding.create_null_array(family_len),
                    }
                })?
                .into_array_ref(),
            _ => exec_err!("SUBSTR is only supported for TypedFamily encoding")?,
        };

        Ok(ColumnarValue::Array(result))
    }
}

fn substr_impl(
    encoding: &TypedFamilyEncodingRef,
    s_arr: &StringFamilyArray,
    st_arr: &NumericFamilyArray,
    l_arr: Option<&NumericFamilyArray>,
) -> AResult<TypedFamilyArray> {
    let source = s_arr.value_array();

    let mut res_values = StringBuilder::with_capacity(source.len(), source.len() * 10);

    for i in 0..source.len() {
        let start = integer_value(st_arr, i);
        let length = match l_arr {
            Some(l_arr) => integer_value(l_arr, i).map(Some),
            None => Some(None),
        };
        match (source.is_valid(i), start, length) {
            (true, Some(start), Some(length)) => {
                res_values.append_value(substr(source.value(i), start, length));
            }
            _ => res_values.append_null(),
        }
    }

    let sf_array = StringFamily::create_strings_array(
        Arc::new(res_values.finish()),
        Arc::new(s_arr.language_array().clone()),
    );
    encoding.create_array_with_single_family(StringFamily::FAMILY_ID, sf_array)
}

/// Returns the value of an `xsd:integer`. The function is not defined for other numbers.
fn integer_value(array: &NumericFamilyArray, index: usize) -> Option<i64> {
    match array.get_numeric_opt(index)? {
        Numeric::Int(value) => Some(Integer::from(value).into()),
        Numeric::Integer(value) => Some(value.into()),
        Numeric::Float(_) | Numeric::Double(_) | Numeric::Decimal(_) => None,
    }
}

/// Returns the characters with a (one-based) position `p` where `start <= p < start + length`.
///
/// Note that `start` can be smaller than one.
fn substr(value: &str, start: i64, length: Option<i64>) -> &str {
    // Returns the byte offset of the character with the given (one-based) position.
    let offset = |position: i64| match usize::try_from(position.saturating_sub(1)) {
        Ok(index) => value
            .char_indices()
            .nth(index)
            .map_or(value.len(), |(offset, _)| offset),
        Err(_) => 0,
    };
    let start_offset = offset(start);
    let end_offset = length.map_or(value.len(), |length| {
        offset(start.saturating_add(length)).max(start_offset)
    });
    &value[start_offset..end_offset]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::create_default_encodings;
    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
    use datafusion::dataframe::DataFrame;
    use datafusion::logical_expr::col;
    use insta::assert_snapshot;
    use rdf_fusion_encoding::typed_family::{NumericFamilyArray, StringFamilyArray};
    use std::sync::Arc;

    #[test]
    fn substr_uses_positions_of_xpath() {
        assert_eq!(substr("食べ物", 2, None), "べ物");
        assert_eq!(substr("食べ物", 2, Some(1)), "べ");
        assert_eq!(substr("abc", 0, Some(2)), "a");
        assert_eq!(substr("abc", -1, Some(5)), "abc");
        assert_eq!(substr("abc", 2, Some(-1)), "");
        assert_eq!(substr("abc", 4, None), "");
        assert_eq!(substr("abc", i64::MIN, None), "abc");
        assert_eq!(substr("abc", 2, Some(i64::MAX)), "bc");
    }

    #[tokio::test]
    async fn test_substr_typed_family() {
        let encodings = create_default_encodings();
        let encoding = encodings.typed_family();

        let source_array = Arc::new(StringArray::from(vec![
            "foobar", "foobar", "foobar", "foobar",
        ])) as ArrayRef;
        let source = encoding
            .create_array_with_single_family(
                StringFamily::FAMILY_ID,
                StringFamily::create_simple_strings_array(source_array),
            )
            .unwrap()
            .into_array_ref();

        let start_array =
            NumericFamilyArray::new_integers(Int64Array::from(vec![1, 4, 1, 4]));
        let start = encoding
            .create_array_from_family(start_array)
            .unwrap()
            .into_array_ref();

        let length_array =
            NumericFamilyArray::new_integers(Int64Array::from(vec![3, 2, 10, 10]));
        let length = encoding
            .create_array_from_family(length_array)
            .unwrap()
            .into_array_ref();

        let udf = Arc::new(sub_str_udf(encodings).unwrap());

        let input = DataFrame::from_columns(vec![
            ("source", source),
            ("start", start),
            ("length", length),
        ])
        .unwrap();

        let result = input
            .select(vec![udf.call(vec![
                col("source"),
                col("start"),
                col("length"),
            ])])
            .unwrap();

        assert_snapshot!(
            result.to_string().await.unwrap(),
            @r"
        +-----------------------------------------------------+
        | SUBSTR(?table?.source,?table?.start,?table?.length) |
        +-----------------------------------------------------+
        | {rdf-fusion.strings={value: foo, language: }}       |
        | {rdf-fusion.strings={value: ba, language: }}        |
        | {rdf-fusion.strings={value: foobar, language: }}    |
        | {rdf-fusion.strings={value: bar, language: }}       |
        +-----------------------------------------------------+
        "
        );
    }

    #[tokio::test]
    async fn test_substr_multibyte() {
        let encodings = create_default_encodings();
        let encoding = encodings.typed_family();

        let source_array =
            StringFamilyArray::new_simple(StringArray::from(vec!["食べ物", "👪", "👨‍👩‍👧‍👦"]));
        let source = encoding
            .create_array_from_family(source_array)
            .unwrap()
            .into_array_ref();

        let start_array =
            NumericFamilyArray::new_integers(Int64Array::from(vec![1, 1, 1]));
        let start = encoding
            .create_array_from_family(start_array)
            .unwrap()
            .into_array_ref();

        let length_array =
            NumericFamilyArray::new_integers(Int64Array::from(vec![1, 1, 1]));
        let length = encoding
            .create_array_from_family(length_array)
            .unwrap()
            .into_array_ref();

        let udf = Arc::new(sub_str_udf(encodings).unwrap());

        let input = DataFrame::from_columns(vec![
            ("source", source),
            ("start", start),
            ("length", length),
        ])
        .unwrap();

        let result = input
            .select(vec![udf.call(vec![
                col("source"),
                col("start"),
                col("length"),
            ])])
            .unwrap();

        assert_snapshot!(
            result.to_string().await.unwrap(),
            @r"
        +-----------------------------------------------------+
        | SUBSTR(?table?.source,?table?.start,?table?.length) |
        +-----------------------------------------------------+
        | {rdf-fusion.strings={value: 食, language: }}        |
        | {rdf-fusion.strings={value: 👪, language: }}        |
        | {rdf-fusion.strings={value: 👨, language: }}        |
        +-----------------------------------------------------+
        "
        );
    }
}
