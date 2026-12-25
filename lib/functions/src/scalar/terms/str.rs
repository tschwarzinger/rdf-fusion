use crate::scalar::error::SparqlUDFCreationError;
use crate::scalar::signature::SparqlUDFTypeSignatureBuilder;
use datafusion::arrow::array::{Array, AsArray, BooleanArray, StringArray};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::nullif;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::internal_err;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use itertools::repeat_n;
use rdf_fusion_common::DFResult;
use rdf_fusion_common::vocab::xsd;
use rdf_fusion_encoding::plain_term::{PlainTermArray, PlainTermType};
use rdf_fusion_encoding::typed_family::StringFamilyArray;
use rdf_fusion_encoding::{EncodingArray, RdfFusionEncodings, TermEncoding};
use rdf_fusion_extensions::functions::BuiltinName;

/// Implementation of the SPARQL `STR` function.
///
/// # Relevant Resources
/// - [SPARQL 1.1 - STR](https://www.w3.org/TR/sparql11-query/#func-str)
pub fn str_udf(
    encodings: RdfFusionEncodings,
) -> Result<ScalarUDF, SparqlUDFCreationError> {
    Ok(ScalarUDF::new_from_impl(StrSparqlUDF::new(encodings)))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StrSparqlUDF {
    encodings: RdfFusionEncodings,
    name: String,
    signature: Signature,
}

// The signature is derived from the other fields and expensive to hash.
impl std::hash::Hash for StrSparqlUDF {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.encodings.hash(state);
        self.name.hash(state);
    }
}

impl StrSparqlUDF {
    /// Create a new [`StrSparqlUDF`].
    fn new(encodings: RdfFusionEncodings) -> Self {
        let type_signature = SparqlUDFTypeSignatureBuilder::new()
            .with_supported_encoding(encodings.plain_term().as_ref())
            .with_supported_encoding(encodings.typed_family().as_ref())
            .with_unary_arity()
            .build();
        Self {
            encodings,
            name: BuiltinName::Str.to_string(),
            signature: Signature::new(type_signature, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for StrSparqlUDF {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        if arg_types.is_empty() {
            return Ok(self.encodings.typed_family().data_type().clone());
        }
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let input = args.args[0].to_array(args.number_rows)?;
        let data_type = input.data_type();

        if data_type == self.encodings.plain_term().data_type() {
            let array = self.encodings.plain_term().try_new_array(input)?;
            let result = impl_str_plain_term(&array);
            Ok(ColumnarValue::Array(result.into_array_ref()))
        } else if data_type == self.encodings.typed_family().data_type() {
            let tf_encoding = self.encodings.typed_family();
            let tf_array = tf_encoding.try_new_array(input)?;
            let printed = tf_array.pretty_print()?;
            // The STR of a blank node is an error.
            let blank_node_type_id = tf_encoding.blank_node_family_type_id();
            let is_blank_node = tf_array
                .inner()
                .as_union()
                .type_ids()
                .iter()
                .map(|type_id| Some(*type_id == blank_node_type_id))
                .collect::<BooleanArray>();
            let printed = nullif(&printed, &is_blank_node)?.as_string().clone();
            let result = tf_encoding
                .create_array_from_family(StringFamilyArray::new_simple(printed))?;
            Ok(ColumnarValue::Array(result.into_array_ref()))
        } else {
            internal_err!("Unsupported data type for STR: {:?}", data_type)
        }
    }
}

fn impl_str_plain_term(array: &PlainTermArray) -> PlainTermArray {
    let parts = array.as_parts();
    let len = array.len();
    let nulls = parts
        .term_type
        .iter()
        .enumerate()
        .map(|(i, term_type)| {
            array.inner().is_valid(i)
                && term_type != Some(PlainTermType::BlankNode.into())
        })
        .collect::<NullBuffer>();
    let nulls = Some(nulls);

    let value = parts.value.clone();
    let data_types = StringArray::from_iter_values(repeat_n(xsd::STRING.as_str(), len));
    let languages = StringArray::new_null(len);

    PlainTermArray::try_new_literals(value, data_types, languages, nulls).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{
        create_default_encodings, create_standard_test_vector, evaluate_function_for_test,
    };
    use insta::assert_snapshot;
    use std::sync::Arc;

    #[tokio::test]
    async fn test_str_typed_family() {
        let encodings = create_default_encodings();
        let test_vector = create_standard_test_vector(encodings.typed_family());
        let udf = Arc::new(str_udf(encodings).unwrap());
        let result = evaluate_function_for_test(test_vector, udf);
        assert_snapshot!(
            result.to_string().await.unwrap(),
            @"
        +----------------------------------------------------------------------------------------------+-------------------------------------------------------------------+
        | input                                                                                        | STR(?table?.input)                                                |
        +----------------------------------------------------------------------------------------------+-------------------------------------------------------------------+
        | {rdf-fusion.null=}                                                                           | {rdf-fusion.null=}                                                |
        | {rdf-fusion.iri=http://example.com/test}                                                     | {rdf-fusion.strings={value: http://example.com/test, language: }} |
        | {rdf-fusion.blank-node=my-blank-node}                                                        | {rdf-fusion.null=}                                                |
        | {rdf-fusion.blank-node=123456}                                                               | {rdf-fusion.null=}                                                |
        | {rdf-fusion.numeric={integer=10}}                                                            | {rdf-fusion.strings={value: 10, language: }}                      |
        | {rdf-fusion.numeric={float=10.0}}                                                            | {rdf-fusion.strings={value: 10, language: }}                      |
        | {rdf-fusion.numeric={float=0.0}}                                                             | {rdf-fusion.strings={value: 0, language: }}                       |
        | {rdf-fusion.numeric={double=20.0}}                                                           | {rdf-fusion.strings={value: 20, language: }}                      |
        | {rdf-fusion.numeric={decimal=30.000000000000000000}}                                         | {rdf-fusion.strings={value: 30, language: }}                      |
        | {rdf-fusion.numeric={int=40}}                                                                | {rdf-fusion.strings={value: 40, language: }}                      |
        | {rdf-fusion.strings={value: b1, language: }}                                                 | {rdf-fusion.strings={value: b1, language: }}                      |
        | {rdf-fusion.strings={value: just a string, language: }}                                      | {rdf-fusion.strings={value: just a string, language: }}           |
        | {rdf-fusion.strings={value: hello, language: en}}                                            | {rdf-fusion.strings={value: hello, language: }}                   |
        | {rdf-fusion.strings={value: 123, language: }}                                                | {rdf-fusion.strings={value: 123, language: }}                     |
        | {rdf-fusion.date-time={date_time_type: 0, value: 63808171200.000000000000000000, offset: 0}} | {rdf-fusion.strings={value: 2023-01-01T12:00:00Z, language: }}    |
        +----------------------------------------------------------------------------------------------+-------------------------------------------------------------------+
        "
        )
    }
}
