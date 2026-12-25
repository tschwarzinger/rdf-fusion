pub mod decode_term;
mod with_plain_term_encoding;
mod with_string_encoding;
mod with_typed_family_encoding;

pub use decode_term::*;

pub use with_plain_term_encoding::*;
pub use with_string_encoding::*;
pub use with_typed_family_encoding::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::create_default_encodings;
    use datafusion::arrow::datatypes::Field;
    use datafusion::common::ScalarValue;
    use datafusion::config::ConfigOptions;
    use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs};
    use rdf_fusion_encoding::TermEncoding;
    use std::sync::Arc;

    #[test]
    fn scalars_are_supported_for_empty_batches() {
        let encodings = create_default_encodings();
        let plain_term =
            ScalarValue::try_from(encodings.plain_term().data_type()).unwrap();
        for udf in [
            with_plain_term_encoding(encodings.clone()),
            with_string_encoding(encodings.clone()),
            with_typed_family_encoding(encodings.clone()),
        ] {
            let arg_fields =
                vec![Arc::new(Field::new("input", plain_term.data_type(), true))];
            let return_field = udf
                .return_field_from_args(ReturnFieldArgs {
                    arg_fields: &arg_fields,
                    scalar_arguments: &[None],
                })
                .unwrap();
            let result = udf
                .invoke_with_args(ScalarFunctionArgs {
                    args: vec![ColumnarValue::Scalar(plain_term.clone())],
                    arg_fields,
                    number_rows: 0,
                    return_field,
                    config_options: Arc::new(ConfigOptions::new()),
                })
                .unwrap();
            assert_eq!(result.into_array(0).unwrap().len(), 0);
        }
    }
}
