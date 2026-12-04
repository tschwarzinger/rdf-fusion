use crate::scalar::error::SparqlUDFCreationError;
use datafusion::arrow::array::{Array, ArrayRef, new_null_array};
use datafusion::arrow::compute::interleave;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, TypeSignature, Volatility,
};
use datafusion::scalar::ScalarValue;
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::{EncodingName, RdfFusionEncodings, TermEncoding};
use rdf_fusion_extensions::functions::BuiltinName;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

/// Implementation of the SPARQL `COALESCE` function.
///
/// # Relevant Resources
/// - [SPARQL 1.1 - COALESCE](https://www.w3.org/TR/sparql11-query/#func-coalesce)
pub fn coalesce_udf(
    encodings: RdfFusionEncodings,
) -> Result<ScalarUDF, SparqlUDFCreationError> {
    Ok(ScalarUDF::new_from_impl(CoalesceSparqlUDF::new(encodings)))
}

#[derive(Clone, PartialEq, Eq)]
struct CoalesceSparqlUDF {
    encodings: RdfFusionEncodings,
    name: String,
    signature: Signature,
}

// The signature is derived from the other fields and expensive to hash.
impl std::hash::Hash for CoalesceSparqlUDF {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.encodings.hash(state);
        self.name.hash(state);
    }
}

impl Debug for CoalesceSparqlUDF {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoalesceSparqlUDF")
            .field("encodings", &self.encodings)
            .finish()
    }
}

impl CoalesceSparqlUDF {
    /// Creates a new [`CoalesceSparqlUDF`].
    fn new(encodings: RdfFusionEncodings) -> Self {
        let supported_types = encodings.get_data_types(&[
            EncodingName::PlainTerm,
            EncodingName::ObjectId,
            EncodingName::TypedFamily,
            EncodingName::String,
        ]);
        let type_signature = TypeSignature::OneOf(vec![
            TypeSignature::Nullary,
            TypeSignature::Variadic(supported_types),
        ]);
        Self {
            encodings,
            name: BuiltinName::Coalesce.to_string(),
            signature: Signature::new(type_signature, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CoalesceSparqlUDF {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        if let Some(first) = arg_types.first() {
            Ok(first.clone())
        } else {
            Ok(self.encodings.plain_term().data_type().clone())
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DFResult<FieldRef> {
        if args.arg_fields.is_empty() {
            return Ok(Arc::new(Field::new(
                self.name(),
                self.encodings.plain_term().data_type().clone(),
                true,
            )));
        }

        let data_type = args.arg_fields[0].data_type().clone();
        // TypedFamily encodes nulls as a union variant rather than an Arrow null bitmap,
        // so Arrow nullability does not guarantee absence of SPARQL nulls for it.
        let nullable = data_type == *self.encodings.typed_family().data_type()
            || args.arg_fields.iter().all(|f| f.is_nullable());
        Ok(Arc::new(Field::new(self.name(), data_type, nullable)))
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        info: &SimplifyContext,
    ) -> DFResult<ExprSimplifyResult> {
        if args.is_empty() {
            return Ok(ExprSimplifyResult::Original(args));
        }

        let is_typed_family = info
            .get_data_type(&args[0])
            .is_ok_and(|dt| dt == *self.encodings.typed_family().data_type());
        if is_typed_family {
            return Ok(ExprSimplifyResult::Original(args));
        }

        let orig_len = args.len();
        let mut simplified = Vec::with_capacity(orig_len);
        for arg in &args {
            if matches!(arg, Expr::Literal(s, _) if s.is_null()) {
                continue;
            }
            let non_null = !info.nullable(arg)?;
            simplified.push(arg.clone());
            if non_null {
                break;
            }
        }

        if simplified.is_empty() {
            return Ok(ExprSimplifyResult::Simplified(args[0].clone()));
        }

        if simplified.len() == 1 {
            return Ok(ExprSimplifyResult::Simplified(
                simplified.into_iter().next().unwrap(),
            ));
        }

        if simplified.len() < orig_len {
            return Ok(ExprSimplifyResult::Simplified(Expr::ScalarFunction(
                ScalarFunction::new_udf(
                    Arc::new(ScalarUDF::new_from_impl(self.clone())),
                    simplified,
                ),
            )));
        }

        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.is_empty() {
            let null_array = new_null_array(self.encodings.plain_term().data_type(), 1);
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &null_array,
                0,
            )?));
        }

        if args.args.len() == 1 {
            return Ok(args.args[0].clone());
        }

        let num_rows = args.number_rows;
        let return_type = args.return_field.data_type();

        // Slot 0 holds a single-row null array; subsequent slots hold argument arrays that
        // contributed at least one non-null value.
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(args.args.len() + 1);
        arrays.push(new_null_array(return_type, 1));

        let mut indices = vec![(0usize, 0usize); num_rows];
        let mut remaining = num_rows;

        for arg in &args.args {
            if remaining == 0 {
                break;
            }

            let array = arg.to_array(num_rows)?;
            let array_idx = arrays.len();

            match array.logical_nulls() {
                None => {
                    if remaining == num_rows {
                        return Ok(ColumnarValue::Array(array));
                    }
                    for (row, slot) in indices.iter_mut().enumerate() {
                        if slot.0 == 0 {
                            *slot = (array_idx, row);
                        }
                    }
                    arrays.push(array);
                    break;
                }
                Some(nulls) => {
                    if nulls.null_count() == num_rows {
                        continue;
                    }
                    let mut used = false;
                    for (row, slot) in indices.iter_mut().enumerate() {
                        if slot.0 == 0 && nulls.is_valid(row) {
                            *slot = (array_idx, row);
                            remaining -= 1;
                            used = true;
                        }
                    }
                    if used {
                        arrays.push(array);
                    }
                }
            }
        }

        let array_refs: Vec<&dyn Array> = arrays.iter().map(AsRef::as_ref).collect();
        let result = interleave(&array_refs, &indices)?;
        Ok(ColumnarValue::Array(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{create_default_encodings, evaluate_function};
    use datafusion::arrow::array::{RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::logical_expr::col;
    use insta::assert_snapshot;
    use rdf_fusion_encoding::EncodingArray;
    use rdf_fusion_encoding::typed_family::StringFamilyArray;
    use std::sync::Arc;

    #[tokio::test]
    async fn test_coalesce_typed_family() {
        let encodings = create_default_encodings();
        let tf = encodings.typed_family();

        let make_str = |vals: &[Option<&str>]| {
            let mut families = Vec::with_capacity(vals.len());
            for v in vals {
                match v {
                    Some(s) => {
                        let arr = tf
                            .create_array_from_family(StringFamilyArray::new_simple(
                                StringArray::from(vec![*s]),
                            ))
                            .unwrap();
                        families.push(arr.into_array_ref());
                    }
                    None => {
                        families.push(tf.create_null_array(1).unwrap().into_array_ref());
                    }
                }
            }
            let refs: Vec<&dyn Array> = families.iter().map(AsRef::as_ref).collect();
            let idxs: Vec<(usize, usize)> = (0..vals.len()).map(|i| (i, 0)).collect();
            interleave(&refs, &idxs).unwrap()
        };

        let a = make_str(&[Some("a0"), None, None, None]);
        let b = make_str(&[Some("b0"), Some("b1"), None, None]);
        let c = make_str(&[Some("c0"), Some("c1"), Some("c2"), None]);

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", tf.data_type().clone(), true),
            Field::new("b", tf.data_type().clone(), true),
            Field::new("c", tf.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![a, b, c]).unwrap();
        let udf = Arc::new(coalesce_udf(encodings).unwrap());
        let df = evaluate_function(batch, udf, vec![col("a"), col("b"), col("c")]);

        assert_snapshot!(df.to_string().await.unwrap(), @"
        +----------------------------------------------+----------------------------------------------+----------------------------------------------+----------------------------------------------+
        | a                                            | b                                            | c                                            | COALESCE(?table?.a,?table?.b,?table?.c)      |
        +----------------------------------------------+----------------------------------------------+----------------------------------------------+----------------------------------------------+
        | {rdf-fusion.strings={value: a0, language: }} | {rdf-fusion.strings={value: b0, language: }} | {rdf-fusion.strings={value: c0, language: }} | {rdf-fusion.strings={value: a0, language: }} |
        | {rdf-fusion.null=}                           | {rdf-fusion.strings={value: b1, language: }} | {rdf-fusion.strings={value: c1, language: }} | {rdf-fusion.strings={value: b1, language: }} |
        | {rdf-fusion.null=}                           | {rdf-fusion.null=}                           | {rdf-fusion.strings={value: c2, language: }} | {rdf-fusion.strings={value: c2, language: }} |
        | {rdf-fusion.null=}                           | {rdf-fusion.null=}                           | {rdf-fusion.null=}                           | {rdf-fusion.null=}                           |
        +----------------------------------------------+----------------------------------------------+----------------------------------------------+----------------------------------------------+
        ");
    }

    #[tokio::test]
    async fn test_coalesce_empty_args() {
        let encodings = create_default_encodings();
        let pt = encodings.plain_term();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            pt.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![new_null_array(pt.data_type(), 1)])
            .unwrap();
        let udf = Arc::new(coalesce_udf(encodings).unwrap());
        let df = evaluate_function(batch, udf, vec![]);

        let batches = df.collect().await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert!(batches[0].column(0).is_null(0));
    }
}
