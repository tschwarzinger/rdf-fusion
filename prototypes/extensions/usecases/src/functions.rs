//! Use case 1: a string similarity function and a median.

use arrow::array::{Array, ArrayRef, AsArray, Float64Array, Float64Builder};
use arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{ScalarValue, exec_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use rdf_fusion_common::{DFResult, NamedNode};
use rdf_fusion_encoding::typed_family::{
    DowncastTypedFamilyArray, NumericFamily, NumericFamilyArray, TypedFamilyArgs,
    TypedFamilyArray,
};
use rdf_fusion_encoding::{
    DowncastEncodingArgs, EncodingArray, EncodingScalar, RdfFusionEncodings, TermEncoding,
};
use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_extensions::functions::FunctionName;
use rdf_fusion_functions::scalar::args::ScalarSparqlFunctionArgs;
use rdf_fusion_functions::scalar::signature::SparqlUDFTypeSignatureBuilder;
use std::fmt::{Debug, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

pub const NAMESPACE: &str = "http://example.org/ext/";

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    register_scalar(registrar, "similarity", 2, similarity_batch);
    register_scalar(registrar, "identity", 1, identity);
    registrar.aggregate_functions.push((
        function_name("median"),
        Arc::new(|context| {
            let median = Median::new(context.encodings().clone());
            Ok(Arc::new(AggregateUDF::from(median)))
        }),
    ));
    Ok(())
}

pub fn function_name(name: &str) -> String {
    let iri = NamedNode::new_unchecked(format!("{NAMESPACE}{name}"));
    FunctionName::Custom(iri).to_string()
}

type Implementation = fn(&TypedFamilyArgs) -> DFResult<TypedFamilyArray>;

pub fn register_scalar(
    registrar: &mut Registrar,
    name: &str,
    arity: usize,
    implementation: Implementation,
) {
    let name = function_name(name);
    let factory_name = name.clone();
    registrar.scalar_functions.push((
        name,
        Arc::new(move |context| {
            let encodings = context.encodings().clone();
            let builder = SparqlUDFTypeSignatureBuilder::new()
                .with_supported_encoding(encodings.typed_family().as_ref());
            let signature = match arity {
                1 => builder.with_unary_arity(),
                _ => builder.with_binary_arity(),
            };
            Ok(Arc::new(ScalarUDF::new_from_impl(TermFunction {
                name: factory_name.clone(),
                signature: Signature::new(signature.build(), Volatility::Immutable),
                encodings,
                implementation,
            })))
        }),
    ));
}

/// A function on typed families.
#[derive(Clone)]
struct TermFunction {
    encodings: RdfFusionEncodings,
    name: String,
    signature: Signature,
    implementation: Implementation,
}

impl PartialEq for TermFunction {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.encodings == other.encodings
    }
}

impl Eq for TermFunction {}

impl Hash for TermFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl Debug for TermFunction {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "TermFunction({})", self.name)
    }
}

impl ScalarUDFImpl for TermFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DFResult<DataType> {
        Ok(self.encodings.typed_family().data_type().clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let args = ScalarSparqlFunctionArgs::try_from_args(&args, &self.encodings)?;
        let Some(DowncastEncodingArgs::TypedFamily(args)) = args.downcast_arrays() else {
            return exec_err!("{} only supports typed families", self.name);
        };
        let result = (self.implementation)(args)?;
        Ok(ColumnarValue::Array(result.into_array_ref()))
    }
}

/// Returns the argument, so a call only consists of the overhead.
fn identity(args: &TypedFamilyArgs) -> DFResult<TypedFamilyArray> {
    Ok(args.get(0))
}

fn similarity_batch(args: &TypedFamilyArgs) -> DFResult<TypedFamilyArray> {
    let encoding = args.encoding();
    let result = args.map_children_tf_binary(|lhs, rhs| {
        match (lhs.as_downcast_array(), rhs.as_downcast_array()) {
            (
                DowncastTypedFamilyArray::String(lhs),
                DowncastTypedFamilyArray::String(rhs),
            ) => {
                // Scalars have a single row.
                let (lhs, rhs) = (lhs.value_array(), rhs.value_array());
                let len = lhs.len().max(rhs.len());
                let idx = |array: &dyn Array, row| if array.len() == 1 { 0 } else { row };
                let result = (0..len)
                    .map(|row| {
                        let lhs = lhs.value(idx(lhs, row));
                        let rhs = rhs.value(idx(rhs, row));
                        Some(similarity(lhs, rhs))
                    })
                    .collect::<Float64Array>();
                encoding.create_array_from_family(NumericFamilyArray::new_doubles(result))
            }
            _ => encoding.create_null_array(lhs.to_array().len()),
        }
    })?;
    Ok(result)
}

/// The Dice coefficient of the bigrams.
pub fn similarity(lhs: &str, rhs: &str) -> f64 {
    if lhs == rhs {
        return 1.0;
    }
    let bigrams = |value: &str| {
        let mut bigrams = value
            .as_bytes()
            .windows(2)
            .map(|pair| {
                u16::from_be_bytes([
                    pair[0].to_ascii_lowercase(),
                    pair[1].to_ascii_lowercase(),
                ])
            })
            .collect::<Vec<_>>();
        bigrams.sort_unstable();
        bigrams
    };
    let (lhs, rhs) = (bigrams(lhs), bigrams(rhs));
    let (mut left, mut right, mut common) = (0, 0, 0);
    while left < lhs.len() && right < rhs.len() {
        match lhs[left].cmp(&rhs[right]) {
            std::cmp::Ordering::Less => left += 1,
            std::cmp::Ordering::Greater => right += 1,
            std::cmp::Ordering::Equal => {
                common += 1;
                left += 1;
                right += 1;
            }
        }
    }
    match lhs.len() + rhs.len() {
        0 => 0.0,
        total => 2.0 * f64::from(common) / total as f64,
    }
}

/// The exact median of all numeric values as `xsd:double`.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Median {
    encodings: RdfFusionEncodings,
    name: String,
    signature: Signature,
}

impl Median {
    fn new(encodings: RdfFusionEncodings) -> Self {
        let data_type = encodings.typed_family().data_type().clone();
        Self {
            encodings,
            name: function_name("median"),
            signature: Signature::exact(vec![data_type], Volatility::Immutable),
        }
    }
}

impl Debug for Median {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str("Median")
    }
}

impl AggregateUDFImpl for Median {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DFResult<DataType> {
        Ok(self.encodings.typed_family().data_type().clone())
    }

    fn state_fields(&self, _: StateFieldsArgs<'_>) -> DFResult<Vec<FieldRef>> {
        let item = Arc::new(Field::new_list_field(DataType::Float64, true));
        Ok(vec![Arc::new(Field::new(
            "values",
            DataType::List(item),
            true,
        ))])
    }

    fn accumulator(&self, _: AccumulatorArgs<'_>) -> DFResult<Box<dyn Accumulator>> {
        Ok(Box::new(MedianAccumulator {
            encodings: self.encodings.clone(),
            values: Vec::new(),
        }))
    }
}

#[derive(Debug)]
struct MedianAccumulator {
    encodings: RdfFusionEncodings,
    values: Vec<f64>,
}

impl Accumulator for MedianAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        let encoding = self.encodings.typed_family();
        let array = encoding.try_new_array(Arc::clone(&values[0]))?;
        for child in array.non_empty_children() {
            if let DowncastTypedFamilyArray::Numeric(numbers) = child.as_downcast_array()
            {
                let numbers = (0..numbers.len())
                    .filter_map(|idx| numbers.get_numeric_opt(idx))
                    .map(|number| f64::from(rdf_fusion_common::Double::from(number)));
                self.values.extend(numbers);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        let encoding = self.encodings.typed_family();
        if self.values.is_empty() {
            return Ok(encoding
                .create_null_array(1)?
                .try_as_scalar(0)?
                .into_scalar_value());
        }
        self.values.sort_unstable_by(f64::total_cmp);
        let middle = self.values.len() / 2;
        let median = match self.values.len() % 2 {
            1 => self.values[middle],
            _ => f64::midpoint(self.values[middle - 1], self.values[middle]),
        };
        let median = NumericFamilyArray::new_double_scalar(median).to_scalar_value();
        let median = encoding.create_scalar_from_family::<NumericFamily>(median)?;
        Ok(median.into_scalar_value())
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        let values = self
            .values
            .iter()
            .map(|value| ScalarValue::Float64(Some(*value)))
            .collect::<Vec<_>>();
        let list = ScalarValue::new_list_nullable(&values, &DataType::Float64);
        Ok(vec![ScalarValue::List(list)])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        for state in states[0].as_list::<i32>().iter().flatten() {
            let state = state.as_primitive::<Float64Type>();
            self.values.extend(state.iter().flatten());
        }
        Ok(())
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values.capacity() * size_of::<f64>()
    }
}

/// Creates doubles, used by other modules.
pub fn doubles(values: impl Iterator<Item = Option<f64>>, len: usize) -> Float64Array {
    let mut builder = Float64Builder::with_capacity(len);
    for value in values {
        builder.append_option(value);
    }
    builder.finish()
}
