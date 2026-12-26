//! Scalar and aggregate functions.
//!
//! `datafusion-ffi` has two problems for RDF Fusion:
//! - It replaces the signature by `user_defined`. RDF Fusion derives the supported encodings from
//!   the signature, so a foreign function would not support any encoding.
//! - It converts the configuration and all types and expands all scalars on each call.
//!
//! The first problem is fixed by transferring the signature separately, the second one by
//! [`FfiKernel`], which is bound to the argument types once.

use crate::compact::{ArrayTemplate, FfiCompactArray};
use crate::context::{FfiPlanContext, PlanContext};
use crate::data::{FfiArray, FfiSchema};
use crate::ffi_object;
use crate::object::FfiResult;
use crate::relabel::{ValueNames, relabel_aggregate, relabel_field, relabel_scalar};
use arrow::array::{Array, ArrayRef};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{ScalarValue, exec_datafusion_err, plan_err};
use datafusion::logical_expr::{
    AggregateUDF, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion_ffi::udaf::FFI_AggregateUDF;
use datafusion_ffi::udf::FFI_ScalarUDF;
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::EncodingName;
use rdf_fusion_encoding::RdfFusionEncodings;
use rdf_fusion_encoding::typed_family::TypedFamilyRef;
use stabby::vec::Vec as SVec;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, RwLock};

pub type ScalarFactory =
    Arc<dyn Fn(&PlanContext) -> DFResult<Arc<ScalarUDF>> + Send + Sync>;
pub type AggregateFactory =
    Arc<dyn Fn(&PlanContext) -> DFResult<Arc<AggregateUDF>> + Send + Sync>;

/// How the host calls foreign scalar functions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CallMode {
    /// Uses `ForeignScalarUDF` of `datafusion-ffi`.
    DataFusionFfi,
    /// Uses [`FfiKernel`].
    Kernel,
}

//
// Signature
//

const ENCODINGS: [EncodingName; 4] = [
    EncodingName::PlainTerm,
    EncodingName::TypedFamily,
    EncodingName::ObjectId,
    EncodingName::String,
];

/// One supported combination of an encoding and an arity.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct FfiSignature {
    /// The index in [`ENCODINGS`] or -1 for functions without arguments.
    encoding: i32,
    /// The number of arguments or -1 if it is variable.
    arity: i32,
}

fn export_signature(
    signature: &TypeSignature,
    encodings: &RdfFusionEncodings,
) -> DFResult<Vec<FfiSignature>> {
    let encoding = |data_type: &DataType| {
        encodings
            .try_get_encoding_name(data_type)
            .and_then(|name| ENCODINGS.iter().position(|other| *other == name))
            .map(|idx| idx as i32)
            .ok_or_else(|| exec_datafusion_err!("{data_type} is not an RDF encoding"))
    };
    let all = |types: &[DataType], arity: i32| {
        types
            .iter()
            .map(|data_type| {
                let encoding = encoding(data_type)?;
                Ok(FfiSignature { encoding, arity })
            })
            .collect::<DFResult<Vec<_>>>()
    };
    match signature {
        TypeSignature::Nullary => Ok(vec![FfiSignature {
            encoding: -1,
            arity: 0,
        }]),
        TypeSignature::Uniform(arity, types) => all(types, *arity as i32),
        TypeSignature::Variadic(types) => all(types, -1),
        TypeSignature::OneOf(inner) => {
            let inner = inner
                .iter()
                .map(|signature| export_signature(signature, encodings))
                .collect::<DFResult<Vec<_>>>()?;
            Ok(inner.concat())
        }
        signature => plan_err!("Unsupported signature: {signature:?}"),
    }
}

fn import_signature(
    signature: &[FfiSignature],
    encodings: &RdfFusionEncodings,
) -> DFResult<TypeSignature> {
    let signatures = signature
        .iter()
        .map(|FfiSignature { encoding, arity }| {
            if *encoding == -1 {
                return Ok(TypeSignature::Nullary);
            }
            let types = encodings.get_data_types(&[ENCODINGS[*encoding as usize]]);
            Ok(match arity {
                -1 => TypeSignature::Variadic(types),
                arity => TypeSignature::Uniform(*arity as usize, types),
            })
        })
        .collect::<DFResult<Vec<_>>>()?;
    Ok(TypeSignature::OneOf(signatures))
}

//
// Kernel
//

#[repr(C)]
#[derive(Debug)]
pub struct FfiDatum {
    array: FfiCompactArray,
    is_scalar: bool,
}

/// A function together with its argument types, i.e., everything that is constant for a query.
#[derive(Clone, Debug)]
pub struct Kernel {
    function: Arc<ScalarUDF>,
    arg_fields: Vec<FieldRef>,
    arg_templates: Vec<ArrayTemplate>,
    return_field: FieldRef,
    config: Arc<ConfigOptions>,
}

ffi_object! {
    FfiKernel for Kernel {
        fn call(
            this,
            args: *mut FfiDatum,
            num_args: usize,
            num_rows: usize,
        ) -> FfiResult<FfiDatum> {
            let args = (0..num_args).map(|idx| {
                // The host has given up the ownership of the arguments.
                unsafe { args.add(idx).read() }
            });
            call_kernel(this, args, num_rows).into()
        }
    }
}

fn call_kernel(
    kernel: &Kernel,
    args: impl Iterator<Item = FfiDatum>,
    number_rows: usize,
) -> DFResult<FfiDatum> {
    let args = args
        .zip(&kernel.arg_templates)
        .map(|(arg, template)| {
            let array = arg.array.into_array(template)?;
            Ok(match arg.is_scalar {
                true => ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?),
                false => ColumnarValue::Array(array),
            })
        })
        .collect::<DFResult<Vec<_>>>()?;
    let result = kernel.function.invoke_with_args(ScalarFunctionArgs {
        args,
        arg_fields: kernel.arg_fields.clone(),
        number_rows,
        return_field: Arc::clone(&kernel.return_field),
        config_options: Arc::clone(&kernel.config),
    })?;
    export_value(&result)
}

fn export_value(value: &ColumnarValue) -> DFResult<FfiDatum> {
    Ok(match value {
        ColumnarValue::Array(array) => FfiDatum {
            array: FfiCompactArray::new(array),
            is_scalar: false,
        },
        ColumnarValue::Scalar(scalar) => FfiDatum {
            array: FfiCompactArray::new(&scalar.to_array()?),
            is_scalar: true,
        },
    })
}

//
// Factories
//

/// The families of the extension have to be known for importing the encodings.
#[derive(Clone)]
pub struct WithFamilies<T> {
    pub inner: T,
    pub families: Arc<[TypedFamilyRef]>,
}

#[derive(Clone, Debug)]
pub struct ExportedScalar {
    function: Arc<ScalarUDF>,
    /// Accepts the names of the host in types, see [`crate::relabel`].
    relabelled: Arc<ScalarUDF>,
    context: PlanContext,
}

ffi_object! {
    FfiScalarFactory for WithFamilies<ScalarFactory> {
        fn create(this, context: FfiPlanContext) -> FfiResult<FfiScalar> {
            context
                .import(&this.families)
                .and_then(|context| {
                    let function = (this.inner)(&context)?;
                    let encodings = context.encodings();
                    let relabelled = relabel_scalar(
                        Arc::clone(&function),
                        encodings,
                        ValueNames::Replace,
                    );
                    Ok(FfiScalar::new(ExportedScalar {
                        function,
                        relabelled,
                        context,
                    }))
                })
                .into()
        }
    }
}

ffi_object! {
    FfiScalar for ExportedScalar {
        fn function(this) -> FfiResult<crate::data::FfiOption<FFI_ScalarUDF>> {
            FfiResult::Ok(crate::data::FfiOption::Some(Arc::clone(&this.relabelled).into()))
        }
        fn signature(this) -> FfiResult<SVec<FfiSignature>> {
            export_signature(
                &this.function.signature().type_signature,
                this.context.encodings(),
            )
                .map(|signature| signature.as_slice().into())
                .into()
        }
        /// Prepares calls for the given argument types.
        fn bind(
            this,
            arg_fields: SVec<FfiSchema>,
            return_field: FfiSchema,
        ) -> FfiResult<FfiKernel> {
            let bind = || {
                // Arrays do not contain names. If the arguments get the names of the extension here,
                // the arrays do not have to be converted.
                let import = |field: &FfiSchema| -> DFResult<FieldRef> {
                    let field = Arc::new(Field::try_from(&field.0)?);
                    Ok(relabel_field(&field, this.context.encodings()))
                };
                let arg_fields =
                    arg_fields.iter().map(import).collect::<DFResult<Vec<_>>>()?;
                Ok(FfiKernel::new(Kernel {
                    function: Arc::clone(&this.function),
                    arg_templates: arg_fields
                        .iter()
                        .map(|field| ArrayTemplate::new(field.data_type()))
                        .collect(),
                    arg_fields,
                    return_field: import(&return_field)?,
                    config: Arc::clone(this.context.environment.config.options()),
                }))
            };
            bind().into()
        }
    }
}

/// Creates the function in the extension and wraps it for the host.
pub fn import_scalar(
    factory: &FfiScalarFactory,
    context: &PlanContext,
    families: &[TypedFamilyRef],
    mode: CallMode,
) -> DFResult<Arc<ScalarUDF>> {
    let context_ffi = FfiPlanContext::new(context, families);
    let scalar = unsafe { (factory.create)(factory, context_ffi) }.into_result()?;
    let function = Option::<FFI_ScalarUDF>::from(
        unsafe { (scalar.function)(&scalar) }.into_result()?,
    )
    .ok_or_else(|| exec_datafusion_err!("The function is missing"))?;
    let signature = unsafe { (scalar.signature)(&scalar) }.into_result()?;
    let inner: Arc<dyn ScalarUDFImpl> = (&function).into();
    let signature = Signature::new(
        import_signature(signature.as_slice(), context.encodings())?,
        inner.signature().volatility,
    );
    let function = Arc::new(ScalarUDF::new_from_impl(ImportedScalar {
        inner,
        scalar,
        signature,
        mode,
        kernel: RwLock::new(None),
    }));
    let names = match mode {
        CallMode::DataFusionFfi => ValueNames::Replace,
        CallMode::Kernel => ValueNames::Keep,
    };
    Ok(relabel_scalar(function, context.encodings(), names))
}

#[derive(Debug)]
struct ImportedScalar {
    inner: Arc<dyn ScalarUDFImpl>,
    scalar: FfiScalar,
    signature: Signature,
    mode: CallMode,
    /// The kernel of the most recent types. SPARQL functions are called with the same types except
    /// for functions that support multiple encodings.
    kernel: RwLock<Option<Arc<BoundKernel>>>,
}

#[derive(Debug)]
struct BoundKernel {
    arg_fields: Vec<FieldRef>,
    return_field: FieldRef,
    return_template: ArrayTemplate,
    kernel: FfiKernel,
}

impl PartialEq for ImportedScalar {
    fn eq(&self, other: &Self) -> bool {
        self.inner.name() == other.inner.name()
            && self.signature == other.signature
            && self.mode == other.mode
    }
}

impl Eq for ImportedScalar {}

impl Hash for ImportedScalar {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.inner.name().hash(state);
    }
}

impl ImportedScalar {
    fn kernel(&self, args: &ScalarFunctionArgs) -> DFResult<Arc<BoundKernel>> {
        let matches = |kernel: &&Arc<BoundKernel>| {
            // Comparing types is cheap, as they share the same reference-counted fields.
            kernel.return_field.data_type() == args.return_field.data_type()
                && kernel.arg_fields.len() == args.arg_fields.len()
                && kernel
                    .arg_fields
                    .iter()
                    .zip(&args.arg_fields)
                    .all(|(lhs, rhs)| Arc::ptr_eq(lhs, rhs) || lhs == rhs)
        };
        if let Some(kernel) = self
            .kernel
            .read()
            .expect("Not poisoned")
            .as_ref()
            .filter(matches)
        {
            return Ok(Arc::clone(kernel));
        }

        let arg_fields = args
            .arg_fields
            .iter()
            .map(|field| Ok(FfiSchema(field.as_ref().try_into()?)))
            .collect::<DFResult<SVec<_>>>()?;
        let return_field = FfiSchema(args.return_field.as_ref().try_into()?);
        let kernel =
            unsafe { (self.scalar.bind)(&self.scalar, arg_fields, return_field) };
        let kernel = Arc::new(BoundKernel {
            arg_fields: args.arg_fields.clone(),
            return_template: ArrayTemplate::new(args.return_field.data_type()),
            return_field: Arc::clone(&args.return_field),
            kernel: kernel.into_result()?,
        });
        *self.kernel.write().expect("Not poisoned") = Some(Arc::clone(&kernel));
        Ok(kernel)
    }
}

impl ScalarUDFImpl for ImportedScalar {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        let arg_fields = arg_types
            .iter()
            .map(|data_type| Arc::new(Field::new("arg", data_type.clone(), true)))
            .collect::<Vec<_>>();
        let scalar_arguments = vec![None; arg_types.len()];
        let field = self.inner.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &scalar_arguments,
        })?;
        Ok(field.data_type().clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DFResult<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if self.mode == CallMode::DataFusionFfi {
            return self.inner.invoke_with_args(args);
        }

        let kernel = self.kernel(&args)?;
        let mut datums = args
            .args
            .iter()
            .map(export_value)
            .collect::<DFResult<Vec<_>>>()?;
        let num_args = datums.len();
        // The extension takes ownership of the elements but not of the allocation.
        unsafe { datums.set_len(0) };
        let result = unsafe {
            (kernel.kernel.call)(
                &kernel.kernel,
                datums.as_mut_ptr(),
                num_args,
                args.number_rows,
            )
        };
        let FfiDatum { array, is_scalar } = result.into_result()?;
        let array: ArrayRef = array.into_array(&kernel.return_template)?;
        if is_scalar {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?));
        }
        if array.len() != args.number_rows {
            return Err(exec_datafusion_err!(
                "The function {} returned {} instead of {} rows",
                self.name(),
                array.len(),
                args.number_rows
            ));
        }
        Ok(ColumnarValue::Array(array))
    }
}

ffi_object! {
    FfiAggregateFactory for WithFamilies<AggregateFactory> {
        fn create(this, context: FfiPlanContext) -> FfiResult<FFI_AggregateUDF> {
            context
                .import(&this.families)
                .and_then(|context| {
                    let function = (this.inner)(&context)?;
                    // Without the adapter, the host would call the extension for each group.
                    Ok(relabel_aggregate(function, context.encodings(), true).into())
                })
                .into()
        }
    }
}

pub fn import_aggregate(
    factory: &FfiAggregateFactory,
    context: &PlanContext,
    families: &[TypedFamilyRef],
) -> DFResult<Arc<AggregateUDF>> {
    let context_ffi = FfiPlanContext::new(context, families);
    let function = unsafe { (factory.create)(factory, context_ffi) }.into_result()?;
    let function: Arc<dyn AggregateUDFImpl> = (&function).into();
    let function = Arc::new(AggregateUDF::new_from_shared_impl(function));
    Ok(relabel_aggregate(function, context.encodings(), false))
}

//
// Text functions for the stable tier
//

/// Wraps a [`TextFunction`](crate::abi::TextFunction). The terms are passed in the string encoding
/// (N-Triples), such that even a C library can read them without knowing any encoding.
pub fn import_text_function(
    name: &str,
    function: crate::abi::TextFunction,
    encodings: &RdfFusionEncodings,
) -> Arc<ScalarUDF> {
    let data_type = encodings.get_data_types(&[EncodingName::String]);
    let signature = TypeSignature::Uniform(function.num_args as usize, data_type.clone());
    Arc::new(ScalarUDF::new_from_impl(ImportedTextFunction {
        name: name.to_owned(),
        function,
        signature: Signature::new(signature, Volatility::Immutable),
        data_type: data_type[0].clone(),
    }))
}

struct ImportedTextFunction {
    name: String,
    function: crate::abi::TextFunction,
    signature: Signature,
    data_type: DataType,
}

impl std::fmt::Debug for ImportedTextFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ImportedTextFunction({})", self.name)
    }
}

impl PartialEq for ImportedTextFunction {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for ImportedTextFunction {}

impl Hash for ImportedTextFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl ScalarUDFImpl for ImportedTextFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DFResult<DataType> {
        Ok(self.data_type.clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let mut arrays = args
            .args
            .iter()
            .map(|arg| Ok(FfiArray::new(&arg.to_array(args.number_rows)?).0))
            .collect::<DFResult<Vec<_>>>()?;
        let mut out = arrow::ffi::FFI_ArrowArray::empty();
        // The function consumes the arguments by calling their release callback, which marks the
        // structs as released.
        let status = unsafe {
            (self.function.call)(
                self.function.private_data,
                args.number_rows as i64,
                arrays.as_mut_ptr(),
                &mut out,
            )
        };
        if status != 0 {
            return Err(exec_datafusion_err!(
                "The function {} failed with status {status}",
                self.name
            ));
        }
        let array = FfiArray(out).into_array(&self.data_type)?;
        // The data comes from an untrusted language, so its offsets and UTF-8 are validated.
        array.to_data().validate_full()?;
        if array.len() != args.number_rows {
            return Err(exec_datafusion_err!("Unexpected number of rows"));
        }
        Ok(ColumnarValue::Array(array))
    }
}
