//! Replaces the names of custom typed families in Arrow types.
//!
//! The id of a [`TypedFamily`](rdf_fusion_encoding::typed_family::TypedFamily) is a constant and
//! part of the Arrow type (as the name of a union field). The placeholder of a foreign family
//! therefore has another name than the family itself, although the layout is the same. The wrappers in
//! this module convert between both names. They are only used if a custom family exists and become
//! obsolete once RDF Fusion allows families whose id is known at runtime.

use arrow::array::{Array, ArrayRef, BooleanArray, make_array};
use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, EmitTo,
    GroupsAccumulator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature,
};
use datafusion::physical_expr::{
    GroupsAccumulatorAdapter, PhysicalExpr, PhysicalSortExpr,
};
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::typed_family::TypedFamilyId;
use rdf_fusion_encoding::{RdfFusionEncodings, TermEncoding};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// Whether the names of the families can differ between two libraries.
pub fn has_custom_families(encodings: &RdfFusionEncodings) -> bool {
    let families = encodings.typed_family().type_families();
    families
        .iter()
        .any(|family| matches!(family.family_id(), TypedFamilyId::Extension(_)))
}

/// Compares the layout and ignores the names of the fields at the top level.
fn has_same_layout(lhs: &DataType, rhs: &DataType) -> bool {
    match (lhs, rhs) {
        (DataType::Union(lhs, lhs_mode), DataType::Union(rhs, rhs_mode)) => {
            lhs_mode == rhs_mode
                && lhs.len() == rhs.len()
                && lhs.iter().zip(rhs.iter()).all(|((l_id, l), (r_id, r))| {
                    l_id == r_id && l.data_type() == r.data_type()
                })
        }
        _ => false,
    }
}

/// Knows the names of one library.
#[derive(Clone, Debug)]
struct Labels(RdfFusionEncodings);

impl Labels {
    fn data_type(&self, data_type: &DataType) -> DataType {
        let own = self.0.typed_family().data_type();
        match has_same_layout(data_type, own) {
            true => own.clone(),
            false => data_type.clone(),
        }
    }

    fn field(&self, field: &FieldRef) -> FieldRef {
        let data_type = self.data_type(field.data_type());
        Arc::new(Field::clone(field).with_data_type(data_type))
    }

    fn array(&self, array: &ArrayRef) -> DFResult<ArrayRef> {
        relabel_array(array, self.data_type(array.data_type()))
    }

    fn scalar(&self, scalar: &ScalarValue) -> DFResult<ScalarValue> {
        if !matches!(scalar, ScalarValue::Union(..)) {
            return Ok(scalar.clone());
        }
        ScalarValue::try_from_array(&self.array(&scalar.to_array()?)?, 0)
    }

    fn value(&self, value: ColumnarValue) -> DFResult<ColumnarValue> {
        Ok(match value {
            ColumnarValue::Array(array) => ColumnarValue::Array(self.array(&array)?),
            ColumnarValue::Scalar(scalar) => ColumnarValue::Scalar(self.scalar(&scalar)?),
        })
    }

    fn arrays(&self, arrays: &[ArrayRef]) -> DFResult<Vec<ArrayRef>> {
        arrays.iter().map(|array| self.array(array)).collect()
    }
}

fn relabel_array(array: &ArrayRef, data_type: DataType) -> DFResult<ArrayRef> {
    if data_type == *array.data_type() {
        return Ok(Arc::clone(array));
    }
    let data = array.to_data().into_builder().data_type(data_type);
    // Only the names have changed.
    Ok(make_array(unsafe { data.build_unchecked() }))
}

/// Replaces the names in the type of the field by those of `encodings`.
pub fn relabel_field(field: &FieldRef, encodings: &RdfFusionEncodings) -> FieldRef {
    match has_custom_families(encodings) {
        true => Labels(encodings.clone()).field(field),
        false => Arc::clone(field),
    }
}

/// Whether the names in the values (and not only in the types) are replaced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueNames {
    Replace,
    /// The function accepts any names and returns the announced type.
    Keep,
}

/// Wraps `function` such that its arguments and results use the names of `encodings`.
pub fn relabel_scalar(
    function: Arc<ScalarUDF>,
    encodings: &RdfFusionEncodings,
    values: ValueNames,
) -> Arc<ScalarUDF> {
    if !has_custom_families(encodings) {
        return function;
    }
    Arc::new(ScalarUDF::new_from_impl(RelabelledScalar {
        inner: function,
        labels: Labels(encodings.clone()),
        values,
    }))
}

/// Wraps `function` such that its arguments and results use the names of `encodings`.
///
/// `with_groups` adds a [`GroupsAccumulator`] to functions that only have an [`Accumulator`].
pub fn relabel_aggregate(
    function: Arc<AggregateUDF>,
    encodings: &RdfFusionEncodings,
    with_groups: bool,
) -> Arc<AggregateUDF> {
    if !has_custom_families(encodings) && !with_groups {
        return function;
    }
    Arc::new(AggregateUDF::new_from_impl(RelabelledAggregate {
        signature: Signature::user_defined(function.signature().volatility),
        inner: function,
        labels: Labels(encodings.clone()),
        with_groups,
    }))
}

macro_rules! compare_by_inner {
    ($type:ty) => {
        impl PartialEq for $type {
            fn eq(&self, other: &Self) -> bool {
                self.inner == other.inner
            }
        }

        impl Eq for $type {}

        impl Hash for $type {
            fn hash<H: Hasher>(&self, state: &mut H) {
                self.inner.hash(state);
            }
        }
    };
}

#[derive(Debug)]
struct RelabelledScalar {
    inner: Arc<ScalarUDF>,
    labels: Labels,
    values: ValueNames,
}

compare_by_inner!(RelabelledScalar);

impl ScalarUDFImpl for RelabelledScalar {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        let types = arg_types.iter().map(|t| self.labels.data_type(t));
        let result = self.inner.return_type(&types.collect::<Vec<_>>())?;
        Ok(self.labels.data_type(&result))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DFResult<Vec<DataType>> {
        let types = arg_types.iter().map(|t| self.labels.data_type(t));
        let result = self.inner.coerce_types(&types.collect::<Vec<_>>())?;
        Ok(result.iter().map(|t| self.labels.data_type(t)).collect())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> DFResult<FieldRef> {
        let arg_fields = args.arg_fields.iter().map(|field| self.labels.field(field));
        let result = self.inner.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields.collect::<Vec<_>>(),
            scalar_arguments: args.scalar_arguments,
        })?;
        Ok(self.labels.field(&result))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if self.values == ValueNames::Keep {
            return self.inner.invoke_with_args(args);
        }
        // The names that the caller has announced. `datafusion-ffi` checks this in debug builds.
        let return_type = args.return_field.data_type().clone();
        let result = self.inner.invoke_with_args(ScalarFunctionArgs {
            args: args
                .args
                .into_iter()
                .map(|arg| self.labels.value(arg))
                .collect::<DFResult<_>>()?,
            arg_fields: args
                .arg_fields
                .iter()
                .map(|field| self.labels.field(field))
                .collect(),
            number_rows: args.number_rows,
            return_field: self.labels.field(&args.return_field),
            config_options: args.config_options,
        })?;
        if !has_same_layout(&result.data_type(), &return_type) {
            return Ok(result);
        }
        Ok(match result {
            ColumnarValue::Array(array) => {
                ColumnarValue::Array(relabel_array(&array, return_type)?)
            }
            ColumnarValue::Scalar(scalar) => {
                let array = relabel_array(&scalar.to_array()?, return_type)?;
                ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?)
            }
        })
    }
}

#[derive(Debug)]
struct RelabelledAggregate {
    inner: Arc<AggregateUDF>,
    signature: Signature,
    labels: Labels,
    with_groups: bool,
}

compare_by_inner!(RelabelledAggregate);

impl RelabelledAggregate {
    fn call<R>(
        &self,
        args: AccumulatorArgs<'_>,
        f: impl FnOnce(AccumulatorArgs<'_>) -> R,
    ) -> R {
        let expr_fields = args
            .expr_fields
            .iter()
            .map(|field| self.labels.field(field));
        f(AccumulatorArgs {
            return_field: self.labels.field(&args.return_field),
            expr_fields: &expr_fields.collect::<Vec<_>>(),
            ..args
        })
    }
}

impl AggregateUDFImpl for RelabelledAggregate {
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
        let types = arg_types.iter().map(|t| self.labels.data_type(t));
        let result = self.inner.return_type(&types.collect::<Vec<_>>())?;
        Ok(self.labels.data_type(&result))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DFResult<Vec<DataType>> {
        // The signature contains the types of the other library.
        let fields = arg_types
            .iter()
            .map(|t| Arc::new(Field::new("arg", self.labels.data_type(t), true)))
            .collect::<Vec<_>>();
        let result = fields_with_udf(&fields, self.inner.as_ref())?;
        // DataFusion cannot cast between unions, so the names of the caller are retained.
        Ok(result
            .iter()
            .zip(arg_types)
            .map(
                |(field, arg)| match has_same_layout(field.data_type(), arg) {
                    true => arg.clone(),
                    false => field.data_type().clone(),
                },
            )
            .collect())
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> DFResult<FieldRef> {
        let arg_fields = arg_fields.iter().map(|field| self.labels.field(field));
        let result = self.inner.return_field(&arg_fields.collect::<Vec<_>>())?;
        Ok(self.labels.field(&result))
    }

    fn state_fields(&self, args: StateFieldsArgs<'_>) -> DFResult<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn accumulator(&self, args: AccumulatorArgs<'_>) -> DFResult<Box<dyn Accumulator>> {
        Ok(Box::new(RelabelledAccumulator {
            inner: self.call(args, |args| self.inner.accumulator(args))?,
            labels: self.labels.clone(),
        }))
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs<'_>) -> bool {
        self.with_groups
            || self.call(args, |args| self.inner.groups_accumulator_supported(args))
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs<'_>,
    ) -> DFResult<Box<dyn GroupsAccumulator>> {
        let inner = self.call(args, |args| {
            let is_supported = self.inner.groups_accumulator_supported(args.clone());
            if is_supported || !self.with_groups {
                return self.inner.create_groups_accumulator(args);
            }
            let function = Arc::clone(&self.inner);
            let args = OwnedArgs::new(&args);
            let factory = move || function.accumulator(args.borrow());
            Ok(Box::new(GroupsAccumulatorAdapter::new(factory)) as _)
        })?;
        Ok(Box::new(RelabelledGroupsAccumulator {
            inner,
            labels: self.labels.clone(),
        }))
    }
}

/// [`AccumulatorArgs`] without references.
struct OwnedArgs {
    return_field: FieldRef,
    schema: Schema,
    ignore_nulls: bool,
    order_bys: Vec<PhysicalSortExpr>,
    is_reversed: bool,
    name: String,
    is_distinct: bool,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    expr_fields: Vec<FieldRef>,
}

impl OwnedArgs {
    fn new(args: &AccumulatorArgs<'_>) -> Self {
        Self {
            return_field: Arc::clone(&args.return_field),
            schema: args.schema.clone(),
            ignore_nulls: args.ignore_nulls,
            order_bys: args.order_bys.to_vec(),
            is_reversed: args.is_reversed,
            name: args.name.to_owned(),
            is_distinct: args.is_distinct,
            exprs: args.exprs.to_vec(),
            expr_fields: args.expr_fields.to_vec(),
        }
    }

    fn borrow(&self) -> AccumulatorArgs<'_> {
        AccumulatorArgs {
            return_field: Arc::clone(&self.return_field),
            schema: &self.schema,
            ignore_nulls: self.ignore_nulls,
            order_bys: &self.order_bys,
            is_reversed: self.is_reversed,
            name: &self.name,
            is_distinct: self.is_distinct,
            exprs: &self.exprs,
            expr_fields: &self.expr_fields,
        }
    }
}

struct RelabelledGroupsAccumulator {
    inner: Box<dyn GroupsAccumulator>,
    labels: Labels,
}

impl GroupsAccumulator for RelabelledGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> DFResult<()> {
        let values = self.labels.arrays(values)?;
        self.inner
            .update_batch(&values, group_indices, opt_filter, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> DFResult<ArrayRef> {
        self.labels.array(&self.inner.evaluate(emit_to)?)
    }

    fn state(&mut self, emit_to: EmitTo) -> DFResult<Vec<ArrayRef>> {
        self.inner.state(emit_to)
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.inner
            .merge_batch(values, group_indices, total_num_groups)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> DFResult<Vec<ArrayRef>> {
        self.inner
            .convert_to_state(&self.labels.arrays(values)?, opt_filter)
    }

    fn size(&self) -> usize {
        self.inner.size()
    }
}

struct RelabelledAccumulator {
    inner: Box<dyn Accumulator>,
    labels: Labels,
}

impl std::fmt::Debug for RelabelledAccumulator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RelabelledAccumulator")
    }
}

impl Accumulator for RelabelledAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        self.inner.update_batch(&self.labels.arrays(values)?)
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        self.labels.scalar(&self.inner.evaluate()?)
    }

    fn size(&self) -> usize {
        self.inner.size()
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        self.inner.state()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        self.inner.merge_batch(states)
    }
}
