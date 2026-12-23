use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::physical_plan::Accumulator;
use datafusion::scalar::ScalarValue;
use indexmap::IndexSet;
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::typed_family::{TypedFamilyEncodingRef, TypedFamilyId};
use rdf_fusion_encoding::{EncodingScalar, TermEncoding};
use std::sync::Arc;

/// Evaluates a `TypedFamilyEncoding` aggregate with `DISTINCT` by passing each distinct value once
/// to the [`Accumulator`] of the aggregate without `DISTINCT`.
///
/// Any value whose outer union type id does not match `expected_family` (including unbound / null
/// values) immediately transitions the accumulator into a permanent error state: accumulated values
/// are dropped, subsequent batches and merges are ignored, and `evaluate` returns unbound.
///
/// The state is the list of distinct values, as partitions may share values. An error state is
/// propagated as a single-element list containing the null scalar.
#[derive(Debug)]
pub(crate) struct DistinctTypedFamilyAccumulator {
    inner: Box<dyn Accumulator>,
    encoding: TypedFamilyEncodingRef,
    expected_type_id: i8,
    has_error: bool,
    /// The distinct values in the order of their first occurrence.
    values: IndexSet<ScalarValue>,
}

impl DistinctTypedFamilyAccumulator {
    /// Creates a new [`DistinctTypedFamilyAccumulator`] for an aggregate with a single argument
    /// encoded with `encoding` that only accepts values from `expected_family`.
    pub fn new(
        inner: Box<dyn Accumulator>,
        encoding: TypedFamilyEncodingRef,
        expected_family: TypedFamilyId,
    ) -> Self {
        let expected_type_id = encoding
            .find_typed_family_type_id(expected_family)
            .expect("Expected family should always be present");
        Self {
            inner,
            encoding,
            expected_type_id,
            has_error: false,
            values: IndexSet::new(),
        }
    }

    /// Returns the field of the state for an aggregate with the given name.
    pub fn state_field(name: &str, input_type: &DataType) -> Arc<Field> {
        let values = Field::new_list_field(input_type.clone(), true);
        Arc::new(Field::new_list(
            format_state_name(name, "distinct"),
            values,
            true,
        ))
    }

    fn set_error(&mut self) {
        self.has_error = true;
        self.values.clear();
        self.values.shrink_to_fit();
    }
}

impl Accumulator for DistinctTypedFamilyAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        if self.has_error || values.is_empty() {
            return Ok(());
        }

        let array = self.encoding.try_new_array(Arc::clone(&values[0]))?;
        if array
            .type_ids()
            .iter()
            .any(|&tid| tid != self.expected_type_id)
        {
            self.set_error();
            return Ok(());
        }

        for row in 0..values[0].len() {
            let mut value = ScalarValue::try_from_array(&values[0], row)?;
            if !self.values.contains(&value) {
                // Do not keep the entire batch alive.
                value.compact();
                self.values.insert(value);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        if self.has_error {
            return Ok(self.encoding.create_scalar_null().into_scalar_value());
        }

        if !self.values.is_empty() {
            let values = ScalarValue::iter_to_array(std::mem::take(&mut self.values))?;
            self.inner.update_batch(&[values])?;
        }
        self.inner.evaluate()
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.inner.size()
            + self.values.iter().map(ScalarValue::size).sum::<usize>()
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        let values = if self.has_error {
            vec![self.encoding.create_scalar_null().into_scalar_value()]
        } else {
            std::mem::take(&mut self.values)
                .into_iter()
                .collect::<Vec<_>>()
        };
        let list = ScalarValue::new_list_nullable(&values, self.encoding.data_type());
        Ok(vec![ScalarValue::List(list)])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        if self.has_error || states.is_empty() {
            return Ok(());
        }

        for values in states[0].as_list::<i32>().iter().flatten() {
            self.update_batch(&[values])?;
            if self.has_error {
                break;
            }
        }
        Ok(())
    }
}
