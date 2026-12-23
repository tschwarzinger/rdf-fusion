use datafusion::arrow::array::{ArrayRef, new_empty_array};
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{EmitTo, GroupsAccumulator};
use datafusion::physical_plan::Accumulator;
use datafusion::scalar::ScalarValue;
use rdf_fusion_common::DFResult;
use std::fmt::Debug;

/// Evaluates an aggregate without `GROUP BY` with its [`GroupsAccumulator`] by putting all rows into
/// a single group. Thus, an aggregate does not need a separate [`Accumulator`].
///
/// This is the counterpart to DataFusion's `GroupsAccumulatorAdapter`.
#[derive(Debug)]
pub(crate) struct UngroupedAccumulator<G> {
    inner: G,
    /// The group of each row. Always zero, and only kept to reuse the allocation.
    group_indices: Vec<usize>,
}

impl<G: GroupsAccumulator> UngroupedAccumulator<G> {
    /// Creates a new [`UngroupedAccumulator`] for an aggregate with a single argument of the given
    /// `input_type`.
    pub fn try_new(mut inner: G, input_type: &DataType) -> DFResult<Self> {
        // Creates the group, as the aggregate also has a result if there are no rows.
        inner.update_batch(&[new_empty_array(input_type)], &[], None, 1)?;
        Ok(Self {
            inner,
            group_indices: Vec::new(),
        })
    }
}

impl<G: GroupsAccumulator + Debug + Sync> Accumulator for UngroupedAccumulator<G> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        self.group_indices.resize(values[0].len(), 0);
        self.inner
            .update_batch(values, &self.group_indices, None, 1)
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        let result = self.inner.evaluate(EmitTo::All)?;
        ScalarValue::try_from_array(&result, 0)
    }

    fn size(&self) -> usize {
        self.inner.size() + self.group_indices.capacity() * size_of::<usize>()
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        let state = self.inner.state(EmitTo::All)?;
        state
            .iter()
            .map(|field| ScalarValue::try_from_array(field, 0))
            .collect()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        self.group_indices.resize(states[0].len(), 0);
        self.inner.merge_batch(states, &self.group_indices, 1)
    }
}
