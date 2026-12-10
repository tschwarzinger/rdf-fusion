use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::datatypes::{DataType, UnionMode};
use datafusion::logical_expr::{AggregateUDF, Volatility, create_udaf};
use datafusion::physical_plan::Accumulator;
use datafusion::scalar::ScalarValue;
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::typed_family::{
    FamilyComparator, TypedFamilyEncoding, TypedFamilyEncodingRef,
};
use rdf_fusion_encoding::{EncodingScalar, TermEncoding};
use std::cmp::Ordering;
use std::sync::Arc;

pub fn max_typed_family(encoding: TypedFamilyEncodingRef) -> AggregateUDF {
    create_min_max_udf(encoding, "MAX", MinMaxOperator::Max)
}

pub fn min_typed_family(encoding: TypedFamilyEncodingRef) -> AggregateUDF {
    create_min_max_udf(encoding, "MIN", MinMaxOperator::Min)
}

fn create_min_max_udf(
    encoding: TypedFamilyEncodingRef,
    name: &str,
    operator: MinMaxOperator,
) -> AggregateUDF {
    let data_type = encoding.data_type().clone();
    create_udaf(
        name,
        vec![data_type.clone()],
        Arc::new(data_type.clone()),
        Volatility::Immutable,
        Arc::new(move |_| {
            Ok(Box::new(SparqlMinMaxAccumulator::new(
                Arc::clone(&encoding),
                operator,
            )))
        }),
        Arc::new(vec![DataType::Boolean, data_type]),
    )
}

/// Defines the operator of [`SparqlMinMaxAccumulator`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum MinMaxOperator {
    Min,
    Max,
}

impl MinMaxOperator {
    /// Determines if the `new` value is "better" (more extreme) than the `current` value
    /// based on the ordering of `new.cmp(&current)`.
    #[inline(always)]
    fn is_better(self, cmp: Ordering) -> bool {
        match self {
            MinMaxOperator::Min => cmp == Ordering::Less,
            MinMaxOperator::Max => cmp == Ordering::Greater,
        }
    }
}

/// Current state of [`SparqlMinMaxAccumulator`].
#[derive(Debug)]
enum MinMaxState {
    Empty,
    Error,
    /// Current extreme family type id and a 1-element slice of that family's child [`ArrayRef`].
    Value {
        type_id: i8,
        value: ArrayRef,
    },
}

#[derive(Debug)]
struct SparqlMinMaxAccumulator {
    encoding: TypedFamilyEncodingRef,
    operator: MinMaxOperator,
    state: MinMaxState,
}

impl SparqlMinMaxAccumulator {
    /// Creates a new [`SparqlMinMaxAccumulator`].
    pub fn new(encoding: TypedFamilyEncodingRef, operator: MinMaxOperator) -> Self {
        Self {
            encoding,
            operator,
            state: MinMaxState::Empty,
        }
    }

    /// Encodes the current extreme as a [`ScalarValue`].
    fn encode_extreme(&self) -> DFResult<ScalarValue> {
        match &self.state {
            MinMaxState::Empty | MinMaxState::Error => {
                Ok(self.encoding.create_scalar_null().into_scalar_value())
            }
            MinMaxState::Value { type_id, value } => {
                let inner = ScalarValue::try_from_array(value, 0)?;
                Ok(ScalarValue::Union(
                    Some((*type_id, Box::new(inner))),
                    self.encoding.union_fields().clone(),
                    UnionMode::Dense,
                ))
            }
        }
    }

    fn update_from_array(
        &mut self,
        values: &ArrayRef,
        opt_filter: Option<&BooleanArray>,
    ) -> DFResult<()> {
        if values.is_empty() || matches!(self.state, MinMaxState::Error) {
            return Ok(());
        }

        let arr = self.encoding.try_new_array(Arc::clone(values))?;
        let union_array = arr.inner().as_union();
        let type_ids = union_array.type_ids();
        let offsets = union_array.offsets().expect("Dense union");
        let filter =
            opt_filter.filter(|f| !(f.null_count() == 0 && f.true_count() == f.len()));

        // Pass 1: detect Null (error) and find the most extreme family type_id in this batch.
        let mut best_tid: Option<i8> = None;
        for row_idx in 0..values.len() {
            if let Some(f) = filter
                && !(f.is_valid(row_idx) && f.value(row_idx))
            {
                continue;
            }
            let tid = type_ids[row_idx];
            if tid == TypedFamilyEncoding::NULL_TYPE_ID {
                self.state = MinMaxState::Error;
                return Ok(());
            }
            best_tid = match best_tid {
                None => Some(tid),
                Some(cur) if self.operator.is_better(tid.cmp(&cur)) => Some(tid),
                Some(cur) => Some(cur),
            };
        }

        let Some(best_tid) = best_tid else {
            return Ok(());
        };

        // Skip entire batch if its best family cannot beat the currently stored family.
        if let MinMaxState::Value { type_id, .. } = self.state {
            let type_cmp = best_tid.cmp(&type_id);
            if type_cmp != Ordering::Equal && !self.operator.is_better(type_cmp) {
                return Ok(());
            }
        }

        // Pass 2: find the winning offset within `best_tid` with at most one comparator call.
        let child = union_array.child(best_tid);
        let family = &self.encoding.type_families()[best_tid as usize];
        let mut best_offset: Option<usize> = None;
        let mut comparator: Option<Option<FamilyComparator>> = None;

        for row_idx in 0..values.len() {
            if type_ids[row_idx] != best_tid {
                continue;
            }
            if let Some(f) = filter
                && !(f.is_valid(row_idx) && f.value(row_idx))
            {
                continue;
            }
            let offset = offsets[row_idx] as usize;
            match best_offset {
                None => best_offset = Some(offset),
                Some(cur_offset) => {
                    let comp = comparator.get_or_insert_with(|| {
                        family.comparator(Arc::clone(child), Arc::clone(child))
                    });
                    if let Some(c) = comp
                        && let Some(cmp) = c(offset, cur_offset)
                        && self.operator.is_better(cmp)
                    {
                        best_offset = Some(offset);
                    }
                }
            }
        }

        let best_offset = best_offset.expect("best_tid had at least one matching row");

        // Compare against currently stored extreme if in the same family.
        if let MinMaxState::Value {
            type_id: cur_tid,
            value: cur_arr,
        } = &self.state
            && *cur_tid == best_tid
        {
            let is_better = family
                .comparator(Arc::clone(child), Arc::clone(cur_arr))
                .and_then(|c| c(best_offset, 0))
                .is_some_and(|cmp| self.operator.is_better(cmp));
            if !is_better {
                return Ok(());
            }
        }

        self.state = MinMaxState::Value {
            type_id: best_tid,
            value: child.slice(best_offset, 1),
        };
        Ok(())
    }
}

impl Accumulator for SparqlMinMaxAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        if values.is_empty() {
            return Ok(());
        }
        self.update_from_array(&values[0], None)
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        self.encode_extreme()
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        let executed_once = !matches!(self.state, MinMaxState::Empty);
        Ok(vec![
            ScalarValue::Boolean(Some(executed_once)),
            self.encode_extreme()?,
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        if states.is_empty() {
            return Ok(());
        }
        let executed_once = states[0].as_boolean();
        self.update_from_array(&states[1], Some(executed_once))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::evaluate_aggregate_for_test;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::util::pretty::pretty_format_columns;
    use insta::assert_snapshot;
    use rdf_fusion_encoding::EncodingArray;
    use rdf_fusion_encoding::typed_family::{
        NumericFamily, NumericFamilyArray, StringFamily, StringFamilyArray, TypedFamily,
        TypedFamilyArray, TypedFamilyArrayBuilder, TypedFamilyEncoding,
    };
    use std::sync::Arc;

    #[tokio::test]
    async fn test_max_typed_family() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let values = NumericFamilyArray::new_integers(Int64Array::from(vec![1, 3, 2]));
        let typed_array = encoding.create_array_from_family(values)?;

        assert_snapshot!(
            run_test(MinMaxOperator::Max, typed_array).await,
            @"
        +----------------------------------+
        | MAX(?table?.a)                   |
        +----------------------------------+
        | {rdf-fusion.numeric={integer=3}} |
        +----------------------------------+");

        Ok(())
    }

    #[tokio::test]
    async fn test_min_typed_family() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let values = NumericFamilyArray::new_integers(Int64Array::from(vec![1, 3, 2]));
        let typed_array = encoding.create_array_from_family(values)?;

        assert_snapshot!(
            run_test(MinMaxOperator::Min, typed_array).await,
            @r"
        +----------------------------------+
        | MIN(?table?.a)                   |
        +----------------------------------+
        | {rdf-fusion.numeric={integer=1}} |
        +----------------------------------+
        ");

        Ok(())
    }

    #[tokio::test]
    async fn test_max_typed_family_with_nulls() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let values = NumericFamilyArray::new_integers(Int64Array::from(vec![
            Some(1),
            None,
            Some(2),
        ]));
        let typed_array = encoding.create_array_from_family(values)?;

        assert_snapshot!(
            run_test(MinMaxOperator::Max, typed_array).await,
            @r"
        +--------------------+
        | MAX(?table?.a)     |
        +--------------------+
        | {rdf-fusion.null=} |
        +--------------------+
        ");

        Ok(())
    }

    #[tokio::test]
    async fn test_min_empty_batch() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let typed_array = encoding.create_null_array(0)?;

        assert_snapshot!(
            run_test(MinMaxOperator::Max, typed_array).await,
            @r"
        +--------------------+
        | MAX(?table?.a)     |
        +--------------------+
        | {rdf-fusion.null=} |
        +--------------------+
        "
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_cross_family_sorting() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());

        let numeric_values =
            NumericFamilyArray::new_integers(Int64Array::from(vec![10, 20]));
        let string_values =
            StringFamilyArray::new_simple(StringArray::from(vec!["apple", "zebra"]));

        let numeric_tid = encoding
            .find_typed_family_type_id(NumericFamily::FAMILY_ID)
            .unwrap();
        let string_tid = encoding
            .find_typed_family_type_id(StringFamily::FAMILY_ID)
            .unwrap();
        let typed_array = TypedFamilyArrayBuilder::new(
            encoding,
            vec![numeric_tid, string_tid, numeric_tid, string_tid],
            vec![0, 0, 1, 1],
        )?
        .with_family_array(Some(numeric_values))?
        .with_family_array(Some(string_values))?
        .finish()?;

        assert_snapshot!(
            run_test(MinMaxOperator::Min, typed_array).await,
            @r"
        +-------------------------------------------------+
        | MIN(?table?.a)                                  |
        +-------------------------------------------------+
        | {rdf-fusion.strings={value: apple, language: }} |
        +-------------------------------------------------+
        "
        );

        Ok(())
    }

    #[test]
    fn test_accumulator_merge_and_sliced_array() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let values =
            NumericFamilyArray::new_integers(Int64Array::from(vec![100, 10, 20, 1]));
        let typed = encoding.create_array_from_family(values)?.into_array_ref();
        // Slice to [10, 20]
        let sliced = typed.slice(1, 2);

        let mut part1 =
            SparqlMinMaxAccumulator::new(Arc::clone(&encoding), MinMaxOperator::Min);
        part1.update_batch(&[sliced])?;

        // Merge an empty partition state (executed_once = false) and part1's state
        let mut empty_part =
            SparqlMinMaxAccumulator::new(Arc::clone(&encoding), MinMaxOperator::Min);
        let empty_state = empty_part.state()?;
        let state1 = part1.state()?;

        let mut final_acc =
            SparqlMinMaxAccumulator::new(Arc::clone(&encoding), MinMaxOperator::Min);
        for state in [empty_state, state1] {
            let state_arrays: Vec<ArrayRef> = state
                .into_iter()
                .map(|s| s.to_array_of_size(1).unwrap())
                .collect();
            final_acc.merge_batch(&state_arrays)?;
        }

        let result = final_acc.evaluate()?.to_array_of_size(1)?;
        assert_snapshot!(
            pretty_format_columns("result", &[result])?,
            @"
        +-----------------------------------+
        | result                            |
        +-----------------------------------+
        | {rdf-fusion.numeric={integer=10}} |
        +-----------------------------------+
        "
        );
        Ok(())
    }

    /// Executes the test and returns the serialized DataFrame.
    async fn run_test(op: MinMaxOperator, typed_array: TypedFamilyArray) -> String {
        let udf = match op {
            MinMaxOperator::Min => min_typed_family(Arc::clone(typed_array.encoding())),
            MinMaxOperator::Max => max_typed_family(Arc::clone(typed_array.encoding())),
        };
        let df = evaluate_aggregate_for_test(typed_array.into_array_ref(), Arc::new(udf));
        df.to_string().await.unwrap()
    }
}
