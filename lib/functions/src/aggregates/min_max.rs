use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBufferBuilder, UInt32Array, UnionArray,
};
use datafusion::arrow::compute::{interleave, prep_null_mask_filter, take};
use datafusion::arrow::datatypes::{DataType, Field, UnionMode};
use datafusion::common::HashMap;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};
use datafusion::physical_plan::Accumulator;
use datafusion::scalar::ScalarValue;
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::typed_family::{
    FamilyComparator, TypedFamilyEncoding, TypedFamilyEncodingRef, TypedFamilyRef,
};
use rdf_fusion_encoding::{EncodingArray, EncodingScalar, TermEncoding};
use std::cmp::Ordering;
use std::sync::Arc;

pub fn max_typed_family(encoding: TypedFamilyEncodingRef) -> AggregateUDF {
    AggregateUDF::new_from_impl(SparqlMinMaxUDAF::new(encoding, MinMaxOperator::Max))
}

pub fn min_typed_family(encoding: TypedFamilyEncodingRef) -> AggregateUDF {
    AggregateUDF::new_from_impl(SparqlMinMaxUDAF::new(encoding, MinMaxOperator::Min))
}

/// The SPARQL `MIN` and `MAX` aggregate functions.
///
/// The state consists of two fields: a boolean that indicates whether the accumulator has seen
/// any value (including errors) and the current extreme (`NULL` if there is none or an error
/// occurred).
#[derive(Debug, Clone, PartialEq, Eq)]
struct SparqlMinMaxUDAF {
    signature: Signature,
    encoding: TypedFamilyEncodingRef,
    operator: MinMaxOperator,
}

// The signature is derived from the other fields and expensive to hash.
impl std::hash::Hash for SparqlMinMaxUDAF {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.encoding.hash(state);
        self.operator.hash(state);
    }
}

impl SparqlMinMaxUDAF {
    fn new(encoding: TypedFamilyEncodingRef, operator: MinMaxOperator) -> Self {
        let data_type = encoding.data_type().clone();
        Self {
            signature: Signature::exact(vec![data_type], Volatility::Immutable),
            encoding,
            operator,
        }
    }
}

impl AggregateUDFImpl for SparqlMinMaxUDAF {
    fn name(&self) -> &str {
        match self.operator {
            MinMaxOperator::Min => "MIN",
            MinMaxOperator::Max => "MAX",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(self.encoding.data_type().clone())
    }

    fn accumulator(&self, _acc_args: AccumulatorArgs) -> DFResult<Box<dyn Accumulator>> {
        Ok(Box::new(SparqlMinMaxAccumulator::new(
            Arc::clone(&self.encoding),
            self.operator,
        )))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DFResult<Vec<Arc<Field>>> {
        Ok(vec![
            Arc::new(Field::new(
                format_state_name(args.name, "executed_once"),
                DataType::Boolean,
                true,
            )),
            Arc::new(Field::new(
                format_state_name(args.name, "value"),
                self.encoding.data_type().clone(),
                true,
            )),
        ])
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(
        &self,
        _args: AccumulatorArgs,
    ) -> DFResult<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(SparqlMinMaxGroupsAccumulator::new(
            Arc::clone(&self.encoding),
            self.operator,
        )))
    }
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

/// Compares the terms of two typed family union arrays in SPARQL order.
///
/// Terms of different families are ordered by their type id. Terms within a family are compared
/// with the family's comparator, which is created lazily and cached for the array pair.
struct TermComparator<'a> {
    families: &'a [TypedFamilyRef],
    lhs: &'a UnionArray,
    rhs: &'a UnionArray,
    comparators: Vec<Option<Option<FamilyComparator>>>,
}

impl<'a> TermComparator<'a> {
    fn new(
        families: &'a [TypedFamilyRef],
        lhs: &'a UnionArray,
        rhs: &'a UnionArray,
    ) -> Self {
        Self {
            families,
            lhs,
            rhs,
            comparators: (0..families.len()).map(|_| None).collect(),
        }
    }

    /// Compares the term at `lhs_idx` with the term at `rhs_idx`. Returns `None` if the terms are
    /// incomparable.
    fn compare(&mut self, lhs_idx: usize, rhs_idx: usize) -> Option<Ordering> {
        let lhs_tid = self.lhs.type_id(lhs_idx);
        let rhs_tid = self.rhs.type_id(rhs_idx);
        if lhs_tid != rhs_tid {
            return Some(lhs_tid.cmp(&rhs_tid));
        }

        let (families, lhs, rhs) = (self.families, self.lhs, self.rhs);
        let comparator = self.comparators[lhs_tid as usize].get_or_insert_with(|| {
            families[lhs_tid as usize].comparator(
                Arc::clone(lhs.child(lhs_tid)),
                Arc::clone(rhs.child(lhs_tid)),
            )
        });
        comparator
            .as_ref()
            .and_then(|c| c(lhs.value_offset(lhs_idx), rhs.value_offset(rhs_idx)))
    }
}

/// The state of a single group in [`SparqlMinMaxGroupsAccumulator`].
#[derive(Debug, Clone, Copy)]
enum GroupState {
    /// The group has not seen any value.
    Empty,
    /// The group has seen an unbound value or an error.
    Error,
    /// The current extreme is the `row`-th term of the `chunk`-th retained array.
    Value { chunk: u32, row: u32 },
}

/// Marks groups without a candidate in the current batch.
const NO_ROW: u32 = u32::MAX;

/// The number of superseded rows that we tolerate before compacting the retained arrays,
/// in addition to one superseded row per extreme.
const COMPACTION_SLACK: usize = 8192;

/// A [`GroupsAccumulator`] for the SPARQL `MIN` and `MAX` aggregates.
///
/// The extremes are not copied into one scalar per group. Instead, each batch that contributes new
/// extremes is reduced to these terms (via [`take`]) and retained as a "chunk". The groups point
/// into these chunks, and emitting the result gathers all extremes in a single [`interleave`].
/// Once the chunks hold too many superseded terms, they are compacted into a single chunk.
#[derive(Debug)]
struct SparqlMinMaxGroupsAccumulator {
    encoding: TypedFamilyEncodingRef,
    operator: MinMaxOperator,
    /// The state of each group.
    groups: Vec<GroupState>,
    /// The number of groups in [`GroupState::Value`].
    num_values: usize,
    /// The arrays that hold the current extremes.
    chunks: Vec<ArrayRef>,
    /// The total number of rows in `chunks`.
    num_chunk_rows: usize,
    /// Scratch space: the best row of the current batch for each group, or [`NO_ROW`].
    batch_best: Vec<u32>,
    /// Scratch space: the groups that have a row in `batch_best`.
    batch_groups: Vec<usize>,
}

impl SparqlMinMaxGroupsAccumulator {
    fn new(encoding: TypedFamilyEncodingRef, operator: MinMaxOperator) -> Self {
        Self {
            encoding,
            operator,
            groups: Vec::new(),
            num_values: 0,
            chunks: Vec::new(),
            num_chunk_rows: 0,
            batch_best: Vec::new(),
            batch_groups: Vec::new(),
        }
    }

    fn update(
        &mut self,
        values: &ArrayRef,
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.groups.resize(total_num_groups, GroupState::Empty);
        self.batch_best.resize(total_num_groups, NO_ROW);

        let array = self.encoding.try_new_array(Arc::clone(values))?;
        let batch = array.inner().as_union();
        let families = self.encoding.type_families();

        // Pass 1: Find the best row of this batch for each group.
        let mut comparator = TermComparator::new(families, batch, batch);
        for (row, &group) in group_indices.iter().enumerate() {
            if let Some(filter) = opt_filter
                && !(filter.is_valid(row) && filter.value(row))
            {
                continue;
            }
            if matches!(self.groups[group], GroupState::Error) {
                continue;
            }
            if batch.type_id(row) == TypedFamilyEncoding::NULL_TYPE_ID {
                if matches!(self.groups[group], GroupState::Value { .. }) {
                    self.num_values -= 1;
                }
                self.groups[group] = GroupState::Error;
                continue;
            }

            let best = self.batch_best[group];
            if best == NO_ROW {
                self.batch_best[group] = row as u32;
                self.batch_groups.push(group);
            } else if comparator
                .compare(row, best as usize)
                .is_some_and(|cmp| self.operator.is_better(cmp))
            {
                self.batch_best[group] = row as u32;
            }
        }

        // Pass 2: Compare the best rows with the current extremes.
        let mut chunk_comparators = HashMap::new();
        let mut winner_groups = Vec::new();
        let mut winner_rows = Vec::new();
        for &group in &self.batch_groups {
            let row = std::mem::replace(&mut self.batch_best[group], NO_ROW);
            let is_better = match self.groups[group] {
                GroupState::Empty => true,
                GroupState::Error => false,
                GroupState::Value {
                    chunk,
                    row: chunk_row,
                } => chunk_comparators
                    .entry(chunk)
                    .or_insert_with(|| {
                        let chunk = self.chunks[chunk as usize].as_union();
                        TermComparator::new(families, batch, chunk)
                    })
                    .compare(row as usize, chunk_row as usize)
                    .is_some_and(|cmp| self.operator.is_better(cmp)),
            };
            if is_better {
                winner_groups.push(group);
                winner_rows.push(row);
            }
        }
        drop(chunk_comparators);
        self.batch_groups.clear();

        if winner_rows.is_empty() {
            return Ok(());
        }

        let chunk = self.chunks.len() as u32;
        self.chunks
            .push(take(values, &UInt32Array::from(winner_rows), None)?);
        self.num_chunk_rows += winner_groups.len();
        for (row, group) in winner_groups.into_iter().enumerate() {
            if matches!(self.groups[group], GroupState::Empty) {
                self.num_values += 1;
            }
            self.groups[group] = GroupState::Value {
                chunk,
                row: row as u32,
            };
        }

        if self.num_chunk_rows > 2 * self.num_values + COMPACTION_SLACK {
            self.compact()?;
        }
        Ok(())
    }

    /// Gathers the extremes of all groups into a single chunk.
    fn compact(&mut self) -> DFResult<()> {
        let mut indices = Vec::with_capacity(self.num_values);
        for state in &mut self.groups {
            if let GroupState::Value { chunk, row } = state {
                indices.push((*chunk as usize, *row as usize));
                *chunk = 0;
                *row = (indices.len() - 1) as u32;
            }
        }

        let chunks = self.chunks.iter().map(|c| c.as_ref()).collect::<Vec<_>>();
        let compacted = interleave(&chunks, &indices)?;
        self.chunks = vec![compacted];
        self.num_chunk_rows = indices.len();
        Ok(())
    }

    /// Removes the groups from the accumulator and returns their states and extremes.
    fn emit(&mut self, emit_to: EmitTo) -> DFResult<(Vec<GroupState>, ArrayRef)> {
        let groups = emit_to.take_needed(&mut self.groups);

        let null = self.encoding.create_null_array(1)?.into_array_ref();
        let null_source = self.chunks.len();
        let indices = groups
            .iter()
            .map(|state| match state {
                GroupState::Value { chunk, row } => (*chunk as usize, *row as usize),
                GroupState::Empty | GroupState::Error => (null_source, 0),
            })
            .collect::<Vec<_>>();
        let mut sources = self.chunks.iter().map(|c| c.as_ref()).collect::<Vec<_>>();
        sources.push(null.as_ref());
        let result = interleave(&sources, &indices)?;

        let num_emitted_values = groups
            .iter()
            .filter(|state| matches!(state, GroupState::Value { .. }))
            .count();
        self.num_values -= num_emitted_values;
        if self.num_values == 0 {
            self.chunks.clear();
            self.num_chunk_rows = 0;
        }

        Ok((groups, result))
    }
}

impl GroupsAccumulator for SparqlMinMaxGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.update(&values[0], group_indices, opt_filter, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> DFResult<ArrayRef> {
        Ok(self.emit(emit_to)?.1)
    }

    fn state(&mut self, emit_to: EmitTo) -> DFResult<Vec<ArrayRef>> {
        let (groups, values) = self.emit(emit_to)?;
        let mut executed_once = BooleanBufferBuilder::new(groups.len());
        for state in &groups {
            executed_once.append(!matches!(state, GroupState::Empty));
        }
        let executed_once = BooleanArray::new(executed_once.finish(), None);
        Ok(vec![Arc::new(executed_once), values])
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> DFResult<()> {
        let executed_once = values[0].as_boolean();
        self.update(
            &values[1],
            group_indices,
            Some(executed_once),
            total_num_groups,
        )
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> DFResult<Vec<ArrayRef>> {
        let executed_once = match opt_filter {
            Some(filter) => prep_null_mask_filter(filter),
            None => BooleanArray::from(vec![true; values[0].len()]),
        };
        Ok(vec![Arc::new(executed_once), Arc::clone(&values[0])])
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.groups.capacity() * size_of::<GroupState>()
            + self.batch_best.capacity() * size_of::<u32>()
            + self.batch_groups.capacity() * size_of::<usize>()
            + self
                .chunks
                .iter()
                .map(|c| c.get_array_memory_size())
                .sum::<usize>()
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

    #[test]
    fn test_groups_accumulator_across_batches() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut min = SparqlMinMaxGroupsAccumulator::new(
            Arc::clone(&encoding),
            MinMaxOperator::Min,
        );
        let mut max = SparqlMinMaxGroupsAccumulator::new(
            Arc::clone(&encoding),
            MinMaxOperator::Max,
        );

        // Groups 2 and 3 never see a value.
        let batch1 = integers(&encoding, vec![Some(5), Some(7), Some(1), Some(9)])?;
        let batch2 = mixed_batch(&encoding)?;
        for acc in [&mut min, &mut max] {
            acc.update_batch(&[Arc::clone(&batch1)], &[0, 1, 0, 1], None, 3)?;
            acc.update_batch(&[Arc::clone(&batch2)], &[1, 0, 0, 1], None, 4)?;
        }

        assert_snapshot!(
            format_result(min.evaluate(EmitTo::All)?),
            @r"
        +-------------------------------------------------+
        | result                                          |
        +-------------------------------------------------+
        | {rdf-fusion.strings={value: apple, language: }} |
        | {rdf-fusion.numeric={integer=0}}                |
        | {rdf-fusion.null=}                              |
        | {rdf-fusion.null=}                              |
        +-------------------------------------------------+
        "
        );
        assert_snapshot!(
            format_result(max.evaluate(EmitTo::All)?),
            @r"
        +----------------------------------+
        | result                           |
        +----------------------------------+
        | {rdf-fusion.numeric={integer=5}} |
        | {rdf-fusion.numeric={integer=9}} |
        | {rdf-fusion.null=}               |
        | {rdf-fusion.null=}               |
        +----------------------------------+
        "
        );
        Ok(())
    }

    #[test]
    fn test_groups_accumulator_null_is_error() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut acc = SparqlMinMaxGroupsAccumulator::new(
            Arc::clone(&encoding),
            MinMaxOperator::Max,
        );

        let batch1 = integers(&encoding, vec![Some(1), Some(2)])?;
        let batch2 = integers(&encoding, vec![None, Some(3), Some(4)])?;
        acc.update_batch(&[batch1], &[0, 1], None, 2)?;
        acc.update_batch(&[batch2], &[0, 0, 1], None, 2)?;

        assert_snapshot!(
            format_result(acc.evaluate(EmitTo::All)?),
            @r"
        +----------------------------------+
        | result                           |
        +----------------------------------+
        | {rdf-fusion.null=}               |
        | {rdf-fusion.numeric={integer=4}} |
        +----------------------------------+
        "
        );
        Ok(())
    }

    #[test]
    fn test_groups_accumulator_filter() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut acc = SparqlMinMaxGroupsAccumulator::new(
            Arc::clone(&encoding),
            MinMaxOperator::Max,
        );

        let batch = integers(&encoding, vec![Some(1), Some(9), None, Some(8)])?;
        let filter = BooleanArray::from(vec![Some(true), Some(false), None, Some(true)]);
        acc.update_batch(&[batch], &[0, 0, 0, 1], Some(&filter), 2)?;

        assert_snapshot!(
            format_result(acc.evaluate(EmitTo::All)?),
            @r"
        +----------------------------------+
        | result                           |
        +----------------------------------+
        | {rdf-fusion.numeric={integer=1}} |
        | {rdf-fusion.numeric={integer=8}} |
        +----------------------------------+
        "
        );
        Ok(())
    }

    #[test]
    fn test_groups_accumulator_state_and_merge() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let new_acc = || {
            SparqlMinMaxGroupsAccumulator::new(Arc::clone(&encoding), MinMaxOperator::Min)
        };

        // Partial 1: group 0 = 3, group 1 = error, group 2 = empty
        let mut partial1 = new_acc();
        let batch = integers(&encoding, vec![Some(3), None])?;
        partial1.update_batch(&[batch], &[0, 1], None, 3)?;

        // Partial 2: group 0 = 2, group 1 = 5, group 2 = 7 (via convert_to_state)
        let partial2 = new_acc();
        let batch = integers(&encoding, vec![Some(2), Some(5), Some(7)])?;
        let state2 = partial2.convert_to_state(&[batch], None)?;

        let mut fin = new_acc();
        fin.merge_batch(&partial1.state(EmitTo::All)?, &[2, 1, 0], 3)?;
        fin.merge_batch(&state2, &[2, 1, 0], 3)?;

        assert_snapshot!(
            format_result(fin.evaluate(EmitTo::All)?),
            @r"
        +----------------------------------+
        | result                           |
        +----------------------------------+
        | {rdf-fusion.numeric={integer=7}} |
        | {rdf-fusion.null=}               |
        | {rdf-fusion.numeric={integer=2}} |
        +----------------------------------+
        "
        );
        Ok(())
    }

    #[test]
    fn test_groups_accumulator_emit_first_and_compact() -> DFResult<()> {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut acc = SparqlMinMaxGroupsAccumulator::new(
            Arc::clone(&encoding),
            MinMaxOperator::Min,
        );

        for i in 0..3 {
            let batch = integers(&encoding, vec![Some(10 - i), Some(20 - i), Some(30)])?;
            acc.update_batch(&[batch], &[0, 1, 2], None, 3)?;
        }
        assert_eq!(acc.chunks.len(), 3);
        acc.compact()?;
        assert_eq!(acc.chunks.len(), 1);

        assert_snapshot!(
            format_result(acc.evaluate(EmitTo::First(1))?),
            @r"
        +----------------------------------+
        | result                           |
        +----------------------------------+
        | {rdf-fusion.numeric={integer=8}} |
        +----------------------------------+
        "
        );

        let batch = integers(&encoding, vec![Some(1)])?;
        acc.update_batch(&[batch], &[1], None, 2)?;
        assert_snapshot!(
            format_result(acc.evaluate(EmitTo::All)?),
            @r"
        +-----------------------------------+
        | result                            |
        +-----------------------------------+
        | {rdf-fusion.numeric={integer=18}} |
        | {rdf-fusion.numeric={integer=1}}  |
        +-----------------------------------+
        "
        );
        assert!(acc.chunks.is_empty());
        Ok(())
    }

    fn integers(
        encoding: &TypedFamilyEncodingRef,
        values: Vec<Option<i64>>,
    ) -> DFResult<ArrayRef> {
        let values = NumericFamilyArray::new_integers(Int64Array::from(values));
        Ok(encoding.create_array_from_family(values)?.into_array_ref())
    }

    /// Creates the batch `[0, "apple", "zebra", 4]`.
    fn mixed_batch(encoding: &TypedFamilyEncodingRef) -> DFResult<ArrayRef> {
        let numeric_values =
            NumericFamilyArray::new_integers(Int64Array::from(vec![0, 4]));
        let string_values =
            StringFamilyArray::new_simple(StringArray::from(vec!["apple", "zebra"]));
        let numeric_tid = encoding
            .find_typed_family_type_id(NumericFamily::FAMILY_ID)
            .unwrap();
        let string_tid = encoding
            .find_typed_family_type_id(StringFamily::FAMILY_ID)
            .unwrap();
        Ok(TypedFamilyArrayBuilder::new(
            Arc::clone(encoding),
            vec![numeric_tid, string_tid, string_tid, numeric_tid],
            vec![0, 0, 1, 1],
        )?
        .with_family_array(Some(numeric_values))?
        .with_family_array(Some(string_values))?
        .finish()?
        .into_array_ref())
    }

    fn format_result(result: ArrayRef) -> String {
        pretty_format_columns("result", &[result])
            .unwrap()
            .to_string()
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
