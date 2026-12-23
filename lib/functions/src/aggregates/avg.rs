use crate::aggregates::distinct::DistinctTypedFamilyAccumulator;
use crate::aggregates::sum::SparqlSumGroupsAccumulator;
use crate::aggregates::ungrouped::UngroupedAccumulator;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};
use datafusion::physical_plan::Accumulator;
use datafusion::scalar::ScalarValue;
use rdf_fusion_common::{DFResult, Numeric};
use rdf_fusion_encoding::typed_family::{
    NumericFamily, NumericFamilyArray, NumericFamilyArrayElementBuilder,
    TypedFamilyEncodingRef, TypedFamilyId,
};
use rdf_fusion_encoding::{EncodingArray, EncodingScalar, TermEncoding};
use rdf_fusion_extensions::functions::BuiltinName;
use std::sync::Arc;

/// Creates a new [AggregateUDF] for the SPARQL `AVG` aggregate function.
///
/// Relevant Resources:
/// - [SPARQL 1.1 - AVG](https://www.w3.org/TR/sparql11-query/#defn_aggAvg)
pub fn sparql_avg(encoding: TypedFamilyEncodingRef) -> AggregateUDF {
    AggregateUDF::new_from_impl(SparqlAvgUDAF::new(encoding))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SparqlAvgUDAF {
    name: String,
    signature: Signature,
    encoding: TypedFamilyEncodingRef,
    data_type: DataType,
}

// The signature is derived from the other fields and expensive to hash.
impl std::hash::Hash for SparqlAvgUDAF {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.encoding.hash(state);
        self.data_type.hash(state);
    }
}

impl SparqlAvgUDAF {
    pub fn new(encoding: TypedFamilyEncodingRef) -> Self {
        let data_type = encoding.data_type().clone();

        Self {
            name: BuiltinName::Avg.to_string(),
            signature: Signature::exact(vec![data_type.clone()], Volatility::Immutable),
            encoding,
            data_type,
        }
    }
}

impl AggregateUDFImpl for SparqlAvgUDAF {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(self.data_type.clone())
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> DFResult<Box<dyn Accumulator>> {
        let groups = SparqlAvgGroupsAccumulator::new(Arc::clone(&self.encoding));
        let accumulator = UngroupedAccumulator::try_new(groups, &self.data_type)?;
        if acc_args.is_distinct {
            return Ok(Box::new(DistinctTypedFamilyAccumulator::new(
                Box::new(accumulator),
                Arc::clone(&self.encoding),
                TypedFamilyId::Numeric,
            )));
        }
        Ok(Box::new(accumulator))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DFResult<Vec<Arc<Field>>> {
        if args.is_distinct {
            return Ok(vec![DistinctTypedFamilyAccumulator::state_field(
                args.name,
                &self.data_type,
            )]);
        }
        Ok(vec![
            Arc::new(Field::new(
                format_state_name(args.name, "sum"),
                self.data_type.clone(),
                true,
            )),
            Arc::new(Field::new(
                format_state_name(args.name, "count"),
                DataType::Int64,
                false,
            )),
        ])
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct
    }

    fn create_groups_accumulator(
        &self,
        _args: AccumulatorArgs,
    ) -> DFResult<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(SparqlAvgGroupsAccumulator::new(Arc::clone(
            &self.encoding,
        ))))
    }

    fn default_value(&self, _data_type: &DataType) -> DFResult<ScalarValue> {
        let zero = NumericFamilyArray::new_integer_scalar(0);
        self.encoding
            .create_scalar_from_family::<NumericFamily>(zero.to_scalar_value())
            .map(|tf| tf.into_scalar_value())
    }
}

/// Computes the [average](https://www.w3.org/TR/sparql11-query/#defn_aggAvg) of each group:
///
/// - 0 if there are no values
/// - unbound if any value is unbound or not numeric, as their sum is an error
/// - `Sum(M) / Count(M)` otherwise
///
/// By the definition in the specification, the average of only unbound values is 0, as `Count` does
/// not include them. We deliberately return unbound to be consistent with `SUM` and Oxigraph.
#[derive(Debug)]
pub(crate) struct SparqlAvgGroupsAccumulator {
    encoding: TypedFamilyEncodingRef,
    sums: SparqlSumGroupsAccumulator,
    /// The number of values of each group.
    counts: Vec<i64>,
}

impl SparqlAvgGroupsAccumulator {
    pub fn new(encoding: TypedFamilyEncodingRef) -> Self {
        Self {
            sums: SparqlSumGroupsAccumulator::new(Arc::clone(&encoding)),
            encoding,
            counts: Vec::new(),
        }
    }
}

impl GroupsAccumulator for SparqlAvgGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.sums
            .update_batch(values, group_indices, opt_filter, total_num_groups)?;

        self.counts.resize(total_num_groups, 0);
        let is_selected = is_selected(values[0].len(), opt_filter);
        for (&group, is_selected) in group_indices.iter().zip(is_selected) {
            self.counts[group] += i64::from(is_selected);
        }
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> DFResult<ArrayRef> {
        let sums = self.sums.emit(emit_to);
        let counts = emit_to.take_needed(&mut self.counts);

        let mut builder = NumericFamilyArrayElementBuilder::with_capacity(sums.len());
        for (sum, count) in sums.into_iter().zip(counts) {
            if sum.is_error {
                builder.append_null();
            } else if count == 0 {
                builder.append_numeric(Numeric::Integer(0.into()));
            } else {
                match sum.value.div(Numeric::Integer(count.into())) {
                    Ok(average) => builder.append_numeric(average),
                    Err(_) => builder.append_null(),
                }
            }
        }
        let averages = self.encoding.create_array_from_family(builder.finish())?;
        Ok(averages.into_array_ref())
    }

    fn state(&mut self, emit_to: EmitTo) -> DFResult<Vec<ArrayRef>> {
        let mut state = self.sums.state(emit_to)?;
        let counts = emit_to.take_needed(&mut self.counts);
        state.push(Arc::new(Int64Array::from(counts)));
        Ok(state)
    }

    fn merge_batch(
        &mut self,
        states: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.sums
            .merge_batch(&states[..1], group_indices, total_num_groups)?;

        self.counts.resize(total_num_groups, 0);
        let counts = states[1].as_primitive::<Int64Type>();
        for (&group, &count) in group_indices.iter().zip(counts.values()) {
            self.counts[group] += count;
        }
        Ok(())
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> DFResult<Vec<ArrayRef>> {
        let mut state = self.sums.convert_to_state(values, opt_filter)?;
        let is_selected = is_selected(values[0].len(), opt_filter);
        let counts = is_selected.map(i64::from).collect::<Vec<_>>();
        state.push(Arc::new(Int64Array::from(counts)));
        Ok(state)
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.sums.size() + self.counts.capacity() * size_of::<i64>()
    }
}

/// Returns for each of the rows whether it passes the filter.
fn is_selected(
    num_rows: usize,
    opt_filter: Option<&BooleanArray>,
) -> impl Iterator<Item = bool> {
    (0..num_rows).map(move |row| {
        opt_filter.is_none_or(|filter| filter.is_valid(row) && filter.value(row))
    })
}
