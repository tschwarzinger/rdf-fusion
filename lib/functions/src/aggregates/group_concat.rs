use crate::aggregates::distinct::DistinctTypedFamilyAccumulator;
use crate::aggregates::ungrouped::UngroupedAccumulator;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBufferBuilder, StringArray,
    StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{exec_err, plan_err};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::function::{
    AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs,
};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    AggregateUDF, AggregateUDFImpl, EmitTo, Expr, GroupsAccumulator, Signature,
    Volatility,
};
use datafusion::{error::Result, physical_plan::Accumulator};
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::typed_family::{
    DowncastTypedFamilyArray, FamilyArray, StringFamilyArray, TypedFamilyEncodingRef,
    TypedFamilyId,
};
use rdf_fusion_encoding::{EncodingArray, EncodingScalar, TermEncoding};
use rdf_fusion_extensions::functions::BuiltinName;
use std::any::Any;
use std::sync::Arc;

pub fn group_concat_typed_family(encoding: TypedFamilyEncodingRef) -> AggregateUDF {
    AggregateUDF::new_from_impl(SparqlGroupConcat::new(encoding))
}

/// Concatenates the strings in a set with a given separator.
///
/// Relevant Resources:
/// - [SPARQL 1.1 - GROUP CONCAT](https://www.w3.org/TR/sparql11-query/#defn_aggGroupConcat)
#[derive(Debug, PartialEq, Eq)]
pub struct SparqlGroupConcat {
    encoding: TypedFamilyEncodingRef,
    name: String,
    signature: Signature,
}

// The signature is derived from the other fields and expensive to hash.
impl std::hash::Hash for SparqlGroupConcat {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.encoding.hash(state);
        self.name.hash(state);
    }
}

impl SparqlGroupConcat {
    /// Creates a new [SparqlGroupConcat] aggregate UDF.
    pub fn new(encoding: TypedFamilyEncodingRef) -> Self {
        let name = BuiltinName::GroupConcat.to_string();
        let signature = Signature::uniform(
            2,
            vec![encoding.data_type().clone()],
            Volatility::Immutable,
        );
        SparqlGroupConcat {
            encoding,
            name,
            signature,
        }
    }
}

impl AggregateUDFImpl for SparqlGroupConcat {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.encoding.data_type().clone())
    }

    fn accumulator(&self, _acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        exec_err!("GROUP_CONCAT should have been simplified by the optimizer")
    }

    fn simplify(&self) -> Option<AggregateFunctionSimplification> {
        let encoding = Arc::clone(&self.encoding);
        Some(Box::new(move |function, _info| {
            debug_assert!(
                function.params.args.len() == 2,
                "Separator should be the second argument"
            );

            let separator_expr = &function.params.args[1];
            let separator = match separator_expr {
                Expr::Literal(value, _) => {
                    let scalar = encoding.try_new_scalar(value.clone())?;
                    let arr = scalar.to_array(1)?;
                    let children = arr.non_empty_children();
                    if children.len() != 1 {
                        return plan_err!("Separator should be a simple literal");
                    }
                    match children[0].as_downcast_array() {
                        DowncastTypedFamilyArray::String(s_arr)
                            if s_arr.language_array().is_null(0) =>
                        {
                            s_arr.value_array().value(0).to_owned()
                        }
                        _ => return plan_err!("Separator should be a simple literal"),
                    }
                }
                _ => return plan_err!("Separator should be a literal"),
            };

            Ok(Expr::AggregateFunction(AggregateFunction::new_udf(
                group_concat_with_separator(Arc::clone(&encoding), separator).into(),
                vec![function.params.args[0].clone()],
                function.params.distinct,
                function.params.filter.clone(),
                function.params.order_by.clone(),
                function.params.null_treatment,
            )))
        }))
    }
}

/// Creates the `GROUP_CONCAT` aggregate function for a fixed `separator`.
///
/// The optimizer replaces the registered `GROUP_CONCAT` function (which has the separator as its
/// second argument) with this function.
pub fn group_concat_with_separator(
    encoding: TypedFamilyEncodingRef,
    separator: String,
) -> AggregateUDF {
    AggregateUDF::new_from_impl(SparqlGroupConcatWithSeparator::new(encoding, separator))
}

/// If `udaf` has been created by [`group_concat_with_separator`], returns its separator.
pub fn group_concat_separator(udaf: &AggregateUDF) -> Option<&str> {
    (udaf.inner().as_ref() as &dyn Any)
        .downcast_ref::<SparqlGroupConcatWithSeparator>()
        .map(|udaf| udaf.separator.as_str())
}

#[derive(Debug, PartialEq, Eq)]
struct SparqlGroupConcatWithSeparator {
    encoding: TypedFamilyEncodingRef,
    name: String,
    signature: Signature,
    separator: String,
}

// The signature is derived from the other fields and expensive to hash.
impl std::hash::Hash for SparqlGroupConcatWithSeparator {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.encoding.hash(state);
        self.name.hash(state);
        self.separator.hash(state);
    }
}

impl SparqlGroupConcatWithSeparator {
    /// Creates a new [SparqlGroupConcatWithSeparator] aggregate UDF.
    pub fn new(encoding: TypedFamilyEncodingRef, separator: String) -> Self {
        let data_type = encoding.data_type().clone();
        SparqlGroupConcatWithSeparator {
            encoding,
            name: BuiltinName::GroupConcat.to_string(),
            signature: Signature::exact(vec![data_type], Volatility::Immutable),
            separator,
        }
    }
}

impl AggregateUDFImpl for SparqlGroupConcatWithSeparator {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.encoding.data_type().clone())
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let groups = SparqlGroupConcatGroupsAccumulator::new(
            Arc::clone(&self.encoding),
            self.separator.clone(),
        );
        let accumulator =
            UngroupedAccumulator::try_new(groups, self.encoding.data_type())?;
        if acc_args.is_distinct {
            return Ok(Box::new(DistinctTypedFamilyAccumulator::new(
                Box::new(accumulator),
                Arc::clone(&self.encoding),
                TypedFamilyId::String,
            )));
        }
        Ok(Box::new(accumulator))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.is_distinct {
            return Ok(vec![DistinctTypedFamilyAccumulator::state_field(
                args.name,
                self.encoding.data_type(),
            )]);
        }
        Ok(vec![
            Arc::new(Field::new(
                format_state_name(args.name, "error"),
                DataType::Boolean,
                false,
            )),
            Arc::new(Field::new(
                format_state_name(args.name, "value"),
                DataType::Utf8,
                true,
            )),
        ])
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct
    }

    fn create_groups_accumulator(
        &self,
        _args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(SparqlGroupConcatGroupsAccumulator::new(
            Arc::clone(&self.encoding),
            self.separator.clone(),
        )))
    }
}

/// The state of a single group in [`SparqlGroupConcatGroupsAccumulator`].
#[derive(Debug, Clone)]
enum GroupConcatState {
    /// The group has not seen any value.
    Empty,
    /// The group has seen an unbound value or a non-string value.
    Error,
    /// The concatenated string for the group.
    Value(String),
}

impl GroupConcatState {
    fn append(&mut self, value: &str, separator: &str) {
        match self {
            GroupConcatState::Empty => *self = GroupConcatState::Value(value.to_owned()),
            GroupConcatState::Error => {}
            GroupConcatState::Value(current) => {
                current.push_str(separator);
                current.push_str(value);
            }
        }
    }
}

#[derive(Debug)]
struct SparqlGroupConcatGroupsAccumulator {
    encoding: TypedFamilyEncodingRef,
    separator: String,
    states: Vec<GroupConcatState>,
}

impl SparqlGroupConcatGroupsAccumulator {
    fn new(encoding: TypedFamilyEncodingRef, separator: String) -> Self {
        Self {
            encoding,
            separator,
            states: Vec::new(),
        }
    }
}

impl GroupsAccumulator for SparqlGroupConcatGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.states
            .resize(total_num_groups, GroupConcatState::Empty);
        if values.is_empty() {
            return Ok(());
        }

        let arr = self.encoding.try_new_array(Arc::clone(&values[0]))?;
        let string_type_id = self
            .encoding
            .find_typed_family_type_id(TypedFamilyId::String)
            .expect("String family should always be present");

        let union = arr.inner().as_union();
        let type_ids = union.type_ids();
        let offsets = union.offsets().expect("Dense union");
        let string_array = StringFamilyArray::from_array_unchecked(Arc::clone(
            union.child(string_type_id),
        ));
        let val_arr = string_array.value_array();

        for (row_idx, &group_idx) in group_indices.iter().enumerate() {
            if let Some(filter) = opt_filter
                && !(filter.is_valid(row_idx) && filter.value(row_idx))
            {
                continue;
            }
            if matches!(self.states[group_idx], GroupConcatState::Error) {
                continue;
            }

            if type_ids[row_idx] != string_type_id {
                self.states[group_idx] = GroupConcatState::Error;
                continue;
            }

            let str_offset = offsets[row_idx] as usize;
            if val_arr.is_null(str_offset) {
                self.states[group_idx] = GroupConcatState::Error;
                continue;
            }

            self.states[group_idx].append(val_arr.value(str_offset), &self.separator);
        }

        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> DFResult<ArrayRef> {
        let states = emit_to.take_needed(&mut self.states);
        let mut builder = StringBuilder::with_capacity(states.len(), 0);
        for state in &states {
            match state {
                GroupConcatState::Empty => builder.append_value(""),
                GroupConcatState::Error => builder.append_null(),
                GroupConcatState::Value(value) => builder.append_value(value),
            }
        }
        let values = builder.finish();
        let languages = StringArray::new_null(values.len());
        let family_array = StringFamilyArray::try_new(values, languages)?;
        let typed_array = self.encoding.create_array_from_family(family_array)?;
        Ok(typed_array.into_array_ref())
    }

    fn state(&mut self, emit_to: EmitTo) -> DFResult<Vec<ArrayRef>> {
        let states = emit_to.take_needed(&mut self.states);
        let mut errors = BooleanBufferBuilder::new(states.len());
        let mut values = StringBuilder::with_capacity(states.len(), 0);
        for state in &states {
            match state {
                GroupConcatState::Empty => {
                    errors.append(false);
                    values.append_null();
                }
                GroupConcatState::Error => {
                    errors.append(true);
                    values.append_null();
                }
                GroupConcatState::Value(value) => {
                    errors.append(false);
                    values.append_value(value);
                }
            }
        }
        Ok(vec![
            Arc::new(BooleanArray::new(errors.finish(), None)),
            Arc::new(values.finish()),
        ])
    }

    fn merge_batch(
        &mut self,
        states: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.states
            .resize(total_num_groups, GroupConcatState::Empty);
        if states.is_empty() {
            return Ok(());
        }

        let errors = states[0].as_boolean();
        let values = states[1].as_string::<i32>();
        for (row_idx, &group_idx) in group_indices.iter().enumerate() {
            if matches!(self.states[group_idx], GroupConcatState::Error) {
                continue;
            }
            if errors.is_valid(row_idx) && errors.value(row_idx) {
                self.states[group_idx] = GroupConcatState::Error;
                continue;
            }
            if values.is_valid(row_idx) {
                self.states[group_idx].append(values.value(row_idx), &self.separator);
            }
        }
        Ok(())
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> DFResult<Vec<ArrayRef>> {
        let num_rows = values[0].len();
        let group_indices = (0..num_rows).collect::<Vec<_>>();
        let mut groups = Self::new(Arc::clone(&self.encoding), self.separator.clone());
        groups.update_batch(values, &group_indices, opt_filter, num_rows)?;
        groups.state(EmitTo::All)
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.states.capacity() * size_of::<GroupConcatState>()
            + self
                .states
                .iter()
                .map(|state| match state {
                    GroupConcatState::Value(value) => value.capacity(),
                    GroupConcatState::Empty | GroupConcatState::Error => 0,
                })
                .sum::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::evaluate_aggregate_with_args_for_test;
    use datafusion::arrow::array::{BooleanArray, StringArray};
    use datafusion::logical_expr::{col, lit};
    use datafusion::scalar::ScalarValue;
    use insta::assert_snapshot;
    use rdf_fusion_encoding::EncodingArray;
    use rdf_fusion_encoding::typed_family::{
        StringFamily, StringFamilyArray, TypedFamilyArray, TypedFamilyEncoding,
    };
    use std::sync::Arc;

    #[tokio::test]
    async fn test_group_concat_typed_family() {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let values = StringArray::from(vec!["a", "b", "c"]);
        let typed_array = encoding
            .create_array_from_family(StringFamilyArray::new_simple(values))
            .unwrap();
        let separator_lit = create_separator_lit(&encoding, ";");

        assert_snapshot!(run_test(typed_array, separator_lit).await, @"
        +-----------------------------------------------------+
        | GROUP_CONCAT(?table?.a,Union 3:{value:;,language:}) |
        +-----------------------------------------------------+
        | {rdf-fusion.strings={value: a;b;c, language: }}     |
        +-----------------------------------------------------+
        ");
    }

    #[tokio::test]
    async fn test_group_concat_matching_languages() {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let typed_array = create_test_string_array(
            &encoding,
            &[Some("hello"), Some("world")],
            &[Some("en"), Some("en")],
        );
        let separator_lit = create_separator_lit(&encoding, " ");

        assert_snapshot!(run_test(typed_array, separator_lit).await, @"
        +-------------------------------------------------------+
        | GROUP_CONCAT(?table?.a,Union 3:{value: ,language:})   |
        +-------------------------------------------------------+
        | {rdf-fusion.strings={value: hello world, language: }} |
        +-------------------------------------------------------+
        ");
    }

    #[tokio::test]
    async fn test_group_concat_differing_languages() {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let typed_array = create_test_string_array(
            &encoding,
            &[Some("bonjour"), Some("world")],
            &[Some("fr"), Some("en")],
        );
        let separator_lit = create_separator_lit(&encoding, "-");

        assert_snapshot!(run_test(typed_array, separator_lit).await, @"
        +---------------------------------------------------------+
        | GROUP_CONCAT(?table?.a,Union 3:{value:-,language:})     |
        +---------------------------------------------------------+
        | {rdf-fusion.strings={value: bonjour-world, language: }} |
        +---------------------------------------------------------+
        ");
    }

    #[test]
    fn test_accumulator_merge_batch_success() {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut accum = new_ungrouped(&encoding, "|");

        // Simulate state arrays produced by multiple partitions
        let error_arr = Arc::new(BooleanArray::from(vec![false, false])) as ArrayRef;
        let value_arr = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;

        accum.merge_batch(&[error_arr, value_arr]).unwrap();

        let state = accum.state().unwrap();
        assert_eq!(state[0], ScalarValue::Boolean(Some(false))); // error
        assert_eq!(state[1], ScalarValue::Utf8(Some("a|b".to_string()))); // value
    }

    #[test]
    fn test_accumulator_merge_batch_error_propagation() {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut accum = new_ungrouped(&encoding, "|");

        // Simulate an error occurring in one of the partitions
        let error_arr = Arc::new(BooleanArray::from(vec![false, true])) as ArrayRef;
        let value_arr = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;

        accum.merge_batch(&[error_arr, value_arr]).unwrap();

        let state = accum.state().unwrap();
        assert_eq!(state[0], ScalarValue::Boolean(Some(true)));
        assert_eq!(state[1], ScalarValue::Utf8(None));
    }

    #[test]
    fn test_accumulator_update_batch_empty() {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut accum = new_ungrouped(&encoding, "|");

        // Empty array update
        let empty_arr = create_test_string_array(&encoding, &[], &[]);
        accum.update_batch(&[empty_arr.into_array_ref()]).unwrap();
        let state = accum.state().unwrap();
        assert_eq!(state[0], ScalarValue::Boolean(Some(false)));
        assert_eq!(state[1], ScalarValue::Utf8(None));
    }

    #[test]
    fn test_distinct_accumulator_language_tags_and_merge() {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut part1 = new_distinct(&encoding, ",");
        let mut part2 = new_distinct(&encoding, ",");

        let arr1 = create_test_string_array(
            &encoding,
            &[Some("a"), Some("a"), Some("a")],
            &[Some("en"), Some("en"), Some("fr")],
        );
        part1.update_batch(&[arr1.into_array_ref()]).unwrap();

        let arr2 = create_test_string_array(
            &encoding,
            &[Some("a"), Some("a")],
            &[Some("fr"), None],
        );
        part2.update_batch(&[arr2.into_array_ref()]).unwrap();

        let state2 = part2.state().unwrap();
        let state_arrays: Vec<ArrayRef> = state2
            .into_iter()
            .map(|s| s.to_array_of_size(1).unwrap())
            .collect();
        part1.merge_batch(&state_arrays).unwrap();

        // Holds ("a", Some("en")), ("a", Some("fr")), and ("a", None).
        let result = part1.evaluate().unwrap();
        let result_arr = encoding
            .try_new_array(result.to_array_of_size(1).unwrap())
            .unwrap();
        let children = result_arr.non_empty_children();
        match children[0].as_downcast_array() {
            DowncastTypedFamilyArray::String(s) => {
                assert_eq!(s.value_array().value(0), "a,a,a");
                assert!(s.language_array().is_null(0));
            }
            _ => panic!("Expected string result"),
        }
    }

    #[test]
    fn test_distinct_accumulator_error_short_circuit_and_merge() {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut part1 = new_distinct(&encoding, ",");
        let mut part2 = new_distinct(&encoding, ",");

        let strings =
            create_test_string_array(&encoding, &[Some("a"), Some("b")], &[None, None]);
        part1.update_batch(&[strings.into_array_ref()]).unwrap();

        // Partition 2 sees an unbound value -> short-circuits into error state.
        let unbound = encoding.create_null_array(1).unwrap();
        part2.update_batch(&[unbound.into_array_ref()]).unwrap();
        let more_strings = create_test_string_array(&encoding, &[Some("c")], &[None]);
        part2
            .update_batch(&[more_strings.into_array_ref()])
            .unwrap();

        // Merging partition 2's state into partition 1 propagates the error and clears partition 1.
        let state2 = part2.state().unwrap();
        let state_arrays: Vec<ArrayRef> = state2
            .into_iter()
            .map(|s| s.to_array_of_size(1).unwrap())
            .collect();
        part1.merge_batch(&state_arrays).unwrap();

        let result = part1.evaluate().unwrap();
        assert_eq!(result, encoding.create_scalar_null().into_scalar_value());
    }

    fn new_ungrouped(
        encoding: &TypedFamilyEncodingRef,
        separator: &str,
    ) -> UngroupedAccumulator<SparqlGroupConcatGroupsAccumulator> {
        let groups = SparqlGroupConcatGroupsAccumulator::new(
            Arc::clone(encoding),
            separator.to_owned(),
        );
        UngroupedAccumulator::try_new(groups, encoding.data_type()).unwrap()
    }

    fn new_distinct(
        encoding: &TypedFamilyEncodingRef,
        separator: &str,
    ) -> DistinctTypedFamilyAccumulator {
        DistinctTypedFamilyAccumulator::new(
            Box::new(new_ungrouped(encoding, separator)),
            Arc::clone(encoding),
            TypedFamilyId::String,
        )
    }

    /// Creates a test array with the given values and languages.
    fn create_test_string_array(
        encoding: &TypedFamilyEncodingRef,
        values: &[Option<&str>],
        languages: &[Option<&str>],
    ) -> TypedFamilyArray {
        let val_arr = StringArray::from(values.to_vec());
        let lang_arr = StringArray::from(languages.to_vec());
        encoding
            .create_array_from_family(
                StringFamilyArray::try_new(val_arr, lang_arr).unwrap(),
            )
            .unwrap()
    }

    /// Helper function to create a separator literal.
    fn create_separator_lit(encoding: &TypedFamilyEncodingRef, value: &str) -> Expr {
        let val_arr = Arc::new(StringArray::from(vec![Some(value)])) as ArrayRef;
        let lang_arr = Arc::new(StringArray::new_null(1)) as ArrayRef;
        let struct_arr = StringFamily::create_strings_array(val_arr, lang_arr);
        let separator_scalar = encoding
            .create_scalar_from_family::<StringFamily>(
                ScalarValue::try_from_array(&struct_arr, 0).unwrap(),
            )
            .unwrap();
        lit(separator_scalar.into_scalar_value())
    }

    /// Executes a test and returns the pretty-printed result.
    async fn run_test(typed_array: TypedFamilyArray, separator_lit: Expr) -> String {
        let encoding = Arc::clone(typed_array.encoding());
        let df = evaluate_aggregate_with_args_for_test(
            typed_array.into_array_ref(),
            Arc::new(group_concat_typed_family(encoding)),
            vec![col("a"), separator_lit],
        );
        df.to_string().await.unwrap()
    }
}
