use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, StringArray};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{exec_err, plan_err};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::function::{
    AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs,
};
use datafusion::logical_expr::{
    AggregateUDF, AggregateUDFImpl, Expr, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;
use datafusion::{error::Result, physical_plan::Accumulator};
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::typed_family::{
    DowncastTypedFamilyArray, StringFamily, StringFamilyArray, TypedFamilyEncodingRef,
    TypedFamilyScalar,
};
use rdf_fusion_encoding::{EncodingScalar, TermEncoding};
use rdf_fusion_extensions::functions::BuiltinName;
use std::collections::HashSet;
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
                AggregateUDF::new_from_impl(SparqlGroupConcatWithSeparator::new(
                    Arc::clone(&encoding),
                    separator,
                ))
                .into(),
                vec![function.params.args[0].clone()],
                function.params.distinct,
                function.params.filter.clone(),
                function.params.order_by.clone(),
                function.params.null_treatment,
            )))
        }))
    }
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
        if acc_args.is_distinct {
            Ok(Box::new(SparqlGroupConcatDistinctAccumulator::new(
                Arc::clone(&self.encoding),
                self.separator.clone(),
            )))
        } else {
            Ok(Box::new(SparqlGroupConcatAccumulator::new(
                Arc::clone(&self.encoding),
                self.separator.clone(),
            )))
        }
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.is_distinct {
            Ok(vec![
                Arc::new(Field::new("error", DataType::Boolean, false)),
                Arc::new(Field::new(
                    "values",
                    DataType::List(Arc::new(Field::new_list_field(
                        DataType::Utf8,
                        false,
                    ))),
                    false,
                )),
                Arc::new(Field::new(
                    "languages",
                    DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
                    false,
                )),
            ])
        } else {
            Ok(vec![
                Arc::new(Field::new("error", DataType::Boolean, false)),
                Arc::new(Field::new("value", DataType::Utf8, true)),
            ])
        }
    }
}

#[derive(Debug)]
struct SparqlGroupConcatAccumulator {
    encoding: TypedFamilyEncodingRef,
    separator: String,
    error: bool,
    value: Option<String>,
}

impl SparqlGroupConcatAccumulator {
    pub fn new(encoding: TypedFamilyEncodingRef, separator: String) -> Self {
        SparqlGroupConcatAccumulator {
            encoding,
            separator,
            error: false,
            value: None,
        }
    }

    /// Updates the accumulator for a [`StringFamilyArray`].
    fn update_accumulator_for_string(
        &mut self,
        array: &StringFamilyArray,
    ) -> DFResult<()> {
        let val_arr = array.value_array();

        for i in 0..val_arr.len() {
            if val_arr.is_null(i) {
                continue;
            }
            if let Some(mut current) = self.value.take() {
                current += self.separator.as_str();
                current += val_arr.value(i);
                self.value = Some(current);
            } else {
                self.value = Some(val_arr.value(i).to_owned());
            }
        }

        Ok(())
    }

    fn encode_result(&self) -> DFResult<TypedFamilyScalar> {
        if self.error {
            return Ok(self.encoding.create_scalar_null());
        }

        let value = self.value.as_deref().unwrap_or("");

        let val_arr = Arc::new(StringArray::from(vec![value])) as ArrayRef;
        let lang_arr = Arc::new(StringArray::new_null(1)) as ArrayRef;
        let struct_arr = StringFamily::create_strings_array(val_arr, lang_arr);

        self.encoding.create_scalar_from_family::<StringFamily>(
            ScalarValue::try_from_array(&struct_arr, 0)?,
        )
    }
}

impl Accumulator for SparqlGroupConcatAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        if self.error || values.is_empty() {
            return Ok(());
        }

        let arr = self.encoding.try_new_array(Arc::clone(&values[0]))?;
        for child in arr.non_empty_children() {
            match child.as_downcast_array() {
                DowncastTypedFamilyArray::Null(_) => continue,
                DowncastTypedFamilyArray::String(array) => {
                    self.update_accumulator_for_string(&array)?;
                }
                _ => {
                    self.error = true;
                    self.value = None;
                    return Ok(());
                }
            }
        }

        Ok(())
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        Ok(self.encode_result()?.into_scalar_value())
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.value.as_ref().map_or(0, String::capacity)
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Boolean(Some(self.error)),
            ScalarValue::Utf8(self.value.clone()),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.is_empty() {
            return Ok(());
        }

        let error = states[0].as_boolean().iter().any(|e| e == Some(true));
        if error {
            self.error = true;
            self.value = None;
            return Ok(());
        }

        let values = states[1].as_string::<i32>();
        let languages = StringArray::new_null(values.len());
        let family_array = StringFamilyArray::try_new(values.clone(), languages)?;
        self.update_accumulator_for_string(&family_array)?;

        Ok(())
    }
}

#[derive(Debug)]
struct SparqlGroupConcatDistinctAccumulator {
    encoding: TypedFamilyEncodingRef,
    separator: String,
    error: bool,
    values: HashSet<(String, Option<String>)>,
}

impl SparqlGroupConcatDistinctAccumulator {
    pub fn new(encoding: TypedFamilyEncodingRef, separator: String) -> Self {
        Self {
            encoding,
            separator,
            error: false,
            values: HashSet::new(),
        }
    }

    fn encode_result(&self) -> DFResult<TypedFamilyScalar> {
        if self.error {
            return Ok(self.encoding.create_scalar_null());
        }

        let total_len = self.values.iter().map(|(v, _)| v.len()).sum::<usize>()
            + self.separator.len() * self.values.len().saturating_sub(1);
        let mut joined = String::with_capacity(total_len);
        for (i, (val, _)) in self.values.iter().enumerate() {
            if i > 0 {
                joined.push_str(&self.separator);
            }
            joined.push_str(val);
        }

        let val_arr = Arc::new(StringArray::from(vec![joined.as_str()])) as ArrayRef;
        let lang_arr = Arc::new(StringArray::new_null(1)) as ArrayRef;
        let struct_arr = StringFamily::create_strings_array(val_arr, lang_arr);

        self.encoding.create_scalar_from_family::<StringFamily>(
            ScalarValue::try_from_array(&struct_arr, 0)?,
        )
    }
}

impl Accumulator for SparqlGroupConcatDistinctAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        if self.error || values.is_empty() {
            return Ok(());
        }

        let arr = self.encoding.try_new_array(Arc::clone(&values[0]))?;
        for child in arr.non_empty_children() {
            match child.as_downcast_array() {
                DowncastTypedFamilyArray::Null(_) => continue,
                DowncastTypedFamilyArray::String(array) => {
                    let val_arr = array.value_array();
                    let lang_arr = array.language_array();
                    for i in 0..val_arr.len() {
                        if val_arr.is_null(i) {
                            continue;
                        }
                        let lang =
                            (!lang_arr.is_null(i)).then(|| lang_arr.value(i).to_owned());
                        self.values.insert((val_arr.value(i).to_owned(), lang));
                    }
                }
                _ => {
                    self.error = true;
                    self.values.clear();
                    self.values.shrink_to_fit();
                    return Ok(());
                }
            }
        }

        Ok(())
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        Ok(self.encode_result()?.into_scalar_value())
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.values.capacity() * size_of::<(String, Option<String>)>()
            + self
                .values
                .iter()
                .map(|(v, l)| v.capacity() + l.as_ref().map_or(0, String::capacity))
                .sum::<usize>()
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        let len = self.values.len();
        let mut vals = Vec::with_capacity(len);
        let mut langs = Vec::with_capacity(len);
        for (v, l) in &self.values {
            vals.push(v.as_str());
            langs.push(l.as_deref());
        }

        let offsets = OffsetBuffer::from_lengths([len]);
        let val_list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Utf8, false)),
            offsets.clone(),
            Arc::new(StringArray::from(vals)),
            None,
        )?;
        let lang_list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Utf8, true)),
            offsets,
            Arc::new(StringArray::from(langs)),
            None,
        )?;

        Ok(vec![
            ScalarValue::Boolean(Some(self.error)),
            ScalarValue::List(Arc::new(val_list)),
            ScalarValue::List(Arc::new(lang_list)),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.is_empty() {
            return Ok(());
        }

        let error = states[0].as_boolean().iter().any(|e| e == Some(true));
        if error {
            self.error = true;
            self.values.clear();
            self.values.shrink_to_fit();
            return Ok(());
        }

        let val_lists = states[1].as_list::<i32>();
        let lang_lists = states[2].as_list::<i32>();
        for row in 0..val_lists.len() {
            if val_lists.is_null(row) {
                continue;
            }
            let vals = val_lists.value(row);
            let vals = vals.as_string::<i32>();
            let langs = lang_lists.value(row);
            let langs = langs.as_string::<i32>();
            for i in 0..vals.len() {
                let lang = (!langs.is_null(i)).then(|| langs.value(i).to_owned());
                self.values.insert((vals.value(i).to_owned(), lang));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::evaluate_aggregate_with_args_for_test;
    use datafusion::arrow::array::{BooleanArray, StringArray};
    use datafusion::logical_expr::{col, lit};
    use insta::assert_snapshot;
    use rdf_fusion_encoding::EncodingArray;
    use rdf_fusion_encoding::typed_family::{
        StringFamilyArray, TypedFamilyArray, TypedFamilyEncoding,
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
        let mut accum =
            SparqlGroupConcatAccumulator::new(Arc::clone(&encoding), "|".to_string());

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
        let mut accum =
            SparqlGroupConcatAccumulator::new(Arc::clone(&encoding), "|".to_string());

        // Simulate an error occurring in one of the partitions
        let error_arr = Arc::new(BooleanArray::from(vec![false, true])) as ArrayRef;
        let value_arr = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;

        accum.merge_batch(&[error_arr, value_arr]).unwrap();

        // The accumulator itself should now be in an error state
        assert!(accum.error);
    }

    #[test]
    fn test_accumulator_update_batch_empty() {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut accum =
            SparqlGroupConcatAccumulator::new(Arc::clone(&encoding), "|".to_string());

        // Empty update
        accum.update_batch(&[]).unwrap();
        assert_eq!(accum.value, None);

        // Empty array update
        let empty_arr = create_test_string_array(&encoding, &[], &[]);
        accum.update_batch(&[empty_arr.into_array_ref()]).unwrap();
        assert_eq!(accum.value, None);
    }

    #[test]
    fn test_distinct_accumulator_language_tags_and_merge() {
        let encoding = Arc::new(TypedFamilyEncoding::default());
        let mut part1 = SparqlGroupConcatDistinctAccumulator::new(
            Arc::clone(&encoding),
            ",".to_string(),
        );
        let mut part2 = SparqlGroupConcatDistinctAccumulator::new(
            Arc::clone(&encoding),
            ",".to_string(),
        );

        let arr1 = create_test_string_array(
            &encoding,
            &[Some("a"), Some("a"), Some("a")],
            &[Some("en"), Some("en"), Some("fr")],
        );
        part1.update_batch(&[arr1.into_array_ref()]).unwrap();
        // "a"@en deduplicates with "a"@en, but stays distinct from "a"@fr.
        assert_eq!(part1.values.len(), 2);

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
        // Now holds ("a", Some("en")), ("a", Some("fr")), and ("a", None).
        assert_eq!(part1.values.len(), 3);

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

    /// Creates an test array with the given values and languages.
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
