use crate::plain_term::{PlainTermArray, PlainTermType};
use crate::typed_family::families::i128_to_sortable_bytes;
use crate::typed_family::families::{
    FamilyArray, FamilyComparator, TypeClaim, TypedFamily,
};
use crate::typed_family::{TypedFamilyId, make_null_aware_comparator};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Decimal128Array, Decimal128Builder,
    GenericBinaryBuilder, Int64Array, Int64Builder, StringArray, StructArray,
};

use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{and, is_null};
use datafusion::arrow::datatypes::{DataType, Field, Fields};
use datafusion::arrow::error::ArrowError;
use rdf_fusion_common::vocab::xsd;
use rdf_fusion_common::{
    AResult, Decimal, Duration, LiteralRef, NamedNodeRef, TypedValueRef,
    YearMonthDuration,
};
use std::collections::BTreeSet;
use std::fmt::{Debug, Formatter};
use std::ops::Not;
use std::sync::{Arc, LazyLock};

/// Family for durations.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum DurationFamily {}

/// The fields of the duration family.
static FIELDS_DURATION: LazyLock<Fields> = LazyLock::new(|| {
    Fields::from(vec![
        Field::new("months", DataType::Int64, true),
        Field::new(
            "seconds",
            DataType::Decimal128(Decimal::PRECISION, Decimal::SCALE),
            true,
        ),
    ])
});

static DATA_TYPE: LazyLock<DataType> =
    LazyLock::new(|| DataType::Struct(FIELDS_DURATION.clone()));

static CLAIM: LazyLock<TypeClaim> = LazyLock::new(|| {
    let mut types = BTreeSet::new();
    types.insert(xsd::DURATION.into());
    types.insert(xsd::DAY_TIME_DURATION.into());
    types.insert(xsd::YEAR_MONTH_DURATION.into());
    TypeClaim::Literal(types)
});

impl DurationFamily {
    pub fn fields() -> &'static Fields {
        &FIELDS_DURATION
    }
}

impl TypedFamily for DurationFamily {
    type Array = DurationFamilyArray;

    const FAMILY_ID: TypedFamilyId = TypedFamilyId::Duration;

    fn data_type() -> &'static DataType {
        &DATA_TYPE
    }

    fn claim() -> &'static TypeClaim {
        &CLAIM
    }

    fn create_array_from_plain_term(
        array: &PlainTermArray,
    ) -> AResult<DurationFamilyArray> {
        validate_input(array)?;

        let parts = array.as_parts();
        let len = parts.struct_array.len();

        let mut months_builder = Int64Builder::with_capacity(len);
        let mut seconds_builder = Decimal128Builder::with_capacity(len)
            .with_precision_and_scale(Decimal::PRECISION, Decimal::SCALE)?;

        for i in 0..len {
            let datatype = parts.data_type.value(i);
            let value = parts.value.value(i);

            let literal = LiteralRef::new_typed_literal(
                value,
                NamedNodeRef::new_unchecked(datatype),
            );
            let typed_value = TypedValueRef::try_from(literal).ok();

            match typed_value {
                Some(TypedValueRef::DurationLiteral(d)) => {
                    months_builder.append_value(d.all_months());
                    seconds_builder
                        .append_value(i128::from_be_bytes(d.all_seconds().to_be_bytes()));
                }
                Some(TypedValueRef::YearMonthDurationLiteral(d)) => {
                    months_builder.append_value(d.as_i64());
                    seconds_builder.append_null();
                }
                Some(TypedValueRef::DayTimeDurationLiteral(d)) => {
                    months_builder.append_null();
                    seconds_builder
                        .append_value(i128::from_be_bytes(d.as_seconds().to_be_bytes()));
                }
                _ => {
                    months_builder.append_null();
                    seconds_builder.append_null();
                }
            }
        }

        let months = Arc::new(months_builder.finish()) as ArrayRef;
        let seconds = Arc::new(seconds_builder.finish()) as ArrayRef;
        let is_null = and(
            &is_null(months.as_ref()).expect("is_null should not fail"),
            &is_null(seconds.as_ref()).expect("is_null should not fail"),
        )
        .expect("same length");

        let res_array = Arc::new(StructArray::try_new(
            FIELDS_DURATION.clone(),
            vec![months, seconds],
            (is_null.true_count() > 0)
                .then(|| NullBuffer::from(is_null.into_parts().0.not())),
        )?) as ArrayRef;

        return Ok(DurationFamilyArray::from_array_unchecked(res_array));

        /// Validates whether the input contains terms that are not claimed by this family.
        fn validate_input(array: &PlainTermArray) -> Result<(), ArrowError> {
            let parts = array.as_parts();
            for i in 0..parts.struct_array.len() {
                if parts.struct_array.is_null(i) {
                    return Err(ArrowError::InvalidArgumentError(
                        "Null value in PlainTermArray".to_string(),
                    ));
                }
                let term_type =
                    PlainTermType::try_from(parts.term_type.value(i)).unwrap();
                if term_type != PlainTermType::Literal {
                    return Err(ArrowError::InvalidArgumentError(
                        "Not a literal".to_string(),
                    ));
                }
                let datatype = parts.data_type.value(i);
                if !CLAIM.is_responsible_for_datatype(datatype) {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Wrong datatype: {datatype}"
                    )));
                }
            }
            Ok(())
        }
    }
}

impl Debug for DurationFamily {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(Self::FAMILY_ID.as_str())
    }
}

/// A family-specific array for the [`DurationFamily`].
#[derive(Debug, Clone)]
pub struct DurationFamilyArray {
    array: ArrayRef,
}

impl DurationFamilyArray {
    /// Returns a reference to the inner [`StructArray`].
    pub fn struct_array(&self) -> &StructArray {
        self.array.as_struct()
    }

    /// Returns the months at the given index, or [`None`] for a `xsd:dayTimeDuration`.
    ///
    /// The value of a null is arbitrary (e.g., after grouping) and must not be used.
    fn months_at(&self, index: usize) -> Option<i64> {
        let months = self.months();
        months.is_valid(index).then(|| months.value(index))
    }

    /// Returns the seconds at the given index, or [`None`] for a `xsd:yearMonthDuration`.
    fn seconds_at(&self, index: usize) -> Option<Decimal> {
        let seconds = self.seconds();
        seconds
            .is_valid(index)
            .then(|| Decimal::from_be_bytes(seconds.value(index).to_be_bytes()))
    }

    /// Returns the duration at the given index. Missing components are zero.
    fn duration_at(&self, index: usize) -> Duration {
        Duration::new(
            self.months_at(index).unwrap_or_default(),
            self.seconds_at(index).unwrap_or_default(),
        )
        .expect("The components of valid durations have the same sign")
    }

    /// Returns the months child array.
    pub fn months(&self) -> &Int64Array {
        self.struct_array().column(0).as_primitive()
    }

    /// Returns the seconds child array.
    pub fn seconds(&self) -> &Decimal128Array {
        self.struct_array().column(1).as_primitive()
    }
}

impl FamilyArray for DurationFamilyArray {
    type Family = DurationFamily;

    fn from_array_unchecked(array: ArrayRef) -> Self {
        Self { array }
    }

    fn inner_ref(&self) -> &ArrayRef {
        &self.array
    }

    fn into_array_ref(self) -> ArrayRef {
        self.array
    }

    fn comparator(&self, other: &Self) -> Option<FamilyComparator> {
        let lhs = self.clone();
        let lhs_nulls = self.null_buffer();

        let rhs = other.clone();
        let rhs_nulls = other.null_buffer();

        let inner: FamilyComparator = Box::new(move |lhs_idx, rhs_idx| {
            lhs.duration_at(lhs_idx)
                .partial_cmp(&rhs.duration_at(rhs_idx))
        });

        if lhs_nulls.null_count() > 0 || rhs_nulls.null_count() > 0 {
            Some(make_null_aware_comparator(lhs_nulls, rhs_nulls, inner))
        } else {
            Some(inner)
        }
    }

    fn pretty_print(&self) -> Result<StringArray, ArrowError> {
        let len = self.inner_ref().len();
        Ok((0..len)
            .map(|i| {
                if self.array.is_null(i) {
                    None
                } else {
                    Some(match self.seconds_at(i) {
                        Some(_) => self.duration_at(i).to_string(),
                        None => YearMonthDuration::new(self.months_at(i).unwrap_or(0))
                            .to_string(),
                    })
                }
            })
            .collect::<StringArray>())
    }

    fn effective_boolean_value(
        &self,
    ) -> Result<datafusion::arrow::array::BooleanArray, ArrowError> {
        let len = self.inner_ref().len();
        Ok(datafusion::arrow::array::BooleanArray::new_null(len))
    }

    fn literal_data_types(&self) -> Result<StringArray, ArrowError> {
        let len = self.inner_ref().len();
        Ok((0..len)
            .map(|i| {
                if self.array.is_null(i) {
                    None
                } else {
                    Some(match (self.months_at(i), self.seconds_at(i)) {
                        (None, _) => xsd::DAY_TIME_DURATION.as_str(),
                        (_, None) => xsd::YEAR_MONTH_DURATION.as_str(),
                        _ => xsd::DURATION.as_str(),
                    })
                }
            })
            .collect::<StringArray>())
    }

    fn cast_to_plain_term_array(&self) -> Result<PlainTermArray, ArrowError> {
        let values = self.pretty_print()?;
        let datatypes = self.literal_data_types()?;
        let len = self.inner_ref().len();
        PlainTermArray::try_new_literals(
            values,
            datatypes,
            StringArray::new_null(len),
            None,
        )
    }

    fn cast_to_sortable_bytes(&self) -> Result<BinaryArray, ArrowError> {
        let mut builder = GenericBinaryBuilder::<i32>::with_capacity(
            self.inner_ref().len(),
            self.inner_ref().len() * 32,
        );
        for i in 0..self.inner_ref().len() {
            if self.array.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(duration_to_sortable_bytes(
                    self.months_at(i).unwrap_or_default(),
                    self.seconds_at(i).unwrap_or_default(),
                ));
            }
        }
        Ok(builder.finish())
    }
}

/// Encodes a duration such that the order of the bytes corresponds to the (partial) order of the
/// values.
///
/// Durations with months and seconds are only partially ordered. Using the average length of a
/// month results in a total order that is compatible with the partial one.
fn duration_to_sortable_bytes(months: i64, seconds: Decimal) -> [u8; 32] {
    let seconds = i128::from_be_bytes(seconds.to_be_bytes());
    const SECONDS_PER_MONTH: i128 = 2_629_746;
    let scale = 10_i128.pow(Decimal::SCALE.unsigned_abs().into());
    let whole_seconds =
        i128::from(months) * SECONDS_PER_MONTH + seconds.div_euclid(scale);
    let fraction = seconds.rem_euclid(scale);

    let mut result = [0; 32];
    result[..16].copy_from_slice(&i128_to_sortable_bytes(whole_seconds));
    result[16..].copy_from_slice(&i128_to_sortable_bytes(fraction));
    result
}
