//! Use case 1: a custom datatype (typed family) for points and a function on it.

use crate::functions::{doubles, register_scalar};
use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Float64Array, StringArray,
    StructArray,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, Fields, Float64Type};
use rdf_fusion_common::{AResult, DFResult, NamedNodeRef};
use rdf_fusion_encoding::plain_term::PlainTermArray;
use rdf_fusion_encoding::typed_family::{
    DowncastTypedFamilyArray, FamilyArray, FamilyComparator, NumericFamilyArray,
    TypeClaim, TypedFamily, TypedFamilyArgs, TypedFamilyArray, TypedFamilyId,
    TypedFamilyRef,
};
use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use std::collections::BTreeSet;
use std::sync::{Arc, LazyLock};

pub const WKT_LITERAL: &str = "http://www.opengis.net/ont/geosparql#wktLiteral";

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    registrar
        .typed_families
        .push(TypedFamilyRef::new::<PointFamily>());
    register_scalar(registrar, "distance", 2, distance);
    Ok(())
}

/// Parses `POINT(x y)`. Other geometries are not supported.
pub fn parse_point(value: &str) -> Option<(f64, f64)> {
    let value = value.trim().strip_prefix("POINT")?.trim();
    let value = value.strip_prefix('(')?.strip_suffix(')')?;
    let mut coordinates = value.split_whitespace().map(str::parse::<f64>);
    let point = (coordinates.next()?.ok()?, coordinates.next()?.ok()?);
    coordinates.next().is_none().then_some(point)
}

#[derive(Debug)]
pub enum PointFamily {}

static FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    Fields::from(vec![
        Field::new("x", DataType::Float64, true),
        Field::new("y", DataType::Float64, true),
    ])
});
static DATA_TYPE: LazyLock<DataType> = LazyLock::new(|| DataType::Struct(FIELDS.clone()));
static CLAIM: LazyLock<TypeClaim> = LazyLock::new(|| {
    TypeClaim::Literal(BTreeSet::from([
        NamedNodeRef::new_unchecked(WKT_LITERAL).into()
    ]))
});

impl TypedFamily for PointFamily {
    type Array = PointArray;

    const FAMILY_ID: TypedFamilyId = TypedFamilyId::extension("example.point");

    fn data_type() -> &'static DataType {
        &DATA_TYPE
    }

    fn claim() -> &'static TypeClaim {
        &CLAIM
    }

    fn create_array_from_plain_term(array: &PlainTermArray) -> AResult<PointArray> {
        let values = array.as_parts().value;
        let points = values
            .iter()
            .map(|value| value.and_then(parse_point))
            .collect::<Vec<_>>();
        let x = doubles(points.iter().map(|point| point.map(|p| p.0)), points.len());
        let y = doubles(points.iter().map(|point| point.map(|p| p.1)), points.len());
        let nulls = NullBuffer::from_iter(points.iter().map(Option::is_some));
        let array = StructArray::try_new(
            FIELDS.clone(),
            vec![Arc::new(x), Arc::new(y)],
            Some(nulls),
        )?;
        Ok(PointArray(Arc::new(array)))
    }
}

#[derive(Clone, Debug)]
pub struct PointArray(ArrayRef);

impl PointArray {
    fn coordinates(&self) -> (&Float64Array, &Float64Array) {
        coordinates(&self.0)
    }

    fn iter(&self) -> impl Iterator<Item = Option<(f64, f64)>> + '_ {
        let (x, y) = self.coordinates();
        (0..self.0.len())
            .map(move |row| self.0.is_valid(row).then(|| (x.value(row), y.value(row))))
    }
}

fn coordinates(array: &ArrayRef) -> (&Float64Array, &Float64Array) {
    let array = array.as_struct();
    (
        array.column(0).as_primitive::<Float64Type>(),
        array.column(1).as_primitive::<Float64Type>(),
    )
}

impl FamilyArray for PointArray {
    type Family = PointFamily;

    fn from_array_unchecked(array: ArrayRef) -> Self {
        Self(array)
    }

    fn inner_ref(&self) -> &ArrayRef {
        &self.0
    }

    fn into_array_ref(self) -> ArrayRef {
        self.0
    }

    fn comparator(&self, other: &Self) -> Option<FamilyComparator> {
        let (lhs, rhs) = (self.clone(), other.clone());
        Some(Box::new(move |l, r| {
            if lhs.0.is_null(l) || rhs.0.is_null(r) {
                return None;
            }
            let (lhs, rhs) = (lhs.coordinates(), rhs.coordinates());
            let lhs = (lhs.0.value(l), lhs.1.value(l));
            lhs.partial_cmp(&(rhs.0.value(r), rhs.1.value(r)))
        }))
    }

    fn pretty_print(&self) -> AResult<StringArray> {
        Ok(self
            .iter()
            .map(|point| point.map(|(x, y)| format!("POINT({x} {y})")))
            .collect())
    }

    fn effective_boolean_value(&self) -> AResult<BooleanArray> {
        Ok(BooleanArray::new_null(self.0.len()))
    }

    fn literal_data_types(&self) -> AResult<StringArray> {
        Ok(self
            .iter()
            .map(|point| point.map(|_| WKT_LITERAL))
            .collect())
    }

    fn cast_to_plain_term_array(&self) -> AResult<PlainTermArray> {
        PlainTermArray::try_new_literals(
            self.pretty_print()?,
            self.literal_data_types()?,
            StringArray::new_null(self.0.len()),
            None,
        )
    }

    fn cast_to_sortable_bytes(&self) -> AResult<BinaryArray> {
        // The sign is flipped such that negative numbers are sorted before positive numbers.
        let bytes = |value: f64| {
            let bits = value.to_bits();
            let bits = if bits >> 63 == 1 {
                !bits
            } else {
                bits | 1 << 63
            };
            bits.to_be_bytes()
        };
        Ok(self
            .iter()
            .map(|point| point.map(|(x, y)| [bytes(x), bytes(y)].concat()))
            .collect())
    }
}

/// The Euclidean distance between two points.
fn distance(args: &TypedFamilyArgs) -> DFResult<TypedFamilyArray> {
    let encoding = args.encoding();
    let result = args.map_children_tf_binary(|lhs, rhs| {
        match (lhs.as_downcast_array(), rhs.as_downcast_array()) {
            (
                DowncastTypedFamilyArray::Extension(lhs_id, lhs),
                DowncastTypedFamilyArray::Extension(rhs_id, rhs),
            ) if lhs_id == PointFamily::FAMILY_ID && rhs_id == PointFamily::FAMILY_ID => {
                let len = lhs.len().max(rhs.len());
                let get = |array: &ArrayRef, row: usize| {
                    let row = if array.len() == 1 { 0 } else { row };
                    let (x, y) = coordinates(array);
                    array.is_valid(row).then(|| (x.value(row), y.value(row)))
                };
                let result = (0..len).map(|row| {
                    let (lhs, rhs) = (get(&lhs, row)?, get(&rhs, row)?);
                    Some((lhs.0 - rhs.0).hypot(lhs.1 - rhs.1))
                });
                let result = NumericFamilyArray::new_doubles(doubles(result, len));
                encoding.create_array_from_family(result)
            }
            _ => encoding.create_null_array(lhs.to_array().len()),
        }
    })?;
    Ok(result)
}
