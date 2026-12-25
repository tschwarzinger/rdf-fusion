//! The typed family of geometries.

use crate::geometry::{
    ParsedGeometry, Serialization, format_wkt_literal, parse_wkt_literal,
};
use crate::gml::{format_gml_literal, parse_gml_literal};
use crate::vocab::{GML_LITERAL, WKT_LITERAL};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanArray, BooleanBuilder,
    StringArray, StringBuilder, StructArray,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Fields};
use rdf_fusion_common::{AResult, NamedNode};
use rdf_fusion_encoding::plain_term::PlainTermArray;
use rdf_fusion_encoding::typed_family::{
    FamilyArray, FamilyComparator, TypeClaim, TypedFamily, TypedFamilyId,
    make_null_aware_comparator,
};
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::sync::{Arc, LazyLock};

/// The typed family of `geo:wktLiteral`s and `geo:gmlLiteral`s.
///
/// # Layout
///
/// Each geometry is a struct with the following fields:
/// - `wkb`: The geometry as WKB. The coordinates are longitude and latitude for CRS84 and
///   EPSG:4326. Otherwise, they have the axis order of the CRS (see [`Crs`](crate::crs::Crs)).
/// - `crs`: The IRI of the CRS.
/// - `is_gml`: Whether the geometry is a `geo:gmlLiteral`.
///
/// Like for numbers, the family represents the value of a literal and not its lexical form.
/// Invalid literals are null, which is an expression error in SPARQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GeometryFamily;

static FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    Fields::from(vec![
        Field::new("wkb", DataType::Binary, false),
        Field::new("crs", DataType::Utf8, false),
        Field::new("is_gml", DataType::Boolean, false),
    ])
});

static DATA_TYPE: LazyLock<DataType> = LazyLock::new(|| DataType::Struct(FIELDS.clone()));

static CLAIM: LazyLock<TypeClaim> = LazyLock::new(|| {
    TypeClaim::Literal(BTreeSet::from(
        [WKT_LITERAL, GML_LITERAL].map(NamedNode::new_unchecked),
    ))
});

impl TypedFamily for GeometryFamily {
    type Array = GeometryFamilyArray;

    const FAMILY_ID: TypedFamilyId = TypedFamilyId::extension("geosparql.geometry");

    fn data_type() -> &'static DataType {
        &DATA_TYPE
    }

    fn claim() -> &'static TypeClaim {
        &CLAIM
    }

    fn create_array_from_plain_term(
        array: &PlainTermArray,
    ) -> AResult<GeometryFamilyArray> {
        let parts = array.as_parts();
        let mut builder = GeometryArrayBuilder::with_capacity(parts.value.len());
        for (value, data_type) in parts.value.iter().zip(parts.data_type) {
            let parse: fn(&str) -> Option<ParsedGeometry<'_>> = match data_type {
                Some(GML_LITERAL) => parse_gml_literal,
                _ => parse_wkt_literal,
            };
            builder.append_option(value.and_then(parse).as_ref());
        }
        Ok(builder.finish())
    }
}

/// A family-specific array for the [`GeometryFamily`].
#[derive(Debug, Clone)]
pub struct GeometryFamilyArray {
    array: ArrayRef,
}

impl GeometryFamilyArray {
    /// Returns the WKB of the geometries.
    ///
    /// Null geometries may have a non-null value in the array. Use [`Array::is_null`] of
    /// [`FamilyArray::inner_ref`] to check whether an element is null.
    pub fn wkb(&self) -> &BinaryArray {
        self.array.as_struct().column(0).as_binary()
    }

    /// Returns the IRIs of the CRSs. See [`Self::wkb`] for null values.
    pub fn crs(&self) -> &StringArray {
        self.array.as_struct().column(1).as_string()
    }

    /// Returns the serialization of the geometry in the given row.
    pub fn serialization(&self, row: usize) -> Serialization {
        match self.array.as_struct().column(2).as_boolean().value(row) {
            true => Serialization::Gml,
            false => Serialization::Wkt,
        }
    }
}

impl FamilyArray for GeometryFamilyArray {
    type Family = GeometryFamily;

    fn from_array_unchecked(array: ArrayRef) -> Self {
        Self { array }
    }

    fn inner_ref(&self) -> &ArrayRef {
        &self.array
    }

    fn into_array_ref(self) -> ArrayRef {
        self.array
    }

    /// Geometries are not ordered. Two geometries are equal if their coordinates, CRSs, and
    /// serializations are equal. Otherwise, the comparison is an error (as for unknown literals), as the geometries
    /// may still represent the same set of points.
    fn comparator(&self, other: &Self) -> Option<FamilyComparator> {
        let (lhs, rhs) = (self.clone(), other.clone());
        let inner = Box::new(move |i, j| {
            (lhs.wkb().value(i) == rhs.wkb().value(j)
                && lhs.crs().value(i) == rhs.crs().value(j)
                && lhs.serialization(i) == rhs.serialization(j))
            .then_some(Ordering::Equal)
        });
        Some(make_null_aware_comparator(
            self.null_buffer(),
            other.null_buffer(),
            inner,
        ))
    }

    fn pretty_print(&self) -> AResult<StringArray> {
        let (wkb, crs) = (self.wkb(), self.crs());
        (0..self.array.len())
            .map(|i| {
                self.array
                    .is_valid(i)
                    .then(|| match self.serialization(i) {
                        Serialization::Wkt => {
                            format_wkt_literal(wkb.value(i), crs.value(i))
                        }
                        Serialization::Gml => {
                            format_gml_literal(wkb.value(i), crs.value(i))
                        }
                    })
                    .transpose()
            })
            .collect()
    }

    fn effective_boolean_value(&self) -> AResult<BooleanArray> {
        Ok(BooleanArray::new_null(self.array.len()))
    }

    fn literal_data_types(&self) -> AResult<StringArray> {
        Ok((0..self.array.len())
            .map(|i| {
                self.array.is_valid(i).then(|| match self.serialization(i) {
                    Serialization::Wkt => WKT_LITERAL,
                    Serialization::Gml => GML_LITERAL,
                })
            })
            .collect())
    }

    fn cast_to_plain_term_array(&self) -> AResult<PlainTermArray> {
        PlainTermArray::try_new_literals(
            self.pretty_print()?,
            self.literal_data_types()?,
            StringArray::new_null(self.array.len()),
            self.array.nulls().cloned(),
        )
    }

    fn cast_to_sortable_bytes(&self) -> AResult<BinaryArray> {
        Ok(self
            .pretty_print()?
            .iter()
            .map(|value| value.map(str::as_bytes))
            .collect())
    }
}

/// A builder for [`GeometryFamilyArray`]s.
pub struct GeometryArrayBuilder {
    wkb: BinaryBuilder,
    crs: StringBuilder,
    is_gml: BooleanBuilder,
    nulls: Vec<bool>,
}

impl GeometryArrayBuilder {
    /// Creates a new builder.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            wkb: BinaryBuilder::with_capacity(capacity, capacity * 32),
            crs: StringBuilder::with_capacity(capacity, capacity * 48),
            is_gml: BooleanBuilder::with_capacity(capacity),
            nulls: Vec::with_capacity(capacity),
        }
    }

    /// Appends a geometry or null.
    pub fn append_option(&mut self, geometry: Option<&ParsedGeometry<'_>>) {
        match geometry {
            Some(geometry) => {
                self.append(&geometry.wkb, &geometry.crs, geometry.serialization);
            }
            None => self.append_null(),
        }
    }

    /// Appends a geometry.
    pub fn append(&mut self, wkb: &[u8], crs: &str, serialization: Serialization) {
        self.nulls.push(true);
        self.wkb.append_value(wkb);
        self.crs.append_value(crs);
        self.is_gml
            .append_value(serialization == Serialization::Gml);
    }

    /// Appends null.
    pub fn append_null(&mut self) {
        self.nulls.push(false);
        // The fields of the struct are not nullable.
        self.wkb.append_value([]);
        self.crs.append_value("");
        self.is_gml.append_value(false);
    }

    /// Creates the array.
    pub fn finish(mut self) -> GeometryFamilyArray {
        let array = StructArray::new(
            FIELDS.clone(),
            vec![
                Arc::new(self.wkb.finish()) as ArrayRef,
                Arc::new(self.crs.finish()) as ArrayRef,
                Arc::new(self.is_gml.finish()) as ArrayRef,
            ],
            Some(NullBuffer::from(self.nulls)),
        );
        GeometryFamilyArray {
            array: Arc::new(array),
        }
    }
}
