//! The `geof:` functions.

use crate::crs::{Crs, resolve_all, to_lon_lat, transform};
use crate::family::{GeometryArrayBuilder, GeometryFamily, GeometryFamilyArray};
use crate::geometry::read_geometry;
use crate::metric::{DistanceOperand, LocalProjection};
use crate::relation::{
    self, Relation, is_valid_pattern, matches_pattern, prepare_operand,
};
use crate::sedona::{Arg, call_boolean, call_double, call_geometry, call_relate};
use crate::units::Unit;
use crate::vocab::GEOF;
use datafusion::arrow::array::{
    Array, BinaryArray, BooleanArray, Float64Array, StringArray,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::exec_err;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use rdf_fusion_common::vocab::xsd;
use rdf_fusion_common::{AResult, DFResult, NamedNode};
use rdf_fusion_encoding::typed_family::{
    BooleanFamilyArray, FamilyArray, IriFamilyArray, NumericFamilyArray,
    StringFamilyArray, TypedFamily, TypedFamilyArray, TypedFamilyChild, TypedFamilyId,
    UnknownFamilyArray,
};
use rdf_fusion_encoding::{
    DowncastEncodingArgs, EncodingArray, RdfFusionEncodings, TermEncoding,
};
use rdf_fusion_extensions::FnScalarUDF;
use rdf_fusion_extensions::functions::FunctionName;
use rdf_fusion_functions::scalar::args::ScalarSparqlFunctionArgs;
use rdf_fusion_functions::scalar::signature::SparqlUDFTypeSignatureBuilder;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

/// A function of GeoSPARQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GeoFunction {
    /// A topological relation, for example `geof:sfWithin(?a, ?b)`.
    Relation(Relation),
    /// `geof:relate(?a, ?b, ?pattern)`
    Relate,
    /// `geof:distance(?a, ?b, ?units)`
    Distance,
    /// `geof:buffer(?geometry, ?radius, ?units)`
    Buffer,
    /// `geof:convexHull(?geometry)`
    ConvexHull,
    /// `geof:envelope(?geometry)`
    Envelope,
    /// `geof:boundary(?geometry)`
    Boundary,
    /// `geof:intersection(?a, ?b)`
    Intersection,
    /// `geof:union(?a, ?b)`
    Union,
    /// `geof:difference(?a, ?b)`
    Difference,
    /// `geof:symDifference(?a, ?b)`
    SymDifference,
    /// `geof:getSRID(?geometry)`
    GetSrid,
}

impl GeoFunction {
    /// Returns all functions.
    pub fn all() -> impl Iterator<Item = Self> {
        Relation::ALL.into_iter().map(Self::Relation).chain([
            Self::Relate,
            Self::Distance,
            Self::Buffer,
            Self::ConvexHull,
            Self::Envelope,
            Self::Boundary,
            Self::Intersection,
            Self::Union,
            Self::Difference,
            Self::SymDifference,
            Self::GetSrid,
        ])
    }

    /// Returns the IRI of the function.
    pub fn iri(self) -> NamedNode {
        let name = match self {
            Self::Relation(relation) => relation.name(),
            Self::Relate => "relate",
            Self::Distance => "distance",
            Self::Buffer => "buffer",
            Self::ConvexHull => "convexHull",
            Self::Envelope => "envelope",
            Self::Boundary => "boundary",
            Self::Intersection => "intersection",
            Self::Union => "union",
            Self::Difference => "difference",
            Self::SymDifference => "symDifference",
            Self::GetSrid => "getSRID",
        };
        NamedNode::new_unchecked(format!("{GEOF}{name}"))
    }

    fn arity(self) -> usize {
        match self {
            Self::ConvexHull | Self::Envelope | Self::Boundary | Self::GetSrid => 1,
            Self::Relation(_)
            | Self::Intersection
            | Self::Union
            | Self::Difference
            | Self::SymDifference => 2,
            Self::Relate | Self::Distance | Self::Buffer => 3,
        }
    }
}

/// Returns all functions such that they can be registered in an RDF Fusion instance.
pub fn geosparql_functions() -> Vec<FnScalarUDF> {
    GeoFunction::all()
        .map(|function| -> FnScalarUDF {
            Box::new(move |encodings| {
                Arc::new(ScalarUDF::new_from_impl(GeoSparqlUdf::new(
                    encodings, function,
                )))
            })
        })
        .collect()
}

/// Implements all [`GeoFunction`]s for the typed family encoding.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct GeoSparqlUdf {
    function: GeoFunction,
    encodings: RdfFusionEncodings,
    name: String,
    signature: Signature,
}

impl GeoSparqlUdf {
    /// Creates a new [`GeoSparqlUdf`].
    pub fn new(encodings: RdfFusionEncodings, function: GeoFunction) -> Self {
        let builder = SparqlUDFTypeSignatureBuilder::new()
            .with_supported_encoding(encodings.typed_family().as_ref());
        let type_signature = match function.arity() {
            1 => builder.with_unary_arity(),
            2 => builder.with_binary_arity(),
            _ => builder.with_ternary_arity(),
        }
        .build();
        Self {
            function,
            encodings,
            name: FunctionName::Custom(function.iri()).to_string(),
            signature: Signature::new(type_signature, Volatility::Immutable),
        }
    }

    /// The implemented function.
    pub fn function(&self) -> GeoFunction {
        self.function
    }

    fn evaluate(&self, children: &[TypedFamilyChild]) -> AResult<TypedFamilyArray> {
        let encoding = self.encodings.typed_family();
        let num_rows = children[0].number_rows();
        let null = || encoding.create_null_array(num_rows);

        let Some(lhs) = GeometryArg::try_new(&children[0]) else {
            return null();
        };
        if self.function == GeoFunction::GetSrid {
            return encoding.create_array_from_family(get_srid(&lhs, num_rows)?);
        }
        let lhs_crs = resolve_all(lhs.array.crs())?;

        match self.function {
            GeoFunction::ConvexHull => encoding.create_array_from_family(
                lhs.map_geometry(num_rows, "st_convexhull", false)?,
            ),
            GeoFunction::Envelope => encoding.create_array_from_family(
                lhs.map_geometry(num_rows, "st_envelope", false)?,
            ),
            GeoFunction::Boundary => encoding.create_array_from_family(
                lhs.map_geometry(num_rows, "st_boundary", true)?,
            ),
            GeoFunction::Buffer => {
                let (Some(radius), Some(units)) =
                    (to_doubles(&children[1])?, to_units(&children[2]))
                else {
                    return null();
                };
                encoding.create_array_from_family(buffer(
                    &lhs, &lhs_crs, &radius, &units, num_rows,
                )?)
            }
            GeoFunction::Relation(_)
            | GeoFunction::Relate
            | GeoFunction::Distance
            | GeoFunction::Intersection
            | GeoFunction::Union
            | GeoFunction::Difference
            | GeoFunction::SymDifference => {
                let Some(rhs) = GeometryArg::try_new(&children[1]) else {
                    return null();
                };
                let rhs_crs = resolve_all(rhs.array.crs())?;
                if let Some(function) = overlay_function(self.function) {
                    let lhs = (&lhs, lhs_crs.as_slice());
                    let rhs = (&rhs, rhs_crs.as_slice());
                    return encoding.create_array_from_family(overlay(
                        function, lhs, rhs, num_rows,
                    )?);
                }
                let args = BinaryArgs {
                    lhs: lhs.to_lon_lat(&lhs_crs)?,
                    rhs: rhs.to_lon_lat(&rhs_crs)?,
                    num_rows,
                };
                match self.function {
                    GeoFunction::Relation(relation) => encoding.create_array_from_family(
                        BooleanFamilyArray::new(args.relation(relation)?),
                    ),
                    GeoFunction::Relate => {
                        let Some(patterns) = to_strings(&children[2]) else {
                            return null();
                        };
                        encoding.create_array_from_family(BooleanFamilyArray::new(
                            args.relate(&patterns)?,
                        ))
                    }
                    GeoFunction::Distance => {
                        let Some(units) = to_units(&children[2]) else {
                            return null();
                        };
                        encoding.create_array_from_family(
                            NumericFamilyArray::new_doubles(args.distance(&units)?),
                        )
                    }
                    _ => unreachable!("Handled above"),
                }
            }
            GeoFunction::GetSrid => unreachable!("Handled above"),
        }
    }
}

impl Debug for GeoSparqlUdf {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GeoSparqlUdf")
            .field("function", &self.function)
            .finish()
    }
}

impl ScalarUDFImpl for GeoSparqlUdf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(self.encodings.typed_family().data_type().clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let args = ScalarSparqlFunctionArgs::try_from_args(&args, &self.encodings)?;
        match args.downcast_arrays() {
            Some(DowncastEncodingArgs::TypedFamily(args)) => {
                let result = args.map_children_tf(|children| self.evaluate(children))?;
                Ok(ColumnarValue::Array(result.into_array_ref()))
            }
            _ => exec_err!("{} was called with an unsupported encoding", self.name),
        }
    }
}

/// Returns the row in an array that holds the value for the given row. Arrays of scalar arguments
/// have a single row.
fn row_index(array: &dyn Array, is_scalar: bool, row: usize) -> usize {
    debug_assert!(is_scalar || row < array.len());
    if is_scalar { 0 } else { row }
}

/// A geometry argument. If the argument is a scalar, the array has a single row.
struct GeometryArg {
    array: GeometryFamilyArray,
    is_scalar: bool,
}

impl GeometryArg {
    fn try_new(child: &TypedFamilyChild) -> Option<Self> {
        (child.family().family_id() == GeometryFamily::FAMILY_ID).then(|| Self {
            array: GeometryFamilyArray::from_array_unchecked(
                child.to_array_with_single_row_scalar(),
            ),
            is_scalar: child.value_is_scalar(),
        })
    }

    /// Transforms the geometries to longitude/latitude coordinates.
    fn to_lon_lat(&self, crs: &[Crs]) -> AResult<LonLatArg> {
        Ok(LonLatArg {
            wkb: to_lon_lat(self.array.wkb(), crs)?,
            is_scalar: self.is_scalar,
        })
    }

    fn crs(&self, row: usize) -> &str {
        let crs = self.array.crs();
        crs.value(row_index(crs, self.is_scalar, row))
    }

    /// Applies a function that maps a geometry to another geometry.
    fn map_geometry(
        &self,
        num_rows: usize,
        function: &str,
        requires_valid: bool,
    ) -> AResult<GeometryFamilyArray> {
        let geometries = self.array.wkb();
        let geometries = if requires_valid {
            prepare_operand(geometries, true)?
        } else {
            geometries.clone()
        };
        let arg = to_arg(geometries, self.is_scalar);
        let result = call_geometry(function, &[arg], num_rows)?;
        self.with_crs(&result)
    }

    /// Combines the resulting geometries with the CRS of this argument.
    fn with_crs(&self, wkb: &BinaryArray) -> AResult<GeometryFamilyArray> {
        let mut builder = GeometryArrayBuilder::with_capacity(wkb.len());
        for (row, wkb) in wkb.iter().enumerate() {
            builder.append_option(wkb.map(|wkb| (wkb, self.crs(row))));
        }
        Ok(builder.finish())
    }
}

/// A geometry argument with longitude/latitude coordinates. Geometries that cannot be transformed are
/// null. If the argument is a scalar, the array has a single row.
struct LonLatArg {
    wkb: BinaryArray,
    is_scalar: bool,
}

impl LonLatArg {
    /// Returns the geometry, which must not be null.
    fn wkb(&self, row: usize) -> &[u8] {
        self.wkb.value(row_index(&self.wkb, self.is_scalar, row))
    }

    /// Prepares the geometries for functions that require valid geometries.
    fn prepare(&self, allow_collections: bool) -> AResult<Arg> {
        let geometries = prepare_operand(&self.wkb, allow_collections)?;
        Ok(to_arg(geometries, self.is_scalar))
    }
}

/// Creates an argument for a function of SedonaDB. The array of a scalar has a single row.
fn to_arg(wkb: BinaryArray, is_scalar: bool) -> Arg {
    if is_scalar {
        Arg::GeometryScalar(wkb.is_valid(0).then(|| wkb.value(0).to_vec()))
    } else {
        Arg::Geometry(wkb)
    }
}

fn get_srid(geometry: &GeometryArg, num_rows: usize) -> AResult<UnknownFamilyArray> {
    UnknownFamilyArray::try_new(
        StringArray::from_iter_values((0..num_rows).map(|row| geometry.crs(row))),
        StringArray::from_iter_values(std::iter::repeat_n(
            xsd::ANY_URI.as_str(),
            num_rows,
        )),
    )
}

fn is_empty(geometry: &LonLatArg, row: usize) -> AResult<bool> {
    Ok(relation::is_empty(&read_geometry(geometry.wkb(row))?))
}

/// The arguments of functions with two geometries whose result is not a geometry.
struct BinaryArgs {
    lhs: LonLatArg,
    rhs: LonLatArg,
    num_rows: usize,
}

impl BinaryArgs {
    fn prepare(&self, allow_collections: bool) -> AResult<[Arg; 2]> {
        Ok([
            self.lhs.prepare(allow_collections)?,
            self.rhs.prepare(allow_collections)?,
        ])
    }

    fn relation(&self, relation: Relation) -> AResult<BooleanArray> {
        let [lhs, rhs] = self.prepare(relation.supports_collections())?;
        relation.evaluate(lhs, rhs, self.num_rows)
    }

    fn relate(&self, patterns: &TextArg) -> AResult<BooleanArray> {
        let matrices = call_relate(&self.prepare(false)?, self.num_rows)?;
        Ok(matrices
            .iter()
            .enumerate()
            .map(|(row, matrix)| {
                let pattern = patterns.value(row).filter(|p| is_valid_pattern(p))?;
                matrix.map(|matrix| matches_pattern(matrix, pattern))
            })
            .collect())
    }

    fn distance(&self, units: &TextArg) -> AResult<Float64Array> {
        let args = self.prepare(true)?;
        let units = (0..self.num_rows)
            .map(|row| units.value(row).and_then(Unit::from_iri))
            .collect::<Vec<_>>();

        let requires_angle = units.iter().any(|u| matches!(u, Some(Unit::Angle(_))));
        let angles = requires_angle
            .then(|| call_double("st_distance", &args, self.num_rows))
            .transpose()?;
        let requires_length = units.iter().any(|u| matches!(u, Some(Unit::Length(_))));
        let intersects = requires_length
            .then(|| call_boolean("st_intersects", &args, self.num_rows))
            .transpose()?;

        let mut lhs = LengthOperands::new(&self.lhs);
        let mut rhs = LengthOperands::new(&self.rhs);
        units
            .into_iter()
            .enumerate()
            .map(|(row, unit)| match (unit, &angles, &intersects) {
                (Some(Unit::Angle(degrees)), Some(angles), _) => {
                    // The distance to an empty geometry is not defined.
                    if angles.is_null(row)
                        || is_empty(&self.lhs, row)?
                        || is_empty(&self.rhs, row)?
                    {
                        return Ok(None);
                    }
                    Ok(Some(angles.value(row) / degrees))
                }
                (Some(Unit::Length(metres)), _, Some(intersects)) => {
                    if intersects.is_null(row) {
                        return Ok(None);
                    }
                    let (Some(lhs), Some(rhs)) = (lhs.get(row)?, rhs.get(row)?) else {
                        return Ok(None);
                    };
                    Ok(Some(if intersects.value(row) {
                        0.0
                    } else {
                        lhs.distance(rhs) / metres
                    }))
                }
                _ => Ok(None),
            })
            .collect()
    }
}

/// Returns the function of SedonaDB for functions that combine two geometries.
fn overlay_function(function: GeoFunction) -> Option<&'static str> {
    match function {
        GeoFunction::Intersection => Some("st_intersection"),
        GeoFunction::Union => Some("st_union"),
        GeoFunction::Difference => Some("st_difference"),
        GeoFunction::SymDifference => Some("st_symdifference"),
        _ => None,
    }
}

/// Combines two geometries. According to the standard, the calculation and the result are in the CRS
/// of the first geometry.
fn overlay(
    function: &str,
    (lhs, lhs_crs): (&GeometryArg, &[Crs]),
    (rhs, rhs_crs): (&GeometryArg, &[Crs]),
    num_rows: usize,
) -> AResult<GeometryFamilyArray> {
    let crs = |row: usize| {
        let lhs = lhs_crs[if lhs.is_scalar { 0 } else { row }];
        let rhs = rhs_crs[if rhs.is_scalar { 0 } else { row }];
        (lhs, rhs)
    };
    let has_same_crs = (0..num_rows).all(|row| crs(row).0 == crs(row).1);
    let rhs_arg = if has_same_crs {
        to_arg(prepare_operand(rhs.array.wkb(), true)?, rhs.is_scalar)
    } else {
        let wkb = rhs.array.wkb();
        let transformed = (0..num_rows)
            .map(|row| {
                let (lhs_crs, rhs_crs) = crs(row);
                let wkb = wkb.value(row_index(wkb, rhs.is_scalar, row));
                transform(wkb, rhs_crs, lhs_crs)
            })
            .collect::<AResult<Vec<_>>>()?;
        let transformed = transformed.iter().map(Option::as_deref).collect();
        Arg::Geometry(prepare_operand(&transformed, true)?)
    };
    let lhs_arg = to_arg(prepare_operand(lhs.array.wkb(), true)?, lhs.is_scalar);
    lhs.with_crs(&call_geometry(function, &[lhs_arg, rhs_arg], num_rows)?)
}

/// Creates the [`DistanceOperand`]s of an argument. Reuses the last one for scalars.
struct LengthOperands<'a> {
    geometry: &'a LonLatArg,
    current: Option<DistanceOperand>,
    is_initialized: bool,
}

impl<'a> LengthOperands<'a> {
    fn new(geometry: &'a LonLatArg) -> Self {
        Self {
            geometry,
            current: None,
            is_initialized: false,
        }
    }

    fn get(&mut self, row: usize) -> AResult<Option<&DistanceOperand>> {
        if !self.is_initialized || !self.geometry.is_scalar {
            self.current = DistanceOperand::from_wkb(self.geometry.wkb(row))?;
            self.is_initialized = true;
        }
        Ok(self.current.as_ref())
    }
}

/// Computes buffers with longitude/latitude coordinates and transforms them to the original CRS.
fn buffer(
    geometry: &GeometryArg,
    crs: &[Crs],
    radius: &Float64Array,
    units: &TextArg,
    num_rows: usize,
) -> AResult<GeometryFamilyArray> {
    // Buffers in metres are computed in a projection for each geometry.
    let lon_lat = geometry.to_lon_lat(crs)?;
    let is_valid = lon_lat.prepare(true)?;
    let mut projections = Vec::with_capacity(num_rows);
    let mut geometries = Vec::with_capacity(num_rows);
    let mut distances = Vec::with_capacity(num_rows);
    for row in 0..num_rows {
        let radius = radius
            .is_valid(row)
            .then(|| radius.value(row))
            .filter(|r| r.is_finite());
        let unit = units.value(row).and_then(Unit::from_iri);
        let (Some(radius), Some(unit), true) = (radius, unit, is_valid.is_valid(row))
        else {
            projections.push(None);
            geometries.push(None);
            distances.push(None);
            continue;
        };
        let wkb = lon_lat.wkb(row);
        match unit {
            Unit::Angle(degrees) => {
                projections.push(None);
                geometries.push(Some(wkb.to_vec()));
                distances.push(Some(radius * degrees));
            }
            Unit::Length(metres) => {
                let projected = LocalProjection::project(wkb, radius * metres)?;
                let (projection, wkb) = projected.unzip();
                projections.push(projection);
                geometries.push(wkb);
                distances.push(Some(radius * metres));
            }
        }
    }

    let geometries = geometries
        .iter()
        .map(Option::as_deref)
        .collect::<BinaryArray>();
    let distances = Float64Array::from(distances);
    let buffers = call_geometry(
        "st_buffer",
        &[Arg::Geometry(geometries), Arg::Double(distances)],
        num_rows,
    )?;

    let mut builder = GeometryArrayBuilder::with_capacity(num_rows);
    for (row, (wkb, projection)) in buffers.iter().zip(projections).enumerate() {
        let result = match (wkb, projection) {
            (Some(wkb), Some(projection)) => projection.unproject(wkb)?,
            (wkb, _) => wkb.map(<[u8]>::to_vec),
        };
        let crs = crs[if geometry.is_scalar { 0 } else { row }];
        let result = match result {
            Some(wkb) => transform(&wkb, Crs::LonLat, crs)?,
            None => None,
        };
        builder.append_option(result.map(|wkb| (wkb, geometry.crs(row))));
    }
    Ok(builder.finish())
}

/// An argument with strings.
pub(crate) struct TextArg {
    array: StringArray,
    is_scalar: bool,
}

impl TextArg {
    pub(crate) fn value(&self, row: usize) -> Option<&str> {
        let row = row_index(&self.array, self.is_scalar, row);
        self.array.is_valid(row).then(|| self.array.value(row))
    }
}

/// Extracts the IRIs of units. They can be IRIs or `xsd:anyURI` literals.
pub(crate) fn to_units(child: &TypedFamilyChild) -> Option<TextArg> {
    let array = child.to_array_with_single_row_scalar();
    let array = match child.family().family_id() {
        TypedFamilyId::Iri => IriFamilyArray::from_array_unchecked(array).inner().clone(),
        TypedFamilyId::Unknown => {
            let array = UnknownFamilyArray::from_array_unchecked(array);
            array
                .values()
                .iter()
                .zip(array.data_types())
                .map(|(value, data_type)| {
                    value.filter(|_| data_type == Some(xsd::ANY_URI.as_str()))
                })
                .collect()
        }
        _ => return None,
    };
    Some(TextArg {
        array,
        is_scalar: child.value_is_scalar(),
    })
}

fn to_strings(child: &TypedFamilyChild) -> Option<TextArg> {
    (child.family().family_id() == TypedFamilyId::String).then(|| TextArg {
        array: StringFamilyArray::from_array_unchecked(
            child.to_array_with_single_row_scalar(),
        )
        .value_array()
        .clone(),
        is_scalar: child.value_is_scalar(),
    })
}

pub(crate) fn to_doubles(child: &TypedFamilyChild) -> AResult<Option<Float64Array>> {
    if child.family().family_id() != TypedFamilyId::Numeric {
        return Ok(None);
    }
    let array = NumericFamilyArray::from_array_unchecked(child.to_array());
    Ok(Some(
        (0..array.len())
            .map(|i| array.get_numeric_opt(i).map(to_double))
            .collect(),
    ))
}

fn to_double(value: rdf_fusion_common::Numeric) -> f64 {
    f64::from(rdf_fusion_common::Double::from(value))
}
