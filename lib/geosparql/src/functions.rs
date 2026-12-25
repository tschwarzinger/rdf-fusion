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
                let args = BinaryArgs {
                    rhs_crs: resolve_all(rhs.array.crs())?,
                    lhs,
                    lhs_crs,
                    rhs,
                    num_rows,
                };
                if let Some(function) = overlay_function(self.function) {
                    return encoding.create_array_from_family(args.overlay(function)?);
                }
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

    /// Transforms the geometries to longitude/latitude coordinates. Geometries that are invalid in
    /// their own CRS are null, as the transformation could make them valid.
    fn to_lon_lat(&self, crs: &[Crs]) -> AResult<LonLatArg> {
        let wkb = self.array.wkb();
        let wkb = if crs.iter().all(|crs| *crs == Crs::LonLat) {
            wkb.clone() // Validated by the caller
        } else {
            to_lon_lat(&prepare_operand(wkb, true)?, crs)?
        };
        Ok(LonLatArg {
            wkb,
            is_scalar: self.is_scalar,
        })
    }

    fn crs(&self, row: usize) -> &str {
        let crs = self.array.crs();
        crs.value(row_index(crs, self.is_scalar, row))
    }

    fn is_empty(&self, row: usize) -> AResult<bool> {
        let wkb = self.array.wkb();
        let wkb = wkb.value(row_index(wkb, self.is_scalar, row));
        Ok(relation::is_empty(&read_geometry(wkb)?))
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
        Ok(self.with_wkb(result.iter()))
    }

    /// Creates geometries with the CRS and the serialization of this argument.
    fn with_wkb<W: AsRef<[u8]>>(
        &self,
        wkb: impl ExactSizeIterator<Item = Option<W>>,
    ) -> GeometryFamilyArray {
        let mut builder = GeometryArrayBuilder::with_capacity(wkb.len());
        for (row, wkb) in wkb.enumerate() {
            match wkb {
                Some(wkb) => {
                    let idx = row_index(self.array.wkb(), self.is_scalar, row);
                    let serialization = self.array.serialization(idx);
                    builder.append(wkb.as_ref(), self.crs(row), serialization);
                }
                None => builder.append_null(),
            }
        }
        builder.finish()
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

/// The arguments of functions with two geometries.
struct BinaryArgs {
    lhs: GeometryArg,
    lhs_crs: Vec<Crs>,
    rhs: GeometryArg,
    rhs_crs: Vec<Crs>,
    num_rows: usize,
}

impl BinaryArgs {
    fn lhs_crs(&self, row: usize) -> Crs {
        self.lhs_crs[if self.lhs.is_scalar { 0 } else { row }]
    }

    fn rhs_crs(&self, row: usize) -> Crs {
        self.rhs_crs[if self.rhs.is_scalar { 0 } else { row }]
    }

    /// Prepares the geometries for functions that require valid geometries and transforms the second
    /// geometry to the CRS of the first one, as defined by the standard.
    ///
    /// Spatial joins align their geometries in the same way (see
    /// [`SpatialJoinRefiner`](crate::join::SpatialJoinRefiner)).
    fn align(&self, allow_collections: bool) -> AResult<[Arg; 2]> {
        let lhs = prepare_operand(self.lhs.array.wkb(), allow_collections)?;
        let rhs = prepare_operand(self.rhs.array.wkb(), allow_collections)?;
        let has_same_crs =
            (0..self.num_rows).all(|row| self.lhs_crs(row) == self.rhs_crs(row));
        let rhs = if has_same_crs {
            to_arg(rhs, self.rhs.is_scalar)
        } else {
            let transformed = (0..self.num_rows)
                .map(|row| {
                    let idx = row_index(&rhs, self.rhs.is_scalar, row);
                    if rhs.is_null(idx) {
                        return Ok(None);
                    }
                    transform(rhs.value(idx), self.rhs_crs(row), self.lhs_crs(row))
                })
                .collect::<AResult<Vec<_>>>()?;
            let transformed = transformed.iter().map(Option::as_deref).collect();
            // The transformation can invalidate a geometry.
            Arg::Geometry(prepare_operand(&transformed, allow_collections)?)
        };
        Ok([to_arg(lhs, self.lhs.is_scalar), rhs])
    }

    fn relation(&self, relation: Relation) -> AResult<BooleanArray> {
        let [lhs, rhs] = self.align(relation.supports_collections())?;
        relation.evaluate(lhs, rhs, self.num_rows)
    }

    fn relate(&self, patterns: &TextArg) -> AResult<BooleanArray> {
        let matrices = call_relate(&self.align(false)?, self.num_rows)?;
        Ok(matrices
            .iter()
            .enumerate()
            .map(|(row, matrix)| {
                let pattern = patterns.value(row).filter(|p| is_valid_pattern(p))?;
                matrix.map(|matrix| matches_pattern(matrix, pattern))
            })
            .collect())
    }

    /// Combines two geometries. The result has the CRS of the first geometry.
    fn overlay(&self, function: &str) -> AResult<GeometryFamilyArray> {
        let args = self.align(true)?;
        let result = call_geometry(function, &args, self.num_rows)?;
        Ok(self.lhs.with_wkb(result.iter()))
    }

    /// Computes distances.
    ///
    /// Lengths are planar if the first geometry has a projected CRS. Otherwise, they are measured on
    /// the ellipsoid. Angles are always planar distances between longitudes and latitudes.
    fn distance(&self, units: &TextArg) -> AResult<Float64Array> {
        let units = (0..self.num_rows)
            .map(|row| units.value(row).and_then(Unit::from_iri))
            .collect::<Vec<_>>();
        // The factors for converting planar distances
        let factors = units
            .iter()
            .enumerate()
            .map(|(row, unit)| match unit {
                Some(Unit::Length(metres)) => {
                    let metres_per_unit = self.lhs_crs(row).metres_per_unit()?;
                    Some(metres_per_unit / metres)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if factors.iter().all(Option::is_none) {
            return self.lon_lat_distance(&units);
        }

        let planar = call_double("st_distance", &self.align(true)?, self.num_rows)?;
        let other = if factors.iter().any(Option::is_none) {
            // Rows with planar distances do not have to be computed.
            let units = units
                .into_iter()
                .zip(&factors)
                .map(|(unit, factor)| unit.filter(|_| factor.is_none()))
                .collect::<Vec<_>>();
            self.lon_lat_distance(&units)?
        } else {
            Float64Array::new_null(self.num_rows)
        };
        factors
            .into_iter()
            .enumerate()
            .map(|(row, factor)| match factor {
                Some(factor) => {
                    // The distance to an empty geometry is not defined.
                    if planar.is_null(row)
                        || self.lhs.is_empty(row)?
                        || self.rhs.is_empty(row)?
                    {
                        return Ok(None);
                    }
                    Ok(Some(planar.value(row) * factor))
                }
                None => Ok(other.is_valid(row).then(|| other.value(row))),
            })
            .collect()
    }

    /// Computes distances with longitude/latitude coordinates. Rows without unit are null.
    fn lon_lat_distance(&self, units: &[Option<Unit>]) -> AResult<Float64Array> {
        let lhs = self.lhs.to_lon_lat(&self.lhs_crs)?;
        let rhs = self.rhs.to_lon_lat(&self.rhs_crs)?;
        let args = [lhs.prepare(true)?, rhs.prepare(true)?];

        let requires_angle = units.iter().any(|u| matches!(u, Some(Unit::Angle(_))));
        let angles = requires_angle
            .then(|| call_double("st_distance", &args, self.num_rows))
            .transpose()?;
        let requires_length = units.iter().any(|u| matches!(u, Some(Unit::Length(_))));
        let intersects = requires_length
            .then(|| call_boolean("st_intersects", &args, self.num_rows))
            .transpose()?;

        let mut lhs_lengths = LengthOperands::new(&lhs);
        let mut rhs_lengths = LengthOperands::new(&rhs);
        units
            .iter()
            .enumerate()
            .map(|(row, unit)| match (unit, &angles, &intersects) {
                (Some(Unit::Angle(degrees)), Some(angles), _) => {
                    // The distance to an empty geometry is not defined.
                    if angles.is_null(row)
                        || self.lhs.is_empty(row)?
                        || self.rhs.is_empty(row)?
                    {
                        return Ok(None);
                    }
                    Ok(Some(angles.value(row) / degrees))
                }
                (Some(Unit::Length(metres)), _, Some(intersects)) => {
                    if intersects.is_null(row) {
                        return Ok(None);
                    }
                    let (Some(lhs), Some(rhs)) =
                        (lhs_lengths.get(row)?, rhs_lengths.get(row)?)
                    else {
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

/// Computes buffers. As for distances, lengths are planar in projected CRSs. Otherwise, the buffer is
/// computed with longitude/latitude coordinates and transformed to the CRS of the geometry.
fn buffer(
    geometry: &GeometryArg,
    crs: &[Crs],
    radius: &Float64Array,
    units: &TextArg,
    num_rows: usize,
) -> AResult<GeometryFamilyArray> {
    let crs = |row: usize| crs[if geometry.is_scalar { 0 } else { row }];
    // The CRSs in which the buffers are computed
    let mut buffer_crs = Vec::with_capacity(num_rows);
    let is_valid = to_arg(
        prepare_operand(geometry.array.wkb(), true)?,
        geometry.is_scalar,
    );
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
            buffer_crs.push(Crs::LonLat);
            projections.push(None);
            geometries.push(None);
            distances.push(None);
            continue;
        };
        let wkb = geometry.array.wkb();
        let wkb = wkb.value(row_index(wkb, geometry.is_scalar, row));
        if let (Unit::Length(metres), Some(metres_per_unit)) =
            (unit, crs(row).metres_per_unit())
        {
            buffer_crs.push(crs(row));
            projections.push(None);
            geometries.push(Some(wkb.to_vec()));
            distances.push(Some(radius * metres / metres_per_unit));
            continue;
        }

        buffer_crs.push(Crs::LonLat);
        let wkb = transform(wkb, crs(row), Crs::LonLat)?;
        match (unit, wkb) {
            (_, None) => {
                projections.push(None);
                geometries.push(None);
                distances.push(None);
            }
            (Unit::Angle(degrees), wkb) => {
                projections.push(None);
                geometries.push(wkb);
                distances.push(Some(radius * degrees));
            }
            (Unit::Length(metres), Some(wkb)) => {
                // Each geometry has its own projection.
                let projected = LocalProjection::project(&wkb, radius * metres)?;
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

    let mut result = Vec::with_capacity(num_rows);
    for (row, (wkb, projection)) in buffers.iter().zip(projections).enumerate() {
        let buffer = match (wkb, projection) {
            (Some(wkb), Some(projection)) => projection.unproject(wkb)?,
            (wkb, _) => wkb.map(<[u8]>::to_vec),
        };
        result.push(match buffer {
            Some(wkb) => transform(&wkb, buffer_crs[row], crs(row))?,
            None => None,
        });
    }
    Ok(geometry.with_wkb(result.into_iter()))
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
