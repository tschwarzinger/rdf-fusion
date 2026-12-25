//! The topological relations of GeoSPARQL.

use crate::geometry::{read_geometry, write_geo};
use crate::sedona::{Arg, call_boolean, call_relate};
use datafusion::arrow::array::{Array, BinaryArray, BooleanArray};
use geo_traits::{
    CoordTrait, GeometryCollectionTrait, GeometryTrait, GeometryType, LineStringTrait,
    MultiLineStringTrait, MultiPointTrait, MultiPolygonTrait, PointTrait, PolygonTrait,
};
use rdf_fusion_common::AResult;

/// A binary topological relation between two geometries.
///
/// The relations are defined by DE-9IM patterns (see Tables 5 to 7 in GeoSPARQL 1.1). The simple
/// feature relations use the predicates of GEOS, which implement these patterns, as spatial joins
/// use the same predicates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Relation {
    SfEquals,
    SfDisjoint,
    SfIntersects,
    SfTouches,
    SfCrosses,
    SfWithin,
    SfContains,
    SfOverlaps,
    EhEquals,
    EhDisjoint,
    EhMeet,
    EhOverlap,
    EhCovers,
    EhCoveredBy,
    EhInside,
    EhContains,
    Rcc8Eq,
    Rcc8Dc,
    Rcc8Ec,
    Rcc8Po,
    Rcc8Tppi,
    Rcc8Tpp,
    Rcc8Ntpp,
    Rcc8Ntppi,
}

/// How to evaluate a [`Relation`].
enum Evaluation {
    /// A predicate of SedonaDB (implemented by GEOS).
    Predicate(&'static str),
    /// One of the DE-9IM patterns must match.
    Patterns(&'static [&'static str]),
}

impl Relation {
    /// All relations.
    pub const ALL: [Relation; 24] = [
        Relation::SfEquals,
        Relation::SfDisjoint,
        Relation::SfIntersects,
        Relation::SfTouches,
        Relation::SfCrosses,
        Relation::SfWithin,
        Relation::SfContains,
        Relation::SfOverlaps,
        Relation::EhEquals,
        Relation::EhDisjoint,
        Relation::EhMeet,
        Relation::EhOverlap,
        Relation::EhCovers,
        Relation::EhCoveredBy,
        Relation::EhInside,
        Relation::EhContains,
        Relation::Rcc8Eq,
        Relation::Rcc8Dc,
        Relation::Rcc8Ec,
        Relation::Rcc8Po,
        Relation::Rcc8Tppi,
        Relation::Rcc8Tpp,
        Relation::Rcc8Ntpp,
        Relation::Rcc8Ntppi,
    ];

    /// The local name of the function in the `geof:` namespace.
    pub fn name(self) -> &'static str {
        match self {
            Relation::SfEquals => "sfEquals",
            Relation::SfDisjoint => "sfDisjoint",
            Relation::SfIntersects => "sfIntersects",
            Relation::SfTouches => "sfTouches",
            Relation::SfCrosses => "sfCrosses",
            Relation::SfWithin => "sfWithin",
            Relation::SfContains => "sfContains",
            Relation::SfOverlaps => "sfOverlaps",
            Relation::EhEquals => "ehEquals",
            Relation::EhDisjoint => "ehDisjoint",
            Relation::EhMeet => "ehMeet",
            Relation::EhOverlap => "ehOverlap",
            Relation::EhCovers => "ehCovers",
            Relation::EhCoveredBy => "ehCoveredBy",
            Relation::EhInside => "ehInside",
            Relation::EhContains => "ehContains",
            Relation::Rcc8Eq => "rcc8eq",
            Relation::Rcc8Dc => "rcc8dc",
            Relation::Rcc8Ec => "rcc8ec",
            Relation::Rcc8Po => "rcc8po",
            Relation::Rcc8Tppi => "rcc8tppi",
            Relation::Rcc8Tpp => "rcc8tpp",
            Relation::Rcc8Ntpp => "rcc8ntpp",
            Relation::Rcc8Ntppi => "rcc8ntppi",
        }
    }

    fn evaluation(self) -> Evaluation {
        use Evaluation::{Patterns, Predicate};
        match self {
            // The pattern in the standard (TFFFTFFFT) can never match points and closed lines, as
            // their boundary is empty. We use the definition of the Simple Features standard: each
            // geometry contains the other one. Hence, empty geometries are equal.
            Relation::SfEquals => Predicate("st_equals"),
            Relation::SfDisjoint => Predicate("st_disjoint"),
            Relation::SfIntersects => Predicate("st_intersects"),
            Relation::SfTouches => Predicate("st_touches"),
            Relation::SfCrosses => Predicate("st_crosses"),
            Relation::SfWithin => Predicate("st_within"),
            Relation::SfContains => Predicate("st_contains"),
            Relation::SfOverlaps => Predicate("st_overlaps"),
            Relation::EhEquals => Patterns(&["TFFFTFFFT"]),
            Relation::EhDisjoint => Patterns(&["FF*FF****"]),
            Relation::EhMeet => Patterns(&["FT*******", "F**T*****", "F***T****"]),
            Relation::EhOverlap => Patterns(&["T*T***T**"]),
            Relation::EhCovers => Patterns(&["T*TFT*FF*"]),
            Relation::EhCoveredBy => Patterns(&["TFF*TFT**"]),
            Relation::EhInside => Patterns(&["TFF*FFT**"]),
            Relation::EhContains => Patterns(&["T*TFF*FF*"]),
            Relation::Rcc8Eq => Patterns(&["TFFFTFFFT"]),
            Relation::Rcc8Dc => Patterns(&["FFTFFTTTT"]),
            Relation::Rcc8Ec => Patterns(&["FFTFTTTTT"]),
            Relation::Rcc8Po => Patterns(&["TTTTTTTTT"]),
            Relation::Rcc8Tppi => Patterns(&["TTTFTTFFT"]),
            Relation::Rcc8Tpp => Patterns(&["TFFTTFTTT"]),
            Relation::Rcc8Ntpp => Patterns(&["TFFTFFTTT"]),
            Relation::Rcc8Ntppi => Patterns(&["TTTFFTFFT"]),
        }
    }

    /// Returns the name of SedonaDB's predicate that is equivalent to this relation (for operands
    /// that have been prepared with [`prepare_operand`]).
    pub fn predicate(self) -> Option<&'static str> {
        match self.evaluation() {
            Evaluation::Predicate(name) => Some(name),
            Evaluation::Patterns(_) => None,
        }
    }

    /// Returns whether only geometries that intersect can be in this relation.
    pub fn implies_intersects(self) -> bool {
        !matches!(
            self,
            Relation::SfDisjoint | Relation::EhDisjoint | Relation::Rcc8Dc
        )
    }

    /// Returns whether the relation is defined for (non-empty) geometry collections.
    pub fn supports_collections(self) -> bool {
        matches!(self, Relation::SfDisjoint | Relation::SfIntersects)
    }

    /// Evaluates the relation. The operands must have been prepared with [`prepare_operand`].
    pub fn evaluate(self, lhs: Arg, rhs: Arg, num_rows: usize) -> AResult<BooleanArray> {
        let args = [lhs, rhs];
        match self.evaluation() {
            Evaluation::Predicate(name) => call_boolean(name, &args, num_rows),
            Evaluation::Patterns(patterns) => Ok(call_relate(&args, num_rows)?
                .iter()
                .map(|matrix| {
                    matrix.map(|m| patterns.iter().any(|p| matches_pattern(m, p)))
                })
                .collect()),
        }
    }
}

/// Checks whether a string is a valid DE-9IM pattern.
pub fn is_valid_pattern(pattern: &str) -> bool {
    pattern.len() == 9
        && pattern
            .bytes()
            .all(|b| matches!(b, b'T' | b'F' | b'*' | b'0' | b'1' | b'2'))
}

/// Checks whether the DE-9IM matrix matches the pattern.
pub fn matches_pattern(matrix: &str, pattern: &str) -> bool {
    matrix.len() == pattern.len()
        && matrix.bytes().zip(pattern.bytes()).all(|(m, p)| match p {
            b'*' => true,
            b'T' => m != b'F',
            p => m == p,
        })
}

/// Prepares geometries for topological relations (and other functions that require valid
/// geometries). The operands of spatial joins are prepared in the same way.
///
/// - Topologically invalid geometries (e.g., polygons with self-intersections) are null, as the
///   relations are not defined for them. GEOS either reports an error or computes an arbitrary
///   result, depending on the used algorithm.
/// - Non-empty geometry collections are null if `allow_collections` is false.
/// - Empty geometries are represented as `POINT EMPTY`, as the relations do not distinguish them.
pub fn prepare_operand(
    geometries: &BinaryArray,
    allow_collections: bool,
) -> AResult<BinaryArray> {
    let point_empty = crate::geometry::parse_wkt_literal("POINT EMPTY")
        .map(|geometry| geometry.wkb)
        .unwrap_or_default();

    let mut is_simple = true;
    let mut result = Vec::with_capacity(geometries.len());
    for wkb in geometries {
        let Some(wkb) = wkb else {
            result.push(None);
            continue;
        };
        let geometry = read_geometry(wkb)?;
        let is_point = matches!(geometry.as_type(), GeometryType::Point(_));
        let is_collection =
            matches!(geometry.as_type(), GeometryType::GeometryCollection(_));
        result.push(if is_empty(&geometry) {
            Some(point_empty.as_slice())
        } else if is_collection && !allow_collections {
            None
        } else {
            is_simple &= is_point;
            Some(wkb)
        });
    }
    let result = BinaryArray::from(result);
    if is_simple {
        return Ok(result); // Points are always valid.
    }

    let num_rows = result.len();
    let is_valid =
        call_boolean("st_isvalid", &[Arg::Geometry(result.clone())], num_rows)?;
    if is_valid.true_count() == num_rows - result.null_count() {
        return Ok(result);
    }
    Ok(result
        .iter()
        .zip(&is_valid)
        .map(|(wkb, is_valid)| wkb.filter(|_| is_valid == Some(true)))
        .collect())
}

/// The coordinates of the point that represents empty geometries (see [`replace_empty_geometries`]).
///
/// The bounding boxes in SedonaDB's index have single precision.
const EMPTY_PLACEHOLDER: f64 = 1e30;

/// Replaces empty geometries with a point outside any coordinate system.
///
/// Spatial indexes do not contain empty geometries. For [`Relation::SfEquals`], which holds for two
/// empty geometries, this replacement leads to the same result. No meaningful geometry in a supported
/// CRS is equal to this point.
pub fn replace_empty_geometries(geometries: &BinaryArray) -> AResult<BinaryArray> {
    let point = geo::Point::new(EMPTY_PLACEHOLDER, EMPTY_PLACEHOLDER);
    let point = write_geo(&geo::Geometry::Point(point))?;
    geometries
        .iter()
        .map(|wkb| match wkb {
            Some(wkb) if is_empty(&read_geometry(wkb)?) => Ok(Some(point.clone())),
            wkb => Ok(wkb.map(<[u8]>::to_vec)),
        })
        .collect()
}

/// Returns whether an operand is empty or represents an empty geometry (see
/// [`replace_empty_geometries`]).
pub fn is_empty_operand(wkb: &[u8]) -> AResult<bool> {
    let geometry = read_geometry(wkb)?;
    let is_placeholder = match geometry.as_type() {
        GeometryType::Point(point) => point
            .coord()
            .is_some_and(|c| c.x() == EMPTY_PLACEHOLDER && c.y() == EMPTY_PLACEHOLDER),
        _ => false,
    };
    Ok(is_placeholder || is_empty(&geometry))
}

/// Returns whether the geometry does not have any coordinates.
pub fn is_empty(geometry: &impl GeometryTrait<T = f64>) -> bool {
    fn is_empty_point(point: &impl PointTrait<T = f64>) -> bool {
        point.coord().is_none_or(|c| c.x().is_nan())
    }
    fn is_empty_polygon(polygon: &impl PolygonTrait<T = f64>) -> bool {
        polygon.exterior().is_none_or(|r| r.num_coords() == 0)
    }
    match geometry.as_type() {
        GeometryType::Point(p) => is_empty_point(p),
        GeometryType::LineString(l) => l.num_coords() == 0,
        GeometryType::Polygon(p) => is_empty_polygon(p),
        GeometryType::MultiPoint(p) => p.points().all(|p| is_empty_point(&p)),
        GeometryType::MultiLineString(l) => l.line_strings().all(|l| l.num_coords() == 0),
        GeometryType::MultiPolygon(p) => p.polygons().all(|p| is_empty_polygon(&p)),
        GeometryType::GeometryCollection(c) => c.geometries().all(|g| is_empty(&g)),
        _ => false,
    }
}
