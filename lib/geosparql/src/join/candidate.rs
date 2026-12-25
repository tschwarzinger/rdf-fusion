//! The inputs of spatial joins.
//!
//! SedonaDB's join first searches for pairs with overlapping bounding rectangles. All rectangles have
//! longitude/latitude coordinates, independent of the CRSs of the geometries. Two kinds of inputs are
//! distinguished:
//!
//! - *Exact* inputs are regular geometries with longitude/latitude coordinates. A relation between
//!   two of them can be evaluated directly.
//! - *Inexact* inputs only define the rectangle. Optionally, they contain the original geometry and
//!   its CRS, such that a relation can be evaluated in the CRS of the first geometry.
//!
//! Exact inputs are never geometry collections. Hence, inexact inputs are encoded as collections,
//! whose first two points are the corners of the rectangle.

use crate::crs::{Crs, transform};
use crate::geometry::write_geo;
use datafusion::arrow::error::ArrowError;
use geo::{Coord, Geometry, LineString, Rect, coord};
use rdf_fusion_common::AResult;
use sedona_geometry::bounds::wkb_bounds_xy;
use sedona_geometry::interval::IntervalTrait;

/// The number of bytes of a two-dimensional point.
const POINT_SIZE: usize = 21;

/// The number of bytes before the first geometry of a collection.
const HEADER_SIZE: usize = 9;

/// The rectangle that contains all longitudes and latitudes that PROJ accepts.
pub fn world() -> Rect {
    Rect::new((-600.0, -90.0), (600.0, 90.0))
}

/// The original geometry of an inexact input.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Original<'a> {
    /// The geometry in its own CRS.
    pub wkb: &'a [u8],
    /// The CRS of the geometry.
    pub crs: Crs,
    /// Whether the geometry is the first argument of the relation.
    pub is_first: bool,
}

/// Creates an inexact input.
pub fn encode_inexact(rect: Rect, original: Option<Original<'_>>) -> Vec<u8> {
    fn write_point(result: &mut Vec<u8>, x: f64, y: f64) {
        result.push(1);
        result.extend(1u32.to_le_bytes());
        result.extend(x.to_le_bytes());
        result.extend(y.to_le_bytes());
    }

    let len = original.map_or(0, |o| o.wkb.len());
    let mut result = Vec::with_capacity(HEADER_SIZE + 3 * POINT_SIZE + len);
    result.push(1);
    result.extend(7u32.to_le_bytes());
    result.extend((if original.is_some() { 4u32 } else { 2 }).to_le_bytes());
    write_point(&mut result, rect.min().x, rect.min().y);
    write_point(&mut result, rect.max().x, rect.max().y);
    if let Some(original) = original {
        let code = match original.crs {
            Crs::LonLat => -1.0,
            Crs::Epsg(code) => f64::from(code),
        };
        let is_first = f64::from(u8::from(original.is_first));
        write_point(&mut result, code, is_first);
        result.extend(original.wkb);
    }
    result
}

/// Returns whether the input is an inexact input.
pub fn is_inexact(wkb: &[u8]) -> bool {
    is_collection(wkb)
}

/// Returns whether the geometry is a geometry collection.
fn is_collection(wkb: &[u8]) -> bool {
    let code = wkb.get(1..5).and_then(|bytes| bytes.try_into().ok());
    code.map(|code| match wkb[0] {
        1 => u32::from_le_bytes(code),
        _ => u32::from_be_bytes(code),
    })
    .is_some_and(|code| code % 1000 == 7)
}

/// Returns the original geometry of an inexact input.
pub fn decode_original(wkb: &[u8]) -> Option<Original<'_>> {
    const START: usize = HEADER_SIZE + 2 * POINT_SIZE;
    let ordinate = |idx: usize| {
        let start = START + 5 + idx * 8;
        Some(f64::from_le_bytes(
            wkb.get(start..start + 8)?.try_into().ok()?,
        ))
    };
    let code = ordinate(0)?;
    Some(Original {
        wkb: wkb.get(START + POINT_SIZE..)?,
        crs: if code < 0.0 {
            Crs::LonLat
        } else {
            Crs::Epsg(code as u32)
        },
        is_first: ordinate(1)? > 0.0,
    })
}

/// Returns the rectangle of an input for the index or [None] if the geometry is empty.
pub fn index_rect(wkb: &[u8]) -> AResult<Option<Rect>> {
    if is_inexact(wkb) {
        return bounding_rect(&wkb[..HEADER_SIZE + 2 * POINT_SIZE], 2);
    }
    Ok(bounding_rect(wkb, usize::MAX)?.map(expand_for_other_crs))
}

/// Computes the bounding rectangle of a geometry. For collections, only the first `num_points` points
/// are considered.
fn bounding_rect(wkb: &[u8], num_points: usize) -> AResult<Option<Rect>> {
    let external = |err| ArrowError::ExternalError(Box::new(err));
    if num_points == usize::MAX {
        let bounds = wkb_bounds_xy(wkb).map_err(external)?;
        let (x, y) = (bounds.x(), bounds.y());
        return Ok((!x.is_empty() && !y.is_empty())
            .then(|| Rect::new((x.lo(), y.lo()), (x.hi(), y.hi()))));
    }
    let point = |idx: usize| {
        let start = HEADER_SIZE + idx * POINT_SIZE + 5;
        let ordinate = |start: usize| {
            wkb.get(start..start + 8)
                .and_then(|bytes| bytes.try_into().ok())
                .map(f64::from_le_bytes)
        };
        Some(coord! { x: ordinate(start)?, y: ordinate(start + 8)? })
    };
    match (point(0), point(1)) {
        (Some(min), Some(max)) => Ok(Some(Rect::new(min, max))),
        _ => Err(ArrowError::ComputeError("Invalid WKB".to_owned())),
    }
}

/// Returns whether the geometry is an exact input.
///
/// This is not the case for longitudes outside the usual range (e.g., 190°). Transformations to other
/// CRSs treat them like the corresponding valid longitude.
pub fn is_exact(wkb: &[u8], crs: Crs) -> AResult<bool> {
    if crs != Crs::LonLat || is_collection(wkb) {
        return Ok(false);
    }
    let Some(rect) = bounding_rect(wkb, usize::MAX)? else {
        return Ok(true);
    };
    Ok(!has_valid_latitudes(rect) || (rect.min().x >= -180.0 && rect.max().x <= 180.0))
}

fn has_valid_latitudes(rect: Rect) -> bool {
    rect.min().y >= -90.0 && rect.max().y <= 90.0
}

/// Computes the rectangle of a geometry in any CRS. It contains the geometry after a transformation to
/// any other CRS (projected back to longitude/latitude).
///
/// The rectangle also contains all points with at most the given distance, which is measured in the
/// units of the CRS. Returns [None] if the geometry is empty.
pub fn candidate_rect(wkb: &[u8], crs: Crs, distance: f64) -> AResult<Option<Rect>> {
    let Some(rect) = bounding_rect(wkb, usize::MAX)? else {
        return Ok(None);
    };
    let min = rect.min() - coord! { x: distance, y: distance };
    let max = rect.max() + coord! { x: distance, y: distance };
    if ![min.x, min.y, max.x, max.y].iter().all(|c| c.is_finite()) {
        return Ok(Some(world()));
    }
    if crs == Crs::LonLat {
        let rect = expand_for_other_crs(Rect::new(min, max));
        let is_valid = min.x >= -180.0 && max.x <= 180.0;
        return Ok(Some(if is_valid || !has_valid_latitudes(rect) {
            rect
        } else {
            Rect::new(
                (rect.min().x.min(-180.0), rect.min().y),
                (rect.max().x.max(180.0), rect.max().y),
            )
        }));
    }
    projected_rect(Rect::new(min, max), crs).map(Some)
}

/// Computes a rectangle with longitude/latitude coordinates that contains `rect`.
fn projected_rect(rect: Rect, crs: Crs) -> AResult<Rect> {
    /// The extent (in degrees) up to which transforming the corners is sufficient, as the curvature of
    /// the sides is covered by [`expand_for_other_crs`].
    const MAX_EXTENT: f64 = 0.1;
    /// Accounts for rounding errors in transformations (in degrees).
    const MIN_MARGIN: f64 = 1e-5;

    // The boundary of the image is contained in the image of the boundary.
    let transform_boundary = |points_per_side: u32| -> AResult<Option<Rect>> {
        let corners = rect.to_polygon();
        let points = if rect.width() == 0.0 && rect.height() == 0.0 {
            vec![rect.min(), rect.min()]
        } else {
            corners
                .exterior()
                .lines()
                .flat_map(|side| {
                    (0..points_per_side).map(move |i| {
                        side.start
                            + side.delta() * (f64::from(i) / f64::from(points_per_side))
                    })
                })
                .collect::<Vec<Coord>>()
        };
        let line = write_geo(&Geometry::LineString(LineString::new(points)))?;
        match transform(&line, crs, Crs::LonLat)? {
            Some(line) => bounding_rect(&line, usize::MAX),
            None => Ok(None),
        }
    };

    let mut result = transform_boundary(1)?;
    if result.is_some_and(|r| r.width().max(r.height()) > MAX_EXTENT) {
        result = transform_boundary(16)?;
    }
    let Some(result) = result.filter(|r| r.width() <= 180.0) else {
        // Parts of the rectangle are outside of the CRS, or it crosses the antimeridian.
        return Ok(world());
    };

    let result = expand_for_other_crs(result);
    let max_lat = result.min().y.abs().max(result.max().y.abs());
    let lon_margin = MIN_MARGIN / max_lat.min(89.9).to_radians().cos();
    let (min_x, max_x) = (result.min().x - lon_margin, result.max().x + lon_margin);
    let (min_y, max_y) = (result.min().y - MIN_MARGIN, result.max().y + MIN_MARGIN);
    Ok(if min_x <= -180.0 || max_x >= 180.0 {
        // The longitudes -180 and 180 are equivalent.
        Rect::new((-180.0, min_y), (180.0, max_y))
    } else {
        Rect::new((min_x, min_y), (max_x, max_y))
    })
}

/// Expands the bounding rectangle of a geometry such that it still contains the geometry after a
/// transformation to another CRS.
///
/// Only the vertices are transformed. Hence, the edges are straight lines in the other CRS, which are
/// curves in terms of longitude and latitude. The distance between an edge and such a curve grows
/// quadratically with its length: for a geodesic, it is less than `E² * π / 180 / 16` degrees of
/// latitude if both differences of the coordinates are less than `E` degrees. We use a larger factor,
/// as straight lines in a projection are only similar to geodesics.
fn expand_for_other_crs(rect: Rect) -> Rect {
    const LAT_FACTOR: f64 = 0.005;
    const LON_FACTOR: f64 = 0.01;

    let extent = rect.width().max(rect.height());
    if extent == 0.0 || !has_valid_latitudes(rect) {
        return rect; // Points remain points, and invalid latitudes cannot be transformed.
    }
    let lat_margin = LAT_FACTOR * extent * extent;
    let max_lat = rect.min().y.abs().max(rect.max().y.abs()) + lat_margin;
    let (min_x, max_x) = if max_lat > 89.0 {
        (rect.min().x.min(-180.0), rect.max().x.max(180.0))
    } else {
        let lon_margin = LON_FACTOR * extent * extent / max_lat.to_radians().cos();
        (rect.min().x - lon_margin, rect.max().x + lon_margin)
    };
    Rect::new(
        (min_x, rect.min().y - lat_margin),
        (max_x, rect.max().y + lat_margin),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{parse_wkt_literal, read_geometry};

    fn wkb(wkt: &str) -> Vec<u8> {
        parse_wkt_literal(wkt).unwrap().wkb
    }

    #[test]
    fn inexact_inputs_round_trip() {
        let rect = Rect::new((1.0, 2.0), (3.0, 4.0));
        let input = encode_inexact(rect, None);
        assert!(read_geometry(&input).is_ok());
        assert!(is_inexact(&input));
        assert_eq!(decode_original(&input), None);
        assert_eq!(index_rect(&input).unwrap(), Some(rect));

        let wkb = wkb("GEOMETRYCOLLECTION(POINT(100 200),LINESTRING(1 2,3 4))");
        for (crs, is_first) in [(Crs::Epsg(31256), true), (Crs::LonLat, false)] {
            let original = Original {
                wkb: &wkb,
                crs,
                is_first,
            };
            let input = encode_inexact(rect, Some(original));
            assert!(read_geometry(&input).is_ok());
            assert!(is_inexact(&input));
            assert_eq!(decode_original(&input), Some(original));
            assert_eq!(index_rect(&input).unwrap(), Some(rect));
        }
    }

    #[test]
    fn exact_inputs() {
        for (wkt, expected) in [
            ("POINT(180 90)", true),
            ("POINT(181 90)", false),
            // Cannot be transformed to another CRS
            ("POINT(1000 1000)", true),
            ("POINT EMPTY", true),
            ("GEOMETRYCOLLECTION(POINT(1 2))", false),
        ] {
            assert_eq!(is_exact(&wkb(wkt), Crs::LonLat).unwrap(), expected, "{wkt}");
        }
        assert!(!is_exact(&wkb("POINT(1 2)"), Crs::Epsg(31256)).unwrap());
    }

    /// The edges of a geometry must be within its rectangle, independent of the CRS in which they are
    /// straight lines.
    #[test]
    fn rectangles_contain_edges_in_other_crss() {
        // Web Mercator, LAEA Europe, LCC Europe, Lambert-93, UTM 33N, MGI / Austria GK East
        let crss = [3857, 3035, 3034, 2154, 25833, 31256].map(Crs::Epsg);
        for crs in crss {
            Crs::try_from_iri(&format!(
                "{}{}",
                crate::vocab::EPSG,
                match crs {
                    Crs::Epsg(code) => code,
                    Crs::LonLat => unreachable!(),
                }
            ))
            .unwrap();
        }
        let edges = [
            [(16.0, 48.0), (16.001, 48.001)],
            [(16.0, 48.0), (17.0, 48.0)],
            [(10.0, 45.0), (20.0, 55.0)],
            [(0.0, 60.0), (30.0, 60.0)],
            [(-10.0, 70.0), (30.0, 40.0)],
            [(5.0, 35.0), (5.1, 72.0)],
        ];
        for [start, end] in edges {
            let edge = LineString::from(vec![start, end]);
            let edge = write_geo(&Geometry::LineString(edge)).unwrap();
            let lon_lat = index_rect(&edge).unwrap().unwrap();
            for crs in crss {
                let projected = transform(&edge, Crs::LonLat, crs).unwrap().unwrap();
                let rect = candidate_rect(&projected, crs, 0.0).unwrap().unwrap();
                for other in crss {
                    let other_edge =
                        transform(&edge, Crs::LonLat, other).unwrap().unwrap();
                    let Geometry::LineString(line) =
                        crate::geometry::to_geo(&read_geometry(&other_edge).unwrap())
                    else {
                        unreachable!()
                    };
                    let line = line.lines().next().unwrap();
                    let points = (0..=100)
                        .map(|i| line.start + line.delta() * (f64::from(i) / 100.0))
                        .collect::<Vec<_>>();
                    let curve = write_geo(&Geometry::LineString(LineString::new(points)))
                        .unwrap();
                    let curve = transform(&curve, other, Crs::LonLat).unwrap().unwrap();
                    let curve = bounding_rect(&curve, usize::MAX).unwrap().unwrap();
                    for rect in [lon_lat, rect] {
                        // Datum shifts are not reversed exactly. The margin for this is only part
                        // of the rectangles of projected geometries.
                        const ERROR: f64 = 1e-7;
                        assert!(
                            rect.min().x <= curve.min().x + ERROR
                                && rect.min().y <= curve.min().y + ERROR
                                && rect.max().x >= curve.max().x - ERROR
                                && rect.max().y >= curve.max().y - ERROR,
                            "{start:?} {end:?} {crs:?} {other:?}: {rect:?} {curve:?}"
                        );
                    }
                }
            }
        }
    }
}
