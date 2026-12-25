//! The representation of geometries, and parsing and writing `geo:wktLiteral`s.
//!
//! Geometries are represented as WKB together with the IRI of their CRS. The coordinates of CRS84 and
//! EPSG:4326 are always stored as longitude (x) and latitude (y). For all other CRSs, the coordinates
//! are stored in the same order as in the literal (see [`crs`](crate::crs)).

use crate::vocab::{CRS84, EPSG_4326};
use datafusion::arrow::error::ArrowError;
use geo::{Coord, Geometry, LineString, MultiPoint, Point, Polygon};
use geo_traits::to_geo::{ToGeoLineString, ToGeoMultiLineString, ToGeoPolygon};
use geo_traits::{
    GeometryCollectionTrait, GeometryTrait, GeometryType, MultiPointTrait,
    MultiPolygonTrait, PointTrait,
};
use rdf_fusion_common::AResult;
use std::borrow::Cow;
use wkb::reader::read_wkb;
use wkb::writer::{WriteOptions, write_geometry};
use wkt::Wkt;
use wkt::types::{Coord as WktCoord, GeometryCollection, LineString as WktLineString};

/// The serialization of a geometry literal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Serialization {
    /// `geo:wktLiteral`
    Wkt,
    /// `geo:gmlLiteral`
    Gml,
}

/// The value of a geometry literal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedGeometry<'a> {
    /// The geometry. See the documentation of the module for the axis order.
    pub wkb: Vec<u8>,
    /// The IRI of the CRS.
    pub crs: Cow<'a, str>,
    /// The serialization of the literal.
    pub serialization: Serialization,
}

/// Returns whether the literals of the CRS contain the latitude before the longitude.
pub fn has_lat_lon_order(crs: &str) -> bool {
    crs == EPSG_4326
}

/// Parses the lexical form of a `geo:wktLiteral`.
///
/// Returns [None] if the literal is invalid. This includes geometries that cannot be processed by
/// GEOS (e.g., polygons whose rings are not closed) but not polygons that violate the topological
/// rules (e.g., self-intersections). Literals with unsupported CRSs are valid.
pub fn parse_wkt_literal(value: &str) -> Option<ParsedGeometry<'_>> {
    let value = value.trim();
    let (crs, wkt) = match value.strip_prefix('<') {
        Some(rest) => {
            let (iri, wkt) = rest.split_once('>')?;
            if iri.is_empty() || !wkt.is_empty() && !wkt.starts_with(char::is_whitespace)
            {
                return None;
            }
            (iri, wkt.trim_start())
        }
        None => (CRS84, value),
    };

    // An empty literal is an empty geometry (Requirement 14 in GeoSPARQL 1.1).
    let geometry = if wkt.is_empty() {
        Wkt::GeometryCollection(GeometryCollection::empty(wkt::types::Dimension::XY))
    } else {
        wkt.parse::<Wkt<f64>>().ok()?
    };
    Some(ParsedGeometry {
        wkb: to_wkb(&geometry, crs)?,
        crs: Cow::Borrowed(crs),
        serialization: Serialization::Wkt,
    })
}

/// Converts the geometry of a literal to WKB. Returns [None] if GEOS cannot process it.
pub fn to_wkb(geometry: &Wkt<f64>, crs: &str) -> Option<Vec<u8>> {
    if !is_well_formed(geometry) {
        return None;
    }
    let mut wkb = Vec::new();
    write_geometry(&mut wkb, geometry, &WriteOptions::default()).ok()?;
    if has_lat_lon_order(crs) {
        swap_xy(&mut wkb).ok()?;
    }
    Some(wkb)
}

/// Creates the lexical form of a `geo:wktLiteral`. The IRI of the default CRS is omitted.
pub fn format_wkt_literal(wkb: &[u8], crs: &str) -> AResult<String> {
    let mut result = String::new();
    if crs != CRS84 {
        result.push('<');
        result.push_str(crs);
        result.push_str("> ");
    }

    let swapped;
    let wkb = if has_lat_lon_order(crs) {
        let mut bytes = wkb.to_vec();
        swap_xy(&mut bytes)?;
        swapped = bytes;
        &swapped
    } else {
        wkb
    };
    let geometry = read_geometry(wkb)?;
    wkt::to_wkt::write_geometry(&mut result, &geometry)
        .map_err(|err| ArrowError::ExternalError(Box::new(err)))?;
    Ok(result)
}

/// Reads a WKB geometry that has been created by this crate.
pub fn read_geometry(wkb: &[u8]) -> AResult<wkb::reader::Wkb<'_>> {
    read_wkb(wkb).map_err(|err| ArrowError::ExternalError(Box::new(err)))
}

/// Writes a [`Geometry`] as WKB.
pub fn write_geo(geometry: &Geometry) -> AResult<Vec<u8>> {
    let mut wkb = Vec::new();
    write_geometry(&mut wkb, geometry, &WriteOptions::default())
        .map_err(|err| ArrowError::ExternalError(Box::new(err)))?;
    Ok(wkb)
}

/// Converts the geometry to its two-dimensional [`Geometry`].
///
/// Points without coordinates are not supported by [`geo`] and are therefore removed.
pub fn to_geo(geometry: &impl GeometryTrait<T = f64>) -> Geometry {
    match geometry.as_type() {
        GeometryType::Point(point) => match to_geo_point(point) {
            Some(point) => Geometry::Point(point),
            None => Geometry::MultiPoint(MultiPoint::new(vec![])),
        },
        GeometryType::LineString(line) => Geometry::LineString(line.to_line_string()),
        GeometryType::Polygon(polygon) => Geometry::Polygon(polygon.to_polygon()),
        GeometryType::MultiPoint(points) => Geometry::MultiPoint(MultiPoint::new(
            points.points().filter_map(|p| to_geo_point(&p)).collect(),
        )),
        GeometryType::MultiLineString(lines) => {
            Geometry::MultiLineString(lines.to_multi_line_string())
        }
        GeometryType::MultiPolygon(polygons) => {
            Geometry::MultiPolygon(polygons.polygons().map(|p| p.to_polygon()).collect())
        }
        GeometryType::GeometryCollection(collection) => Geometry::GeometryCollection(
            collection.geometries().map(|g| to_geo(&g)).collect(),
        ),
        // WKB has none of the remaining types (rectangles, triangles, lines).
        _ => Geometry::GeometryCollection(geo::GeometryCollection::default()),
    }
}

fn to_geo_point(point: &impl PointTrait<T = f64>) -> Option<Point> {
    use geo_traits::CoordTrait;
    point
        .coord()
        .map(|c| Point::new(c.x(), c.y()))
        .filter(|p| !p.x().is_nan() && !p.y().is_nan())
}

/// Checks the rules that are required for creating a GEOS geometry.
fn is_well_formed(geometry: &Wkt<f64>) -> bool {
    fn is_finite(coord: &WktCoord<f64>) -> bool {
        coord.x.is_finite()
            && coord.y.is_finite()
            && coord.z.is_none_or(f64::is_finite)
            && coord.m.is_none_or(f64::is_finite)
    }
    fn is_line(line: &WktLineString<f64>) -> bool {
        line.coords().len() != 1 && line.coords().iter().all(is_finite)
    }
    fn is_ring(line: &WktLineString<f64>) -> bool {
        let coords = line.coords();
        coords.len() >= 4
            && coords.first().map(|c| (c.x, c.y)) == coords.last().map(|c| (c.x, c.y))
            && coords.iter().all(is_finite)
    }

    match geometry {
        Wkt::Point(p) => p.coord().is_none_or(is_finite),
        Wkt::LineString(l) => is_line(l),
        Wkt::Polygon(p) => p.rings().iter().all(is_ring),
        Wkt::MultiPoint(p) => p.points().iter().all(|p| p.coord().is_none_or(is_finite)),
        Wkt::MultiLineString(l) => l.line_strings().iter().all(is_line),
        Wkt::MultiPolygon(p) => {
            p.polygons().iter().all(|p| p.rings().iter().all(is_ring))
        }
        Wkt::GeometryCollection(c) => c.geometries().iter().all(is_well_formed),
    }
}

/// Swaps the first two ordinates of all coordinates in the given WKB.
pub(crate) fn swap_xy(wkb: &mut [u8]) -> AResult<()> {
    let end = swap_xy_at(wkb, 0)
        .ok_or_else(|| ArrowError::ComputeError("Invalid WKB".to_owned()))?;
    debug_assert_eq!(end, wkb.len(), "WKB must be consumed completely");
    Ok(())
}

/// Swaps the ordinates of the geometry starting at `pos` and returns the end of the geometry.
fn swap_xy_at(wkb: &mut [u8], pos: usize) -> Option<usize> {
    const NUM_BYTES_ORDINATE: usize = 8;

    fn read_u32(wkb: &[u8], pos: usize, little_endian: bool) -> Option<u32> {
        let bytes = wkb.get(pos..pos + 4)?.try_into().ok()?;
        Some(if little_endian {
            u32::from_le_bytes(bytes)
        } else {
            u32::from_be_bytes(bytes)
        })
    }
    fn swap_coords(
        wkb: &mut [u8],
        pos: usize,
        count: u32,
        num_ordinates: usize,
    ) -> Option<usize> {
        let stride = num_ordinates * NUM_BYTES_ORDINATE;
        let end = pos + stride * count as usize;
        for coord in wkb.get_mut(pos..end)?.chunks_exact_mut(stride) {
            let (x, rest) = coord.split_at_mut(NUM_BYTES_ORDINATE);
            x.swap_with_slice(&mut rest[..NUM_BYTES_ORDINATE]);
        }
        Some(end)
    }

    let little_endian = *wkb.get(pos)? == 1;
    let code = read_u32(wkb, pos + 1, little_endian)?;
    let num_ordinates = match code / 1000 {
        0 => 2,
        1 | 2 => 3,
        3 => 4,
        _ => return None,
    };
    let mut pos = pos + 5;
    if code % 1000 == 1 {
        return swap_coords(wkb, pos, 1, num_ordinates);
    }

    let count = read_u32(wkb, pos, little_endian)?;
    pos += 4;
    match code % 1000 {
        2 => swap_coords(wkb, pos, count, num_ordinates),
        3 => {
            for _ in 0..count {
                let num_coords = read_u32(wkb, pos, little_endian)?;
                pos = swap_coords(wkb, pos + 4, num_coords, num_ordinates)?;
            }
            Some(pos)
        }
        4..=7 => {
            for _ in 0..count {
                pos = swap_xy_at(wkb, pos)?;
            }
            Some(pos)
        }
        _ => None,
    }
}

/// The points and line segments of a geometry. The interior of polygons is not represented.
#[derive(Debug, Default)]
pub struct Parts {
    /// The points (excluding the end points of `segments`).
    pub points: Vec<Coord>,
    /// The segments of all line strings and rings.
    pub segments: Vec<[Coord; 2]>,
}

impl Parts {
    /// Extracts the parts of the given WKB geometry.
    pub fn from_wkb(wkb: &[u8]) -> AResult<Self> {
        let mut result = Self::default();
        result.add(&to_geo(&read_geometry(wkb)?));
        Ok(result)
    }

    /// Returns whether there are neither points nor segments.
    pub fn is_empty(&self) -> bool {
        self.points.is_empty() && self.segments.is_empty()
    }

    /// Returns all coordinates.
    pub fn coords(&self) -> impl Iterator<Item = Coord> + '_ {
        self.points
            .iter()
            .copied()
            .chain(self.segments.iter().flatten().copied())
    }

    fn add(&mut self, geometry: &Geometry) {
        match geometry {
            Geometry::Point(p) => self.points.push(p.0),
            Geometry::MultiPoint(p) => self.points.extend(p.iter().map(|p| p.0)),
            Geometry::LineString(l) => self.add_line(l),
            Geometry::MultiLineString(l) => l.iter().for_each(|l| self.add_line(l)),
            Geometry::Polygon(p) => self.add_polygon(p),
            Geometry::MultiPolygon(p) => p.iter().for_each(|p| self.add_polygon(p)),
            Geometry::GeometryCollection(c) => c.iter().for_each(|g| self.add(g)),
            Geometry::Line(_) | Geometry::Rect(_) | Geometry::Triangle(_) => {
                unreachable!("Not created by to_geo")
            }
        }
    }

    fn add_line(&mut self, line: &LineString) {
        self.segments.extend(line.lines().map(|l| [l.start, l.end]));
    }

    fn add_polygon(&mut self, polygon: &Polygon) {
        self.add_line(polygon.exterior());
        polygon.interiors().iter().for_each(|r| self.add_line(r));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(literal: &str) -> Option<String> {
        parse_wkt_literal(literal).map(|g| format_wkt_literal(&g.wkb, &g.crs).unwrap())
    }

    #[test]
    fn all_geometry_types_round_trip() {
        for wkt in [
            "POINT(1.5 2)",
            "POINT EMPTY",
            "POINT Z(1 2 3)",
            "POINT ZM(1 2 3 4)",
            "LINESTRING(0 1,2 3)",
            "POLYGON((0 0,4 0,4 5,0 0),(1 1,2 1,2 2,1 1))",
            "MULTIPOINT((1 2),(3 4))",
            "MULTILINESTRING((0 1,2 3),(4 5,6 7))",
            "MULTIPOLYGON(((0 0,4 0,4 5,0 0)),((10 10,14 10,14 15,10 10)))",
            "GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 1,2 3))",
            "GEOMETRYCOLLECTION EMPTY",
        ] {
            assert_eq!(round_trip(wkt).as_deref(), Some(wkt));
            // The swapped representation must have the same literal.
            let literal = format!("<{EPSG_4326}> {wkt}");
            assert_eq!(round_trip(&literal), Some(literal));
        }
    }

    #[test]
    fn epsg_4326_is_stored_as_lon_lat() {
        let literal = format!("<{EPSG_4326}> POINT(48 16)");
        let lat_lon = parse_wkt_literal(&literal).unwrap();
        let lon_lat = parse_wkt_literal("POINT(16 48)").unwrap();
        assert_eq!(lat_lon.wkb, lon_lat.wkb);
        assert_eq!(lat_lon.crs, EPSG_4326);
    }

    #[test]
    fn default_crs_is_omitted() {
        assert_eq!(
            round_trip(&format!("\n <{CRS84}>  POINT(1 2) ")).as_deref(),
            Some("POINT(1 2)")
        );
    }

    #[test]
    fn unsupported_crs_keeps_axis_order() {
        let literal = "<http://www.opengis.net/def/crs/EPSG/0/31256> POINT(1 2)";
        assert_eq!(round_trip(literal).as_deref(), Some(literal));
    }

    #[test]
    fn empty_literal_is_empty_geometry() {
        assert_eq!(round_trip("").as_deref(), Some("GEOMETRYCOLLECTION EMPTY"));
        let literal = format!("<{EPSG_4326}>");
        assert_eq!(
            round_trip(&literal),
            Some(format!("{literal} GEOMETRYCOLLECTION EMPTY"))
        );
    }

    #[test]
    fn invalid_literals() {
        let nested = "GEOMETRYCOLLECTION(".repeat(100_000);
        for literal in [
            "POINT(1)",
            "POINT(a b)",
            "POINT(1e999 0)",
            "POINT(nan 0)",
            "LINESTRING(1 2)",
            "POLYGON((0 0,1 0,1 1))",
            "POLYGON((0 0,1 0,0 0))",
            "POLYGON((0 0,1 0,1 1,0 1))",
            "GEOMETRYCOLLECTION(LINESTRING(1 2))",
            "CIRCLE(1 2)",
            "<http://example.org",
            "<> POINT(1 2)",
            "<http://www.opengis.net/def/crs/OGC/1.3/CRS84>POINT(1 2)",
            nested.as_str(),
        ] {
            assert_eq!(parse_wkt_literal(literal), None, "{literal:.60}");
        }
    }
}
