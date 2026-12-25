//! Distances and buffers in metres for geometries with longitude/latitude coordinates.
//!
//! The edges of a geometry are straight lines in the coordinate space (as for the topological
//! relations) and *not* geodesics. Distances are measured along geodesics on the WGS84 ellipsoid.

use crate::geometry::{Parts, read_geometry, to_geo, write_geo};
use geo::{
    Bearing, BoundingRect, Coord, Densify, Destination, Distance, Euclidean, Geodesic,
    Geometry, GeometryCollection, MapCoords, MultiPolygon, Point, Polygon, Rect,
};
use rdf_fusion_common::AResult;

/// The semi-major axis of the WGS84 ellipsoid in metres.
const SEMI_MAJOR_AXIS: f64 = 6_378_137.0;

/// The semi-minor axis of the WGS84 ellipsoid in metres.
const SEMI_MINOR_AXIS: f64 = 6_356_752.0;

/// The square of the first eccentricity of the WGS84 ellipsoid.
const ECCENTRICITY_SQUARED: f64 = 6.694_379_990_141_316e-3;

/// The maximum length of an edge in degrees that is approximated by a straight line in space.
const MAX_EDGE_LENGTH: f64 = 0.1;

/// The deviation (in metres) of an edge from its approximation that is acceptable for computing
/// distances.
const MAX_EDGE_DEVIATION: f64 = 0.01;

/// Larger distances (e.g., infinity) are replaced with this value when computing bounds.
const MAX_ANGULAR_DISTANCE: f64 = 1e100;

/// The maximum distance (in metres) between the center of a buffer and its boundary.
///
/// The projection distorts distances by up to 0.4 % at this distance.
const MAX_BUFFER_EXTENT: f64 = 1_000_000.0;

/// Checks that all coordinates are valid longitudes and latitudes.
fn is_lon_lat(mut coords: impl Iterator<Item = Coord>) -> bool {
    coords.all(|c| (-180.0..=180.0).contains(&c.x) && (-90.0..=90.0).contains(&c.y))
}

/// A geometry that is prepared for computing distances.
pub struct DistanceOperand {
    /// Edges with a length of at most [`MAX_EDGE_LENGTH`]. Points are represented as edges with
    /// the same start and end.
    edges: Vec<Edge>,
}

struct Edge {
    /// The end points as longitude/latitude.
    coords: [Coord; 2],
    /// The geocentric position of the end points in metres.
    positions: [[f64; 3]; 2],
    /// An upper bound for the distance (in metres) between the edge and the straight line between
    /// its `positions`.
    deviation: f64,
}

impl Edge {
    fn new(start: Coord, end: Coord) -> Self {
        let positions = [to_geocentric(start), to_geocentric(end)];
        let [p, q] = positions;
        let length = (p[0] - q[0]).hypot(p[1] - q[1]).hypot(p[2] - q[2]);
        // The deviation of a circle is length² / (8 * radius). Parallels have a smaller radius.
        let lat = start.y.abs().max(end.y.abs()).to_radians();
        let deviation = length * length / (8.0 * SEMI_MINOR_AXIS) * (1.0 + lat.tan());
        Self {
            coords: [start, end],
            positions,
            // The edge is not longer than about `length`, even next to a pole.
            deviation: deviation.min(length),
        }
    }

    fn is_point(&self) -> bool {
        self.coords[0] == self.coords[1]
    }

    /// The point at the given fraction of the edge.
    fn interpolate(&self, fraction: f64) -> Coord {
        let [start, end] = self.coords;
        start + (end - start) * fraction
    }

    /// Splits the edge such that the deviation of its parts is acceptable. The deviation decreases
    /// quadratically with the number of parts.
    fn refine(&self) -> Vec<Edge> {
        const MAX_PARTS: f64 = 128.0;
        let n = (self.deviation / MAX_EDGE_DEVIATION).sqrt().ceil();
        self.split(n.clamp(1.0, MAX_PARTS) as u32).collect()
    }

    /// Splits the edge into `n` parts.
    fn split(&self, n: u32) -> impl Iterator<Item = Edge> + '_ {
        (0..n).map(move |i| {
            Edge::new(
                self.interpolate(f64::from(i) / f64::from(n)),
                self.interpolate(f64::from(i + 1) / f64::from(n)),
            )
        })
    }
}

impl DistanceOperand {
    /// Creates a new operand. Returns [None] if the geometry is empty or if its coordinates are
    /// not valid longitudes and latitudes.
    pub fn from_wkb(wkb: &[u8]) -> AResult<Option<Self>> {
        let parts = Parts::from_wkb(wkb)?;
        if parts.is_empty() || !is_lon_lat(parts.coords()) {
            return Ok(None);
        }

        let mut edges = Vec::with_capacity(parts.points.len() + parts.segments.len());
        edges.extend(parts.points.iter().map(|p| Edge::new(*p, *p)));
        for [start, end] in parts.segments {
            let delta = end - start;
            let num_parts = (delta.x.abs().max(delta.y.abs()) / MAX_EDGE_LENGTH).ceil();
            edges.extend(Edge::new(start, end).split((num_parts as u32).max(1)));
        }
        Ok(Some(Self { edges }))
    }

    /// Computes the distance in metres to another geometry that does not intersect this geometry.
    ///
    /// The closest points are determined based on their distance in space, which is slightly
    /// shorter than the distance on the surface. The result is the length of the geodesic between
    /// these points.
    pub fn distance(&self, other: &Self) -> f64 {
        if let ([lhs], [rhs]) = (self.edges.as_slice(), other.edges.as_slice())
            && lhs.is_point()
            && rhs.is_point()
        {
            return geodesic_distance(lhs.coords[0], rhs.coords[0]);
        }

        // Find the pairs of edges that may contain the closest points.
        let mut upper_bound = f64::INFINITY;
        let mut candidates = Vec::new();
        for lhs in &self.edges {
            for rhs in &other.edges {
                let (distance, _, _) = closest_points(lhs, rhs);
                let deviation = lhs.deviation + rhs.deviation;
                if distance - deviation <= upper_bound {
                    upper_bound = upper_bound.min(distance + deviation);
                    candidates.push((distance - deviation, lhs, rhs));
                }
            }
        }
        candidates.sort_by(|(lhs, _, _), (rhs, _, _)| lhs.total_cmp(rhs));

        // Refine the candidates with shorter edges.
        let mut best = f64::INFINITY;
        let mut result = f64::INFINITY;
        for (lower_bound, lhs, rhs) in candidates {
            if lower_bound > best.min(upper_bound) {
                break;
            }
            let rhs = rhs.refine();
            for lhs in lhs.refine() {
                for rhs in &rhs {
                    let (distance, s, t) = closest_points(&lhs, rhs);
                    if distance < best {
                        best = distance;
                        result =
                            geodesic_distance(lhs.interpolate(s), rhs.interpolate(t));
                    }
                }
            }
        }
        result
    }
}

fn geodesic_distance(lhs: Coord, rhs: Coord) -> f64 {
    Geodesic.distance(Point::from(lhs), Point::from(rhs))
}

/// Computes the geocentric (ECEF) position of a point on the WGS84 ellipsoid.
fn to_geocentric(coord: Coord) -> [f64; 3] {
    let (sin_lon, cos_lon) = coord.x.to_radians().sin_cos();
    let (sin_lat, cos_lat) = coord.y.to_radians().sin_cos();
    let n = SEMI_MAJOR_AXIS / (1.0 - ECCENTRICITY_SQUARED * sin_lat * sin_lat).sqrt();
    [
        n * cos_lat * cos_lon,
        n * cos_lat * sin_lon,
        n * (1.0 - ECCENTRICITY_SQUARED) * sin_lat,
    ]
}

/// Computes the distance between two line segments in space and the fractions of the segments at
/// which the closest points are located.
///
/// See Ericson, Real-Time Collision Detection, Section 5.1.9.
fn closest_points(lhs: &Edge, rhs: &Edge) -> (f64, f64, f64) {
    fn sub(a: [f64; 3], b: [f64; 3]) -> [f64; 3] {
        [a[0] - b[0], a[1] - b[1], a[2] - b[2]]
    }
    fn dot(a: [f64; 3], b: [f64; 3]) -> f64 {
        a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
    }

    let ([p1, q1], [p2, q2]) = (lhs.positions, rhs.positions);
    let d1 = sub(q1, p1);
    let d2 = sub(q2, p2);
    let r = sub(p1, p2);
    let (a, e) = (dot(d1, d1), dot(d2, d2));
    let f = dot(d2, r);

    let (s, t) = if a == 0.0 && e == 0.0 {
        (0.0, 0.0)
    } else if a == 0.0 {
        (0.0, (f / e).clamp(0.0, 1.0))
    } else {
        let c = dot(d1, r);
        if e == 0.0 {
            ((-c / a).clamp(0.0, 1.0), 0.0)
        } else {
            let b = dot(d1, d2);
            let denominator = a * e - b * b;
            let s = if denominator > 0.0 {
                ((b * f - c * e) / denominator).clamp(0.0, 1.0)
            } else {
                0.0
            };
            let t = (b * s + f) / e;
            if t < 0.0 {
                ((-c / a).clamp(0.0, 1.0), 0.0)
            } else if t > 1.0 {
                (((b - c) / a).clamp(0.0, 1.0), 1.0)
            } else {
                (s, t)
            }
        }
    };

    let point = |p: [f64; 3], d: [f64; 3], f: f64| {
        [p[0] + d[0] * f, p[1] + d[1] * f, p[2] + d[2] * f]
    };
    let delta = sub(point(p1, d1, s), point(p2, d2, t));
    (dot(delta, delta).sqrt(), s, t)
}

/// Computes a geometry that contains all points with at most the given distance (in metres) to the
/// geometry. It is a union of rectangles that may contain more points.
///
/// Returns [None] if the geometry is empty, its coordinates are not valid longitudes and
/// latitudes, or the distance is negative or not a number.
pub fn distance_bounds(wkb: &[u8], distance: f64) -> AResult<Option<Vec<u8>>> {
    let geometry = to_geo(&read_geometry(wkb)?);
    let Some(rect) = geometry.bounding_rect() else {
        return Ok(None);
    };
    if !is_lon_lat([rect.min(), rect.max()].into_iter())
        || distance.is_nan()
        || distance < 0.0
    {
        return Ok(None);
    }

    // The length of a degree (of latitude) is at least 110,574 m. The factor and the constant
    // account for rounding and for the ellipsoid.
    let degrees = (distance * 1.01 + 10.0) / 110_574.0;
    let (min_lat, max_lat) = (rect.min().y - degrees, rect.max().y + degrees);
    // The maximum difference of the longitudes of two points with the angular distance `degrees`,
    // where one of them is at the latitude of the rectangle that is closest to a pole.
    let lat = rect.min().y.abs().max(rect.max().y.abs());
    let ratio = degrees.min(90.0).to_radians().sin() / lat.to_radians().cos();
    let (min_lon, max_lon) = if min_lat <= -90.0 || max_lat >= 90.0 || ratio >= 1.0 {
        (-180.0, 180.0)
    } else {
        let degrees = ratio.asin().to_degrees() * 1.01;
        (rect.min().x - degrees, rect.max().x + degrees)
    };
    let (min_lat, max_lat) = (min_lat.max(-90.0), max_lat.min(90.0));

    let polygon = |min_lon: f64, max_lon: f64| {
        Rect::new((min_lon, min_lat), (max_lon, max_lat)).to_polygon()
    };
    let bounds = if max_lon - min_lon >= 360.0 {
        Geometry::Polygon(polygon(-180.0, 180.0))
    } else if min_lon < -180.0 || max_lon > 180.0 {
        // The bounds cross the antimeridian.
        let (west, east) = if min_lon < -180.0 {
            (min_lon + 360.0, max_lon)
        } else {
            (min_lon, max_lon - 360.0)
        };
        Geometry::MultiPolygon(if west <= east {
            MultiPolygon::new(vec![polygon(-180.0, 180.0)])
        } else {
            MultiPolygon::new(vec![polygon(-180.0, east), polygon(west, 180.0)])
        })
    } else {
        Geometry::Polygon(polygon(min_lon, max_lon))
    };
    write_geo(&bounds).map(Some)
}

/// Computes a rectangle that contains all points with at most the given distance (in degrees) to the
/// geometry. The distance is measured in the coordinate space.
///
/// Returns [None] if the geometry is empty or the distance is negative or not a number.
pub fn angular_distance_bounds(wkb: &[u8], distance: f64) -> AResult<Option<Vec<u8>>> {
    let geometry = to_geo(&read_geometry(wkb)?);
    let Some(rect) = geometry.bounding_rect() else {
        return Ok(None);
    };
    if distance.is_nan() || distance < 0.0 {
        return Ok(None);
    }
    let (min, max) = (rect.min(), rect.max());
    // Accounts for rounding and ensures that the rectangle has an area.
    let magnitude = [min.x, min.y, max.x, max.y]
        .into_iter()
        .fold(distance.min(MAX_ANGULAR_DISTANCE), |acc, c| {
            acc.max(c.abs())
        });
    let distance = distance.min(MAX_ANGULAR_DISTANCE) + (magnitude + 1.0) * 1e-9;
    let bounds = Rect::new(
        (min.x - distance, min.y - distance),
        (max.x + distance, max.y + distance),
    );
    write_geo(&Geometry::Polygon(bounds.to_polygon())).map(Some)
}

/// An azimuthal equidistant projection, which preserves the distances to its center.
#[derive(Debug, Clone, Copy)]
pub struct LocalProjection {
    center: Point,
}

impl LocalProjection {
    /// Projects the geometry with a projection that is centered at the geometry.
    ///
    /// Returns [None] if a buffer with the given distance (in metres) cannot be computed:
    /// - The coordinates are not valid longitudes and latitudes.
    /// - The buffer extends more than 1,000 km from the center of the geometry.
    /// - The buffer contains a pole. It cannot be represented by a polygon.
    pub fn project(wkb: &[u8], distance: f64) -> AResult<Option<(Self, Vec<u8>)>> {
        let geometry = to_geo(&read_geometry(wkb)?);
        let Some(rect) = geometry.bounding_rect() else {
            let projection = Self {
                center: Point::new(0.0, 0.0),
            };
            return Ok(Some((projection, wkb.to_vec())));
        };
        if !is_lon_lat([rect.min(), rect.max()].into_iter()) || !distance.is_finite() {
            return Ok(None);
        }

        let result = Self {
            center: Point::from(rect.center()),
        };
        // Do not densify geometries that are too large anyway.
        let extent = |c: Coord| Geodesic.distance(result.center, Point::from(c));
        let is_too_large = |c: Coord| extent(c) + distance.max(0.0) > MAX_BUFFER_EXTENT;
        let corners = rect.to_polygon();
        if corners.exterior().coords().any(|c| is_too_large(*c)) {
            return Ok(None);
        }

        // The edges are not straight in the projection. The deviation from a straight line is at
        // most length² / 8 * tan(lat) / R. We limit it to 0.1 % of the distance.
        const MIN_EDGE_LENGTH: f64 = 0.0001;
        let tolerance = distance.abs() * 0.001;
        let edge_length = (8.0 * tolerance / SEMI_MAJOR_AXIS)
            .sqrt()
            .to_degrees()
            .clamp(MIN_EDGE_LENGTH, MAX_EDGE_LENGTH)
            // Limits the number of additional points for each edge.
            .max(rect.width().max(rect.height()) / 10_000.0);
        let projected = densify(&geometry, edge_length)
            .map_coords(|coord| result.project_coord(coord));

        for pole in [90.0, -90.0] {
            let pole = Point::new(result.center.x(), pole);
            let radius = projected
                .bounding_rect()
                .map(|r| r.max().x.hypot(r.max().y).max(r.min().x.hypot(r.min().y)))
                .unwrap_or_default();
            if Geodesic.distance(result.center, pole) <= radius + distance.max(0.0) {
                return Ok(None);
            }
        }
        Ok(Some((result, write_geo(&projected)?)))
    }

    /// Reverts the projection of a geometry.
    ///
    /// Returns [None] if the geometry crosses the antimeridian, as such geometries cannot be
    /// represented by a single polygon.
    pub fn unproject(&self, wkb: &[u8]) -> AResult<Option<Vec<u8>>> {
        let geometry = to_geo(&read_geometry(wkb)?);
        let geometry = geometry.map_coords(|coord| self.unproject_coord(coord));
        if let Some(rect) = geometry.bounding_rect()
            && !is_lon_lat([rect.min(), rect.max()].into_iter())
        {
            return Ok(None);
        }
        write_geo(&geometry).map(Some)
    }

    fn project_coord(&self, coord: Coord) -> Coord {
        let point = Point::from(coord);
        if point == self.center {
            return Coord { x: 0.0, y: 0.0 };
        }
        let distance = Geodesic.distance(self.center, point);
        let (sin, cos) = Geodesic.bearing(self.center, point).to_radians().sin_cos();
        Coord {
            x: distance * sin,
            y: distance * cos,
        }
    }

    fn unproject_coord(&self, coord: Coord) -> Coord {
        let bearing = coord.x.atan2(coord.y).to_degrees();
        let point = Geodesic.destination(self.center, bearing, coord.x.hypot(coord.y));
        // Do not wrap around at the antimeridian, such that it can be detected.
        let mut delta = point.x() - self.center.x();
        if delta > 180.0 {
            delta -= 360.0;
        } else if delta < -180.0 {
            delta += 360.0;
        }
        Coord {
            x: self.center.x() + delta,
            y: point.y(),
        }
    }
}

/// Adds points such that no edge is longer than `length`.
fn densify(geometry: &Geometry, length: f64) -> Geometry {
    match geometry {
        Geometry::LineString(l) => Geometry::LineString(Euclidean.densify(l, length)),
        Geometry::MultiLineString(l) => {
            Geometry::MultiLineString(Euclidean.densify(l, length))
        }
        Geometry::Polygon(p) if p.exterior().0.is_empty() => {
            Geometry::Polygon(Polygon::empty())
        }
        Geometry::Polygon(p) => Geometry::Polygon(Euclidean.densify(p, length)),
        Geometry::MultiPolygon(p) => Geometry::MultiPolygon(Euclidean.densify(p, length)),
        Geometry::GeometryCollection(c) => Geometry::GeometryCollection(
            c.iter()
                .map(|g| densify(g, length))
                .collect::<GeometryCollection>(),
        ),
        geometry => geometry.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::parse_wkt_literal;

    fn wkb(wkt: &str) -> Vec<u8> {
        parse_wkt_literal(wkt).unwrap().wkb
    }

    fn operand(wkt: &str) -> DistanceOperand {
        DistanceOperand::from_wkb(&wkb(wkt)).unwrap().unwrap()
    }

    fn distance(lhs: &str, rhs: &str) -> f64 {
        let (lhs, rhs) = (operand(lhs), operand(rhs));
        let distance = lhs.distance(&rhs);
        assert!((distance - rhs.distance(&lhs)).abs() < 1e-3);
        distance
    }

    fn assert_close(actual: f64, expected: f64, tolerance: f64) {
        assert!(
            (actual - expected).abs() <= tolerance,
            "{actual} is not close to {expected}"
        );
    }

    #[test]
    fn distance_between_points() {
        // One degree of longitude at the equator and one degree of latitude at the pole.
        assert_close(distance("POINT(0 0)", "POINT(1 0)"), 111_319.491, 1e-3);
        assert_close(distance("POINT(0 89)", "POINT(0 90)"), 111_693.865, 1e-3);
        // The shortest path crosses the antimeridian.
        assert_close(
            distance("POINT(179.5 0)", "POINT(-179.5 0)"),
            111_319.491,
            1e-3,
        );
    }

    #[test]
    fn distance_to_interior_of_edge() {
        // The closest point is not one of the vertices.
        assert_close(
            distance("POINT(5 1)", "LINESTRING(0 0,10 0)"),
            110_574.389,
            0.1,
        );
        // The edge follows the parallel and not the geodesic, which is about 6 km further north.
        assert_close(
            distance("POINT(5 60.1)", "LINESTRING(0 60,10 60)"),
            distance("POINT(5 60.1)", "POINT(5 60)"),
            0.1,
        );
        // Short distances to long edges.
        let expected = distance("POINT(5.0123 60.00001)", "POINT(5.0123 60)");
        assert_close(expected, 1.114, 1e-3);
        assert_close(
            distance("POINT(5.0123 60.00001)", "LINESTRING(0 60,10 60)"),
            expected,
            0.02,
        );
    }

    #[test]
    fn distance_between_polygons() {
        assert_close(
            distance(
                "POLYGON((0 0,1 0,1 1,0 1,0 0))",
                "POLYGON((2 -5,3 -5,3 5,2 5,2 -5))",
            ),
            distance("POINT(1 1)", "POINT(2 1)"),
            0.1,
        );
    }

    #[test]
    fn distance_requires_lon_lat() {
        for wkt in ["POINT(200 0)", "POINT(0 91)", "POINT EMPTY"] {
            assert!(DistanceOperand::from_wkb(&wkb(wkt)).unwrap().is_none());
        }
    }

    /// Points on the circle around a point must be within the bounds.
    #[test]
    fn distance_bounds_contain_circle() {
        use geo::Intersects;
        for (lon, lat) in [
            (0.0, 0.0),
            (16.0, 48.0),
            (179.9, -20.0),
            (-179.99, 70.0),
            (30.0, 89.0),
            (0.0, -90.0),
        ] {
            for distance in [0.0, 1.0, 1e3, 1e5, 1e6, 9e6, 3e7] {
                let bounds =
                    distance_bounds(&wkb(&format!("POINT({lon} {lat})")), distance)
                        .unwrap()
                        .unwrap();
                let bounds = to_geo(&read_geometry(&bounds).unwrap());
                for bearing in 0..360 {
                    let point = Geodesic.destination(
                        Point::new(lon, lat),
                        f64::from(bearing),
                        distance.min(2e7),
                    );
                    assert!(
                        bounds.intersects(&point),
                        "{lon} {lat} {distance} {point:?} {bounds:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn projection_round_trips() {
        let polygon = wkb("POLYGON((16 48,17 48,17 49,16 49,16 48))");
        let (projection, projected) =
            LocalProjection::project(&polygon, 100.0).unwrap().unwrap();
        let result = projection.unproject(&projected).unwrap().unwrap();
        let rect = to_geo(&read_geometry(&result).unwrap())
            .bounding_rect()
            .unwrap();
        assert_close(rect.min().x, 16.0, 1e-9);
        assert_close(rect.max().y, 49.0, 1e-9);
    }

    #[test]
    fn projection_rejects_unsupported_buffers() {
        for (wkt, distance) in [
            ("POINT(200 0)", 1.0),
            ("POINT(0 89.9999)", 100.0),
            ("POINT(0 0)", 2e6),
            ("LINESTRING(0 0,40 0)", 1.0),
            ("POINT(0 0)", f64::INFINITY),
        ] {
            let result = LocalProjection::project(&wkb(wkt), distance).unwrap();
            assert!(result.is_none(), "{wkt}");
        }
    }
}
