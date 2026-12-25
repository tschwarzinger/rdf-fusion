//! Parsing and writing `geo:gmlLiteral`s.
//!
//! The parser supports the geometries of the GML simple features profile and the corresponding elements
//! of GML 2. Elements are identified by their local names, as literals use the namespaces of different
//! GML versions. Curves must be linear.

use crate::geometry::{ParsedGeometry, Serialization, has_lat_lon_order, to_wkb};
use crate::geometry::{read_geometry, swap_xy};
use crate::vocab::{CRS84, EPSG};
use datafusion::arrow::error::ArrowError;
use geo_traits::{
    CoordTrait, Dimensions, GeometryCollectionTrait, GeometryTrait, GeometryType,
    LineStringTrait, MultiLineStringTrait, MultiPointTrait, MultiPolygonTrait,
    PointTrait, PolygonTrait,
};
use quick_xml::Reader;
use quick_xml::escape::escape;
use quick_xml::events::{BytesStart, Event};
use rdf_fusion_common::AResult;
use std::borrow::Cow;
use std::cell::Cell;
use std::fmt::Write;
use wkt::Wkt;
use wkt::types::{
    Coord, Dimension, GeometryCollection, LineString, MultiLineString, MultiPoint,
    MultiPolygon, Point, Polygon,
};

/// The namespace of the created literals, which is used by the standard.
const NAMESPACE: &str = "http://www.opengis.net/gml/3.2";

/// The maximum depth of the XML document. It is far beyond the depth of meaningful geometries and
/// prevents stack overflows.
const MAX_DEPTH: usize = 64;

/// Elements that do not affect the geometry.
const METADATA: [&str; 6] = [
    "boundedBy",
    "description",
    "descriptionReference",
    "identifier",
    "metaDataProperty",
    "name",
];

/// Parses the lexical form of a `geo:gmlLiteral`.
///
/// Returns [None] if the literal is invalid or contains unsupported elements.
pub fn parse_gml_literal(value: &str) -> Option<ParsedGeometry<'_>> {
    // An empty literal is an empty geometry (see `gml-literal-empty` in GeoSPARQL 1.1).
    if value.trim().is_empty() {
        let geometry = GeometryCollection::empty(Dimension::XY);
        return Some(ParsedGeometry {
            wkb: to_wkb(&Wkt::GeometryCollection(geometry), CRS84)?,
            crs: Cow::Borrowed(CRS84),
            serialization: Serialization::Gml,
        });
    }

    let root = Element::parse_document(value)?;
    let crs = root
        .attribute("srsName")
        .map_or_else(|| CRS84.to_owned(), normalize_crs);
    if !root.has_consistent_crs(&crs) {
        return None;
    }
    // The third ordinate is only kept if it exists for all coordinates.
    let parser = GmlParser::new(Dimension::XYZ);
    let geometry = parser
        .geometry(&root, 2)
        .filter(|_| parser.has_coords.get())
        .or_else(|| GmlParser::new(Dimension::XY).geometry(&root, 2))?;
    Some(ParsedGeometry {
        wkb: to_wkb(&geometry, &crs)?,
        crs: Cow::Owned(crs),
        serialization: Serialization::Gml,
    })
}

/// Returns the HTTP IRI for CRSs that are identified by a URN.
fn normalize_crs(name: &str) -> String {
    let name = name.trim();
    if let Some(crs) = name.strip_prefix("urn:ogc:def:crs:") {
        match crs.split(':').collect::<Vec<_>>().as_slice() {
            ["EPSG", _version, code] => return format!("{EPSG}{code}"),
            ["OGC", _version, "CRS84"] => return CRS84.to_owned(),
            _ => {}
        }
    }
    name.to_owned()
}

/// An XML element. Texts are only relevant for elements without children.
#[derive(Debug)]
struct Element {
    name: String,
    attributes: Vec<(String, String)>,
    text: String,
    children: Vec<Element>,
}

impl Element {
    fn parse_document(xml: &str) -> Option<Self> {
        let mut reader = Reader::from_str(xml);
        let mut stack = Vec::<Self>::new();
        let mut root = None;
        loop {
            let closed = match reader.read_event().ok()? {
                Event::Start(start) => {
                    if stack.len() == MAX_DEPTH {
                        return None;
                    }
                    stack.push(Self::new(&start)?);
                    continue;
                }
                Event::Empty(start) => Self::new(&start)?,
                Event::End(_) => stack.pop()?,
                Event::Text(text) => {
                    let text = text.decode().ok()?;
                    match stack.last_mut() {
                        Some(parent) => parent.text.push_str(&text),
                        None if text.trim().is_empty() => {}
                        None => return None,
                    }
                    continue;
                }
                Event::CData(text) => {
                    stack.last_mut()?.text.push_str(&text.decode().ok()?);
                    continue;
                }
                Event::Comment(_) | Event::Decl(_) | Event::PI(_) => continue,
                // Entities are neither required for geometries nor for their metadata.
                Event::GeneralRef(_) => {
                    stack.last_mut()?.text.push('?');
                    continue;
                }
                Event::DocType(_) => return None,
                Event::Eof => return root.filter(|_| stack.is_empty()),
            };
            match stack.last_mut() {
                Some(parent) => parent.children.push(closed),
                None if root.is_none() => root = Some(closed),
                None => return None,
            }
        }
    }

    fn new(start: &BytesStart<'_>) -> Option<Self> {
        let name = |name: &[u8]| std::str::from_utf8(name).ok().map(str::to_owned);
        let attributes = start
            .attributes()
            .map(|attribute| {
                let attribute = attribute.ok()?;
                let value = attribute.unescape_value().ok()?.into_owned();
                Some((name(attribute.key.local_name().as_ref())?, value))
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            name: name(start.local_name().as_ref())?,
            attributes,
            text: String::new(),
            children: Vec::new(),
        })
    }

    fn attribute(&self, name: &str) -> Option<&str> {
        self.attributes
            .iter()
            .find_map(|(n, value)| (n == name).then_some(value.as_str()))
    }

    /// Returns whether all nested geometries have the same CRS.
    fn has_consistent_crs(&self, crs: &str) -> bool {
        self.attribute("srsName")
            .is_none_or(|c| normalize_crs(c) == crs)
            && self.children.iter().all(|c| c.has_consistent_crs(crs))
    }

    /// Returns the children that define the geometry.
    fn content(&self) -> impl Iterator<Item = &Self> {
        self.children
            .iter()
            .filter(|c| !METADATA.contains(&c.name.as_str()))
    }

    fn only_child(&self) -> Option<&Self> {
        let mut content = self.content();
        content.next().filter(|_| content.next().is_none())
    }

    fn numbers(&self) -> Option<Vec<f64>> {
        self.text
            .split_ascii_whitespace()
            .map(|number| number.parse().ok())
            .collect()
    }
}

/// Converts XML elements to geometries. The argument `srs_dimension` is the number of ordinates that has
/// been defined by an outer element.
struct GmlParser {
    /// Either [`Dimension::XY`] or [`Dimension::XYZ`].
    dimension: Dimension,
    /// Whether the geometry has at least one coordinate.
    has_coords: Cell<bool>,
}

impl GmlParser {
    fn new(dimension: Dimension) -> Self {
        Self {
            dimension,
            has_coords: Cell::new(false),
        }
    }

    fn geometry(&self, element: &Element, srs_dimension: usize) -> Option<Wkt<f64>> {
        let dim = self.dimension;
        let srs_dimension = get_srs_dimension(element, srs_dimension)?;
        Some(match element.name.as_str() {
            "Point" => Wkt::Point(self.point(element, srs_dimension)?),
            "LineString" | "Curve" | "CompositeCurve" => {
                Wkt::LineString(self.curve(element, srs_dimension)?)
            }
            "Polygon" => Wkt::Polygon(self.polygon(element, srs_dimension)?),
            "Surface"
            | "PolyhedralSurface"
            | "TriangulatedSurface"
            | "Tin"
            | "CompositeSurface" => {
                let mut polygons = self.surface(element, srs_dimension)?;
                match polygons.len() {
                    1 => Wkt::Polygon(polygons.remove(0)),
                    _ => Wkt::MultiPolygon(MultiPolygon::new(polygons, dim)),
                }
            }
            "MultiPoint" => {
                let points = members(element, &["pointMember", "pointMembers"])?
                    .into_iter()
                    .map(|member| {
                        let srs_dimension = get_srs_dimension(member, srs_dimension)?;
                        (member.name == "Point").then_some(())?;
                        self.point(member, srs_dimension)
                    })
                    .collect::<Option<_>>()?;
                Wkt::MultiPoint(MultiPoint::new(points, dim))
            }
            "MultiCurve" | "MultiLineString" => {
                let names = ["curveMember", "curveMembers", "lineStringMember"];
                let lines = members(element, &names)?
                    .into_iter()
                    .map(|member| self.curve(member, srs_dimension))
                    .collect::<Option<_>>()?;
                Wkt::MultiLineString(MultiLineString::new(lines, dim))
            }
            "MultiSurface" | "MultiPolygon" => {
                let names = ["surfaceMember", "surfaceMembers", "polygonMember"];
                let polygons = members(element, &names)?
                    .into_iter()
                    .map(|member| self.surface(member, srs_dimension))
                    .collect::<Option<Vec<_>>>()?;
                Wkt::MultiPolygon(MultiPolygon::new(polygons.concat(), dim))
            }
            "MultiGeometry" => {
                let geometries =
                    members(element, &["geometryMember", "geometryMembers"])?
                        .into_iter()
                        .map(|member| self.geometry(member, srs_dimension))
                        .collect::<Option<_>>()?;
                Wkt::GeometryCollection(GeometryCollection::new(geometries, dim))
            }
            "Envelope" | "Box" => Wkt::Polygon(self.envelope(element, srs_dimension)?),
            _ => return None,
        })
    }

    fn point(&self, element: &Element, srs_dimension: usize) -> Option<Point<f64>> {
        let mut coords = self.positions(element, srs_dimension)?;
        (coords.len() <= 1).then(|| Point::new(coords.pop(), self.dimension))
    }

    /// Reads any linear curve.
    fn curve(&self, element: &Element, srs_dimension: usize) -> Option<LineString<f64>> {
        let srs_dimension = get_srs_dimension(element, srs_dimension)?;
        let coords = match element.name.as_str() {
            "LineString" | "LinearRing" => self.positions(element, srs_dimension)?,
            "LineStringSegment" => {
                let interpolation = element.attribute("interpolation");
                interpolation.is_none_or(|i| i == "linear").then_some(())?;
                self.positions(element, srs_dimension)?
            }
            "Curve" | "CompositeCurve" | "Ring" => {
                let mut coords = Vec::<Coord<f64>>::new();
                for part in members(element, &["segments", "curveMember"])? {
                    let part = self.curve(part, srs_dimension)?.into_inner().0;
                    // The parts have to be connected.
                    let is_connected = match (coords.last(), part.first()) {
                        (Some(end), Some(start)) => end == start,
                        _ => coords.is_empty(),
                    };
                    is_connected.then_some(())?;
                    coords.extend(part.into_iter().skip(usize::from(!coords.is_empty())));
                }
                coords
            }
            _ => return None,
        };
        Some(LineString::new(coords, self.dimension))
    }

    fn polygon(&self, element: &Element, srs_dimension: usize) -> Option<Polygon<f64>> {
        let mut rings = Vec::new();
        for child in element.content() {
            let is_exterior = match child.name.as_str() {
                "exterior" | "outerBoundaryIs" => true,
                "interior" | "innerBoundaryIs" => false,
                _ => return None,
            };
            // The exterior is the first ring.
            (is_exterior == rings.is_empty()).then_some(())?;
            let ring = child.only_child()?;
            ["LinearRing", "Ring"]
                .contains(&ring.name.as_str())
                .then_some(())?;
            rings.push(self.curve(ring, srs_dimension)?);
        }
        Some(Polygon::new(rings, self.dimension))
    }

    /// Reads any surface, which can consist of multiple polygons.
    fn surface(
        &self,
        element: &Element,
        srs_dimension: usize,
    ) -> Option<Vec<Polygon<f64>>> {
        let srs_dimension = get_srs_dimension(element, srs_dimension)?;
        match element.name.as_str() {
            "Polygon" | "PolygonPatch" | "Triangle" | "Rectangle" => {
                Some(vec![self.polygon(element, srs_dimension)?])
            }
            "Surface"
            | "PolyhedralSurface"
            | "TriangulatedSurface"
            | "Tin"
            | "CompositeSurface" => {
                let names = [
                    "patches",
                    "polygonPatches",
                    "trianglePatches",
                    "surfaceMember",
                ];
                let parts = members(element, &names)?
                    .into_iter()
                    .map(|part| self.surface(part, srs_dimension))
                    .collect::<Option<Vec<_>>>()?;
                Some(parts.concat())
            }
            _ => None,
        }
    }

    fn envelope(&self, element: &Element, srs_dimension: usize) -> Option<Polygon<f64>> {
        let corners = element
            .content()
            .map(|child| match child.name.as_str() {
                "lowerCorner" | "upperCorner" | "pos" => {
                    let srs_dimension = get_srs_dimension(child, srs_dimension)?;
                    self.coords(&child.numbers()?, srs_dimension, true)
                }
                "coordinates" => self.coordinates(child),
                "coord" => Some(vec![self.coord(child)?]),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?
            .concat();
        let [min, max] = corners.as_slice() else {
            return None;
        };
        // The height of an envelope does not have a meaning for a polygon.
        let corner = |x, y| Coord { x, y, ..*min };
        let ring = vec![
            *min,
            corner(max.x, min.y),
            corner(max.x, max.y),
            corner(min.x, max.y),
            *min,
        ];
        let ring = LineString::new(ring, self.dimension);
        Some(Polygon::new(vec![ring], self.dimension))
    }

    /// Reads all coordinates of a point or a line.
    fn positions(
        &self,
        element: &Element,
        srs_dimension: usize,
    ) -> Option<Vec<Coord<f64>>> {
        let coords = element
            .content()
            .map(|child| {
                let srs_dimension = get_srs_dimension(child, srs_dimension)?;
                match child.name.as_str() {
                    "pos" => self.coords(&child.numbers()?, srs_dimension, true),
                    "posList" => self.coords(&child.numbers()?, srs_dimension, false),
                    "coordinates" => self.coordinates(child),
                    "coord" => Some(vec![self.coord(child)?]),
                    "pointProperty" | "pointRep" => {
                        let point = child.only_child().filter(|p| p.name == "Point")?;
                        self.positions(point, srs_dimension)
                    }
                    _ => None,
                }
            })
            .collect::<Option<Vec<_>>>()?;
        Some(coords.concat())
    }

    /// Converts the numbers of a `pos` or `posList` element. The number of ordinates of a single position
    /// is obvious and thus often not specified.
    fn coords(
        &self,
        numbers: &[f64],
        srs_dimension: usize,
        is_single: bool,
    ) -> Option<Vec<Coord<f64>>> {
        let srs_dimension = if is_single && !numbers.is_empty() {
            numbers.len()
        } else {
            srs_dimension
        };
        if !matches!(srs_dimension, 2 | 3) || !numbers.len().is_multiple_of(srs_dimension)
        {
            return None;
        }
        numbers
            .chunks_exact(srs_dimension)
            .map(|c| self.create_coord(c[0], c[1], c.get(2).copied()))
            .collect()
    }

    /// Reads tuples in the format of GML 2 (e.g., `1,2 3,4`).
    fn coordinates(&self, element: &Element) -> Option<Vec<Coord<f64>>> {
        for (name, default) in [("decimal", "."), ("cs", ","), ("ts", " ")] {
            if element
                .attribute(name)
                .is_some_and(|value| value != default)
            {
                return None;
            }
        }
        element
            .text
            .split_ascii_whitespace()
            .map(|tuple| {
                let tuple = tuple
                    .split(',')
                    .map(|number| number.parse().ok())
                    .collect::<Option<Vec<f64>>>()?;
                match tuple.as_slice() {
                    [x, y] => self.create_coord(*x, *y, None),
                    [x, y, z] => self.create_coord(*x, *y, Some(*z)),
                    _ => None,
                }
            })
            .collect()
    }

    fn coord(&self, element: &Element) -> Option<Coord<f64>> {
        let ordinate = |name: &str| {
            let child = element.children.iter().find(|c| c.name == name)?;
            child.text.trim().parse::<f64>().ok()
        };
        self.create_coord(ordinate("X")?, ordinate("Y")?, ordinate("Z"))
    }

    /// Returns [None] if the third ordinate is required but does not exist.
    fn create_coord(&self, x: f64, y: f64, z: Option<f64>) -> Option<Coord<f64>> {
        let z = match self.dimension {
            Dimension::XYZ => Some(z?),
            _ => None,
        };
        self.has_coords.set(true);
        Some(Coord { x, y, z, m: None })
    }
}

/// Returns the number of ordinates per coordinate or [None] if it is invalid.
fn get_srs_dimension(element: &Element, outer: usize) -> Option<usize> {
    match element.attribute("srsDimension") {
        Some(dimension) => dimension.trim().parse().ok(),
        None => Some(outer),
    }
}

/// Returns the elements within properties with the given names. Fails if there are other properties.
fn members<'a>(element: &'a Element, names: &[&str]) -> Option<Vec<&'a Element>> {
    let mut result = Vec::new();
    for property in element.content() {
        names.contains(&property.name.as_str()).then_some(())?;
        result.extend(property.content());
    }
    Some(result)
}

/// Creates the lexical form of a `geo:gmlLiteral` according to GML 3.2.
pub fn format_gml_literal(wkb: &[u8], crs: &str) -> AResult<String> {
    let mut wkb = Cow::Borrowed(wkb);
    if has_lat_lon_order(crs) {
        swap_xy(wkb.to_mut())?;
    }
    let geometry = read_geometry(&wkb)?;
    let mut writer = GmlWriter {
        attributes: format!(" xmlns:gml=\"{NAMESPACE}\" srsName=\"{}\"", escape(crs)),
        has_z: matches!(geometry.dim(), Dimensions::Xyz | Dimensions::Xyzm),
        result: String::new(),
    };
    writer
        .geometry(&geometry)
        .map_err(|err| ArrowError::ExternalError(Box::new(err)))?;
    Ok(writer.result)
}

struct GmlWriter {
    /// The attributes of the next element (i.e., of the root element).
    attributes: String,
    has_z: bool,
    result: String,
}

impl GmlWriter {
    fn element(
        &mut self,
        name: &str,
        write_content: impl FnOnce(&mut Self) -> std::fmt::Result,
    ) -> std::fmt::Result {
        let attributes = std::mem::take(&mut self.attributes);
        write!(self.result, "<gml:{name}{attributes}>")?;
        write_content(self)?;
        write!(self.result, "</gml:{name}>")
    }

    fn geometry(&mut self, geometry: &impl GeometryTrait<T = f64>) -> std::fmt::Result {
        match geometry.as_type() {
            GeometryType::Point(point) => self.point(point),
            GeometryType::LineString(line) => {
                self.element("LineString", |w| w.coords("posList", line.coords()))
            }
            GeometryType::Polygon(polygon) => self.polygon(polygon),
            GeometryType::MultiPoint(points) => self.element("MultiPoint", |w| {
                points
                    .points()
                    .try_for_each(|p| w.element("pointMember", |w| w.point(&p)))
            }),
            GeometryType::MultiLineString(lines) => self.element("MultiCurve", |w| {
                lines.line_strings().try_for_each(|line| {
                    w.element("curveMember", |w| {
                        w.element("LineString", |w| w.coords("posList", line.coords()))
                    })
                })
            }),
            GeometryType::MultiPolygon(polygons) => self.element("MultiSurface", |w| {
                polygons
                    .polygons()
                    .try_for_each(|p| w.element("surfaceMember", |w| w.polygon(&p)))
            }),
            GeometryType::GeometryCollection(collection) => {
                self.element("MultiGeometry", |w| {
                    collection
                        .geometries()
                        .try_for_each(|g| w.element("geometryMember", |w| w.geometry(&g)))
                })
            }
            // WKB has none of the remaining types (rectangles, triangles, lines).
            _ => Err(std::fmt::Error),
        }
    }

    fn point(&mut self, point: &impl PointTrait<T = f64>) -> std::fmt::Result {
        self.element("Point", |w| {
            w.coords("pos", point.coord().into_iter().filter(|c| !c.x().is_nan()))
        })
    }

    fn polygon(&mut self, polygon: &impl PolygonTrait<T = f64>) -> std::fmt::Result {
        self.element("Polygon", |w| {
            if let Some(ring) = polygon.exterior() {
                w.ring("exterior", &ring)?;
            }
            polygon
                .interiors()
                .try_for_each(|ring| w.ring("interior", &ring))
        })
    }

    fn ring(
        &mut self,
        property: &str,
        ring: &impl LineStringTrait<T = f64>,
    ) -> std::fmt::Result {
        self.element(property, |w| {
            w.element("LinearRing", |w| w.coords("posList", ring.coords()))
        })
    }

    /// Writes an element with coordinates unless there are none.
    fn coords(
        &mut self,
        name: &str,
        coords: impl Iterator<Item = impl CoordTrait<T = f64>>,
    ) -> std::fmt::Result {
        let mut coords = coords.peekable();
        if coords.peek().is_none() {
            return Ok(());
        }
        if self.has_z {
            self.attributes.push_str(" srsDimension=\"3\"");
        }
        self.element(name, |w| {
            for (idx, coord) in coords.enumerate() {
                let separator = if idx == 0 { "" } else { " " };
                write!(w.result, "{separator}{} {}", coord.x(), coord.y())?;
                if w.has_z {
                    write!(w.result, " {}", coord.nth_or_panic(2))?;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{format_wkt_literal, parse_wkt_literal};
    use crate::vocab::EPSG_4326;

    fn to_wkt(gml: &str) -> Option<String> {
        parse_gml_literal(gml).map(|g| format_wkt_literal(&g.wkb, &g.crs).unwrap())
    }

    #[test]
    fn writes_all_geometry_types() {
        for wkt in [
            "POINT(1.5 2)",
            "POINT EMPTY",
            "POINT Z(1 2 3)",
            "LINESTRING(0 1,2 3)",
            "LINESTRING Z(0 1 2,2 3 4)",
            "POLYGON((0 0,4 0,4 5,0 0),(1 1,2 1,2 2,1 1))",
            "POLYGON EMPTY",
            "MULTIPOINT((1 2),(3 4))",
            "MULTILINESTRING((0 1,2 3),(4 5,6 7))",
            "MULTIPOLYGON(((0 0,4 0,4 5,0 0)),((10 10,14 10,14 15,10 10)))",
            "GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 1,2 3))",
            "GEOMETRYCOLLECTION EMPTY",
        ] {
            for literal in [wkt.to_owned(), format!("<{EPSG_4326}> {wkt}")] {
                let geometry = parse_wkt_literal(&literal).unwrap();
                let gml = format_gml_literal(&geometry.wkb, &geometry.crs).unwrap();
                assert_eq!(to_wkt(&gml), Some(literal), "{gml}");
            }
        }
    }

    #[test]
    fn format_of_literals() {
        let wkt = format!("<{EPSG_4326}> POLYGON Z((0 0 1,0 4 1,5 4 1,0 0 1))");
        let geometry = parse_wkt_literal(&wkt).unwrap();
        assert_eq!(
            format_gml_literal(&geometry.wkb, &geometry.crs).unwrap(),
            "<gml:Polygon xmlns:gml=\"http://www.opengis.net/gml/3.2\" srsName=\"http://www.opengis.net/def/crs/EPSG/0/4326\"><gml:exterior><gml:LinearRing><gml:posList srsDimension=\"3\">0 0 1 0 4 1 5 4 1 0 0 1</gml:posList></gml:LinearRing></gml:exterior></gml:Polygon>"
        );
    }

    #[test]
    fn supported_elements() {
        for (gml, wkt) in [
            ("", "GEOMETRYCOLLECTION EMPTY"),
            ("<Point><pos>1 2</pos></Point>", "POINT(1 2)"),
            ("<Point/>", "POINT EMPTY"),
            (
                "<?xml version='1.0'?>\n<!-- comment --> <g:Point xmlns:g='http://www.opengis.net/gml'><g:name>A &amp; B</g:name><g:coordinates>\n1.5,-2e1 </g:coordinates></g:Point>\n",
                "POINT(1.5 -20)",
            ),
            (
                "<Point><coord><X>1</X><Y>2</Y></coord></Point>",
                "POINT(1 2)",
            ),
            (
                "<Point srsDimension='3'><pos>1 2 3</pos></Point>",
                "POINT Z(1 2 3)",
            ),
            (
                "<LineString srsDimension='3'><posList>1 2 3 4 5 6</posList></LineString>",
                "LINESTRING Z(1 2 3,4 5 6)",
            ),
            (
                "<LineString><pos>1 2</pos><pos>3 4</pos></LineString>",
                "LINESTRING(1 2,3 4)",
            ),
            // The third ordinate is not defined for all coordinates.
            (
                "<LineString><pos>1 2</pos><pos>3 4 5</pos></LineString>",
                "LINESTRING(1 2,3 4)",
            ),
            (
                "<Curve><segments><LineStringSegment><posList>1 2 3 4</posList></LineStringSegment><LineStringSegment><posList>3 4 5 6 7 8</posList></LineStringSegment></segments></Curve>",
                "LINESTRING(1 2,3 4,5 6,7 8)",
            ),
            (
                "<Polygon><outerBoundaryIs><LinearRing><coordinates>0,0 4,0 4,5 0,0</coordinates></LinearRing></outerBoundaryIs></Polygon>",
                "POLYGON((0 0,4 0,4 5,0 0))",
            ),
            (
                "<Surface><patches><PolygonPatch><exterior><LinearRing><posList>0 0 4 0 4 5 0 0</posList></LinearRing></exterior></PolygonPatch></patches></Surface>",
                "POLYGON((0 0,4 0,4 5,0 0))",
            ),
            (
                "<MultiPoint><pointMember><Point><pos>1 2</pos></Point></pointMember><pointMembers><Point><pos>3 4</pos></Point><Point><pos>5 6</pos></Point></pointMembers></MultiPoint>",
                "MULTIPOINT((1 2),(3 4),(5 6))",
            ),
            (
                "<MultiLineString><lineStringMember><LineString><coordinates>1,2 3,4</coordinates></LineString></lineStringMember></MultiLineString>",
                "MULTILINESTRING((1 2,3 4))",
            ),
            (
                "<Envelope><lowerCorner>1 2</lowerCorner><upperCorner>3 5</upperCorner></Envelope>",
                "POLYGON((1 2,3 2,3 5,1 5,1 2))",
            ),
        ] {
            assert_eq!(to_wkt(gml).as_deref(), Some(wkt), "{gml}");
        }
    }

    #[test]
    fn crss() {
        for (name, expected) in [
            (CRS84, "POINT(1 2)"),
            ("urn:ogc:def:crs:OGC:1.3:CRS84", "POINT(1 2)"),
            (
                "urn:ogc:def:crs:EPSG::4326",
                "<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(1 2)",
            ),
            (
                "urn:ogc:def:crs:EPSG:8.9:31256",
                "<http://www.opengis.net/def/crs/EPSG/0/31256> POINT(1 2)",
            ),
        ] {
            let gml = format!("<Point srsName='{name}'><pos>1 2</pos></Point>");
            assert_eq!(to_wkt(&gml).as_deref(), Some(expected));
        }
        let gml = format!("<Point srsName='{EPSG_4326}'><pos>48 16</pos></Point>");
        let lon_lat = parse_wkt_literal("POINT(16 48)").unwrap();
        assert_eq!(parse_gml_literal(&gml).unwrap().wkb, lon_lat.wkb);
    }

    #[test]
    fn invalid_literals() {
        let deep = "<MultiGeometry><geometryMember>".repeat(100_000);
        for gml in [
            "Point",
            "<Point>",
            "<Point><pos>1</pos></Point>",
            "<Point><pos>1 a</pos></Point>",
            "<Point><pos>1 NaN</pos></Point>",
            "<Point><pos>1 2 3 4</pos></Point>",
            "<Point><pos>1 2</pos><pos>1 2</pos></Point>",
            "<Point><pos>1 2</pos></Point><Point><pos>1 2</pos></Point>",
            "<Point><pos>1 2</pos></Polygon>",
            "<Point><other/></Point>",
            "<LineString><posList>1 2</posList></LineString>",
            "<LineString><posList>1 2 3</posList></LineString>",
            "<LineString srsDimension='0'><posList>1 2</posList></LineString>",
            "<Polygon><exterior><LinearRing><posList>0 0 4 0 4 5</posList></LinearRing></exterior></Polygon>",
            "<Curve><segments><ArcByCenterPoint/></segments></Curve>",
            "<Curve><segments><LineStringSegment><posList>1 2 3 4</posList></LineStringSegment><LineStringSegment><posList>5 6 7 8</posList></LineStringSegment></segments></Curve>",
            "<!DOCTYPE a [<!ENTITY b '1'>]><Point><pos>&b; 2</pos></Point>",
            "<Point><pos>&b; 2</pos></Point>",
            "<MultiPoint srsName='http://a'><pointMember><Point srsName='http://b'><pos>1 2</pos></Point></pointMember></MultiPoint>",
            "<Solid/>",
            deep.as_str(),
        ] {
            assert!(parse_gml_literal(gml).is_none(), "{gml:.200}");
        }
    }
}
