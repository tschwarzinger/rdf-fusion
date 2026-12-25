//! Coordinate reference systems (CRSs) and transformations between them.
//!
//! Functions with two geometries transform the second one to the CRS of the first one, as defined by
//! the standard. Distances between longitude/latitude coordinates are measured on the ellipsoid.
//!
//! All transformations use CRS84 as intermediate CRS. Hence, the position of a geometry on earth does
//! not depend on the CRS of the other geometry, which is required for the index of spatial joins.
//!
//! Only CRS84 and EPSG:4326, which both use the datum WGS84, are built-in. For all others, the shared
//! library of [PROJ](https://proj.org) is loaded when the first geometry with such a CRS is used. Use
//! [`configure_global_proj_engine`] beforehand for a library or database at a custom location.

use crate::geometry::read_geometry;
use crate::relation::is_empty;
use crate::vocab::{CRS84, EPSG, EPSG_4326};
use datafusion::arrow::array::{Array, BinaryArray, StringArray};
use datafusion::arrow::error::ArrowError;
use rdf_fusion_common::AResult;

pub use sedona_proj::transform::{ProjCrsEngineBuilder, configure_global_proj_engine};

/// The coordinate reference system of a geometry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Crs {
    /// CRS84 or EPSG:4326. The stored geometries have longitude/latitude coordinates for both.
    LonLat,
    /// Any other two-dimensional CRS of the EPSG dataset. The stored coordinates have the same axis order as in the
    /// literals, which is defined by the CRS.
    Epsg(u32),
}

impl Crs {
    /// Returns the CRS with the given IRI. Fails if it is not supported.
    pub fn try_from_iri(iri: &str) -> AResult<Self> {
        if iri == CRS84 || iri == EPSG_4326 {
            return Ok(Crs::LonLat);
        }
        let code = iri
            .strip_prefix(EPSG)
            .filter(|code| code.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|code| code.parse().ok());
        let result = match code {
            Some(code) => transformation::check(code).map(|()| Crs::Epsg(code)),
            None => Err("Unknown IRI".to_owned()),
        };
        result.map_err(|reason| {
            ArrowError::NotYetImplemented(format!(
                "The CRS <{iri}> is not supported by the GeoSPARQL functions: {reason}. Supported are <{CRS84}> and, with PROJ, two-dimensional CRSs of the EPSG dataset (<{EPSG}...>)."
            ))
        })
    }

    /// Returns the number of metres per unit of the coordinates or [None] if they are angles.
    ///
    /// Must only be called for CRSs that have been created with [`Self::try_from_iri`].
    pub fn metres_per_unit(self) -> Option<f64> {
        match self {
            Crs::LonLat => None,
            Crs::Epsg(code) => transformation::metres_per_unit(code),
        }
    }
}

/// Resolves the CRSs of consecutive geometries, which are usually the same.
#[derive(Debug, Default)]
pub struct CrsResolver {
    last: Option<(String, Crs)>,
}

impl CrsResolver {
    /// See [`Crs::try_from_iri`].
    pub fn resolve(&mut self, iri: &str) -> AResult<Crs> {
        if let Some((last, crs)) = &self.last
            && last == iri
        {
            return Ok(*crs);
        }
        let crs = Crs::try_from_iri(iri)?;
        self.last = Some((iri.to_owned(), crs));
        Ok(crs)
    }
}

/// Returns the CRS of each geometry. Fails if one of them is not supported.
///
/// This is not an expression error, as silently returning no results would hide that the data cannot
/// be queried.
pub fn resolve_all(iris: &StringArray) -> AResult<Vec<Crs>> {
    let mut resolver = CrsResolver::default();
    iris.iter()
        .map(|iri| match iri {
            // The CRS of null geometries is empty.
            None | Some("") => Ok(Crs::LonLat),
            Some(iri) => resolver.resolve(iri),
        })
        .collect()
}

/// Transforms geometries to longitude/latitude coordinates. A geometry is null if one of its
/// coordinates cannot be transformed.
pub fn to_lon_lat(geometries: &BinaryArray, crs: &[Crs]) -> AResult<BinaryArray> {
    let transformed = (0..geometries.len())
        .map(|row| {
            if geometries.is_null(row) {
                return Ok(None);
            }
            transform(geometries.value(row), crs[row], Crs::LonLat)
        })
        .collect::<AResult<Vec<_>>>()?;
    Ok(transformed.iter().map(Option::as_deref).collect())
}

/// Transforms a geometry. Returns [None] if one of its coordinates cannot be transformed.
///
/// Only the vertices are transformed, i.e., the result has straight lines in the target CRS.
pub fn transform(wkb: &[u8], from: Crs, to: Crs) -> AResult<Option<Vec<u8>>> {
    if from == to || is_empty(&read_geometry(wkb)?) {
        return Ok(Some(wkb.to_vec()));
    }
    if from == Crs::LonLat || to == Crs::LonLat {
        return transformation::transform(wkb, from, to);
    }
    match transformation::transform(wkb, from, Crs::LonLat)? {
        Some(wkb) => transformation::transform(&wkb, Crs::LonLat, to),
        None => Ok(None),
    }
}

/// Transformations with PROJ.
mod transformation {
    use super::Crs;
    use crate::geometry::{Parts, read_geometry, swap_xy};
    use datafusion::arrow::error::ArrowError;
    use rdf_fusion_common::AResult;
    use sedona_geometry::transform::CrsEngine;
    use sedona_proj::transform::{
        LazyProjEngine, ProjCrsEngineBuilder, configure_global_proj_engine,
        with_global_proj_engine,
    };
    use serde_json::Value;
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::sync::OnceLock;

    /// The order of the axes in literals. PROJ always gets the easting (or longitude) first.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum AxisOrder {
        EastNorth,
        NorthEast,
    }

    /// The coordinate system of a CRS.
    #[derive(Debug, Clone, Copy, PartialEq)]
    struct CoordinateSystem {
        axis_order: AxisOrder,
        /// [None] if the coordinates are angles.
        metres_per_unit: Option<f64>,
    }

    thread_local! {
        /// The coordinate systems of the used CRSs. An error if a CRS is not supported.
        static COORDINATE_SYSTEMS: RefCell<HashMap<u32, Result<CoordinateSystem, String>>> =
            RefCell::new(HashMap::new());
    }

    /// The names of the shared library that are tried by default.
    const LIBRARIES: &[&str] = if cfg!(target_os = "macos") {
        &[
            "libproj.dylib",
            "/opt/homebrew/lib/libproj.dylib",
            "/usr/local/lib/libproj.dylib",
        ]
    } else if cfg!(windows) {
        &["proj_9.dll", "proj.dll"]
    } else {
        &["libproj.so.25", "libproj.so"]
    };

    /// Loads PROJ unless the application has already configured it.
    fn load_proj() -> Result<(), String> {
        static RESULT: OnceLock<Result<(), String>> = OnceLock::new();
        let try_load = || with_global_proj_engine(|_| Ok(()));
        RESULT
            .get_or_init(|| {
                if try_load().is_ok() {
                    return Ok(());
                }
                let mut errors = Vec::new();
                for library in LIBRARIES {
                    let builder = ProjCrsEngineBuilder::default()
                        .with_shared_library(library.into());
                    match configure_global_proj_engine(builder).and_then(|()| try_load())
                    {
                        Ok(()) => return Ok(()),
                        Err(err) => errors.push(err.to_string()),
                    }
                }
                Err(format!("PROJ cannot be loaded ({})", errors.join(", ")))
            })
            .clone()
    }

    /// Checks whether the CRS with the given code can be transformed.
    pub fn check(code: u32) -> Result<(), String> {
        coordinate_system(code).map(|_| ())
    }

    /// See [`Crs::metres_per_unit`].
    pub fn metres_per_unit(code: u32) -> Option<f64> {
        coordinate_system(code).ok()?.metres_per_unit
    }

    fn coordinate_system(code: u32) -> Result<CoordinateSystem, String> {
        let known = COORDINATE_SYSTEMS.with_borrow(|known| known.get(&code).cloned());
        if let Some(result) = known {
            return result;
        }
        let result = load_proj().and_then(|()| {
            let definition = LazyProjEngine
                .to_projjson(&format!("EPSG:{code}"))
                .map_err(|err| err.to_string())?;
            parse_coordinate_system(&definition)
                .ok_or_else(|| "Unsupported axes".to_owned())
        });
        COORDINATE_SYSTEMS.with_borrow_mut(|known| known.insert(code, result.clone()));
        result
    }

    /// Extracts the coordinate system from the definition of a CRS as PROJJSON.
    ///
    /// CRSs with other axes (e.g., three-dimensional CRSs, or some polar CRSs) are not supported, as
    /// guessing the meaning of the coordinates could lead to wrong results.
    fn parse_coordinate_system(definition: &str) -> Option<CoordinateSystem> {
        let definition = serde_json::from_str::<Value>(definition).ok()?;
        let axes = definition["coordinate_system"]["axis"].as_array()?;
        let directions = axes
            .iter()
            .map(|axis| axis["direction"].as_str())
            .collect::<Option<Vec<_>>>()?;
        let axis_order = match directions.as_slice() {
            ["east", "north"] => AxisOrder::EastNorth,
            ["north", "east"] => AxisOrder::NorthEast,
            _ => return None,
        };
        if axes[0]["unit"] != axes[1]["unit"] {
            return None;
        }
        let metres_per_unit = match &axes[0]["unit"] {
            Value::String(unit) => match unit.as_str() {
                "metre" => Some(1.0),
                "degree" => None,
                _ => return None,
            },
            unit => match unit["type"].as_str()? {
                "LinearUnit" => Some(unit["conversion_factor"].as_f64()?),
                "AngularUnit" => None,
                _ => return None,
            },
        };
        Some(CoordinateSystem {
            axis_order,
            metres_per_unit,
        })
    }

    fn proj_name(crs: Crs) -> String {
        match crs {
            Crs::LonLat => "OGC:CRS84".to_owned(),
            Crs::Epsg(code) => format!("EPSG:{code}"),
        }
    }

    fn is_north_first(crs: Crs) -> bool {
        match crs {
            Crs::LonLat => false,
            Crs::Epsg(code) => coordinate_system(code)
                .is_ok_and(|cs| cs.axis_order == AxisOrder::NorthEast),
        }
    }

    pub fn transform(wkb: &[u8], from: Crs, to: Crs) -> AResult<Option<Vec<u8>>> {
        let transform = LazyProjEngine
            .get_transform_crs_to_crs(&proj_name(from), &proj_name(to), None, "")
            .map_err(|err| ArrowError::ExternalError(Box::new(err)))?;

        let mut input = wkb.to_vec();
        if is_north_first(from) {
            swap_xy(&mut input)?;
        }
        let mut result = Vec::with_capacity(input.len());
        let geometry = read_geometry(&input)?;
        let transformed = sedona_geometry::transform::transform(
            &geometry,
            transform.as_ref(),
            &mut result,
        );
        if transformed.is_err()
            || Parts::from_wkb(&result)?
                .coords()
                .any(|c| !c.x.is_finite() || !c.y.is_finite())
        {
            return Ok(None); // Outside the area in which the CRS is defined.
        }
        if is_north_first(to) {
            swap_xy(&mut result)?;
        }
        Ok(Some(result))
    }
}
