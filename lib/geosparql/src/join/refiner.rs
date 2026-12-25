//! Evaluates the relation for the pairs found by the index of a spatial join.

use crate::crs::{Crs, transform};
use crate::geometry::read_geometry;
use crate::join::candidate::{Original, decode_original, is_inexact};
use datafusion::common::{exec_datafusion_err, plan_err};
use geos::{Geom, Geometry, PreparedGeometry};
use rdf_fusion_common::DFResult;
use sedona_common::{ExecutionMode, SpatialJoinOptions};
use sedona_expr::statistics::GeoStatistics;
use sedona_geos::wkb_to_geos::GEOSWkbFactory;
use sedona_query_planner::spatial_predicate::{SpatialPredicate, SpatialRelationType};
use sedona_spatial_join::refine::IndexQueryResultRefinerFactory;
use sedona_spatial_join::{IndexQueryResult, IndexQueryResultRefiner};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use wkb::reader::Wkb;

/// Geometries on the build side with at least this size (50 points) are prepared, as SedonaDB does.
const MIN_BYTES_FOR_PREPARATION: usize = 800;

/// Geometries on the build side with other CRSs are cached if they have at least this size (12 points).
const MIN_BYTES_FOR_CACHE: usize = 200;

/// Creates [`SpatialJoinRefiner`]s.
#[derive(Debug)]
pub struct SpatialJoinRefinerFactory;

impl IndexQueryResultRefinerFactory for SpatialJoinRefinerFactory {
    fn create_refiner(
        &self,
        predicate: &SpatialPredicate,
        _options: SpatialJoinOptions,
        num_build_geoms: usize,
        _build_stats: GeoStatistics,
    ) -> DFResult<Arc<dyn IndexQueryResultRefiner>> {
        let SpatialPredicate::Relation(predicate) = predicate else {
            return plan_err!("GeoSPARQL only uses topological relations in joins");
        };
        Ok(Arc::new(SpatialJoinRefiner {
            relation: predicate.relation_type,
            cache: (0..num_build_geoms).map(|_| OnceLock::new()).collect(),
            mem_usage: AtomicUsize::new(0),
        }))
    }
}

/// Evaluates a relation with GEOS.
///
/// If both geometries have longitude/latitude coordinates, this is equivalent to the refiner of
/// SedonaDB. Otherwise, the second geometry is transformed to the CRS of the first geometry, as for the
/// functions. Pairs without the original geometries are candidates that are checked after the join.
pub struct SpatialJoinRefiner {
    /// `relation(build, probe)`
    relation: SpatialRelationType,
    /// The geometries of the build side. The CRS is the first one that has been required.
    cache: Vec<OnceLock<CachedGeometry>>,
    mem_usage: AtomicUsize,
}

struct CachedGeometry {
    crs: Crs,
    /// [None] if the geometry cannot be transformed. The mutex is required as GEOS initializes the
    /// indexes of prepared geometries lazily.
    geometry: Option<Mutex<PreparableGeometry>>,
}

impl IndexQueryResultRefiner for SpatialJoinRefiner {
    fn refine(
        &self,
        probe: &Wkb<'_>,
        index_query_results: &[IndexQueryResult<'_, '_>],
    ) -> DFResult<Vec<(i32, i32)>> {
        let mut result = Vec::with_capacity(index_query_results.len());
        let mut probe = Probe::new(probe);
        for candidate in index_query_results {
            // As in the functions, errors only affect a single pair.
            if self.matches(&mut probe, candidate)? == Some(true) {
                result.push(candidate.position);
            }
        }
        Ok(result)
    }

    fn estimate_max_memory_usage(&self, build_stats: &GeoStatistics) -> usize {
        // The same rough estimate is used by SedonaDB.
        build_stats.total_size_bytes().unwrap_or(0).max(0) as usize * 4
    }

    fn mem_usage(&self) -> usize {
        self.mem_usage.load(Ordering::Relaxed)
    }

    fn actual_execution_mode(&self) -> ExecutionMode {
        ExecutionMode::PrepareProbe
    }

    fn need_more_probe_stats(&self) -> bool {
        false
    }

    fn merge_probe_stats(&self, _stats: GeoStatistics) {}
}

impl SpatialJoinRefiner {
    fn matches(
        &self,
        probe: &mut Probe<'_>,
        candidate: &IndexQueryResult<'_, '_>,
    ) -> DFResult<Option<bool>> {
        use SpatialRelationType::{Contains, Covers, Intersects};

        let build = Input::new(candidate.wkb.buf());
        let (crs, is_exact) = match (build.original, probe.input.original) {
            _ if !build.is_inexact && !probe.input.is_inexact => (Crs::LonLat, true),
            (Some(build), _) if build.is_first => (build.crs, false),
            (_, Some(probe)) if probe.is_first => (probe.crs, false),
            // The first geometry is an exact input.
            (Some(_), _) | (_, Some(_)) => (Crs::LonLat, false),
            (None, None) => return Ok(Some(true)),
        };

        let build_size = build.wkb.len();
        let prepare_build = build_size >= MIN_BYTES_FOR_PREPARATION
            && match self.relation {
                Contains | Covers => true,
                Intersects => build_size > probe.input.wkb.len(),
                _ => false,
            };
        let Some(probe) = probe.geometry(crs)? else {
            return Ok(None);
        };
        let use_cache = prepare_build || !is_exact && build_size >= MIN_BYTES_FOR_CACHE;
        if use_cache && let Some(slot) = self.cache.get(candidate.geom_idx) {
            let cached = match slot.get() {
                Some(cached) => cached,
                None => {
                    let geometry = PreparableGeometry::try_new(&build, crs)?;
                    let geometry = geometry.map(Mutex::new);
                    slot.get_or_init(|| {
                        self.mem_usage.fetch_add(build_size * 4, Ordering::Relaxed);
                        CachedGeometry { crs, geometry }
                    })
                }
            };
            if cached.crs == crs {
                return Ok(cached.geometry.as_ref().and_then(|build| {
                    let mut build = build.lock().unwrap_or_else(PoisonError::into_inner);
                    self.evaluate(&mut build, probe, prepare_build)
                }));
            }
        }
        let build = PreparableGeometry::try_new(&build, crs)?;
        Ok(build.and_then(|mut build| self.evaluate(&mut build, probe, prepare_build)))
    }

    /// Evaluates the relation. Returns [None] if GEOS reports an error.
    fn evaluate(
        &self,
        build: &mut PreparableGeometry,
        probe: &mut PreparableGeometry,
        prepare_build: bool,
    ) -> Option<bool> {
        match self.relation {
            SpatialRelationType::Intersects if prepare_build => {
                build.prepared()?.intersects(&probe.geometry)
            }
            SpatialRelationType::Intersects => {
                probe.prepared()?.intersects(&build.geometry)
            }
            SpatialRelationType::Contains if prepare_build => {
                build.prepared()?.contains(&probe.geometry)
            }
            SpatialRelationType::Contains => build.geometry.contains(&probe.geometry),
            SpatialRelationType::Covers if prepare_build => {
                build.prepared()?.covers(&probe.geometry)
            }
            SpatialRelationType::Covers => build.geometry.covers(&probe.geometry),
            SpatialRelationType::Within => probe.prepared()?.contains(&build.geometry),
            SpatialRelationType::CoveredBy => probe.prepared()?.covers(&build.geometry),
            SpatialRelationType::Touches => build.geometry.touches(&probe.geometry),
            SpatialRelationType::Crosses => build.geometry.crosses(&probe.geometry),
            SpatialRelationType::Overlaps => build.geometry.overlaps(&probe.geometry),
            SpatialRelationType::Equals => build.geometry.equals(&probe.geometry),
        }
        .ok()
    }
}

/// An input of the join. Exact inputs have the CRS CRS84.
#[derive(Clone, Copy)]
struct Input<'a> {
    wkb: &'a [u8],
    crs: Crs,
    is_inexact: bool,
    original: Option<Original<'a>>,
}

impl<'a> Input<'a> {
    fn new(wkb: &'a [u8]) -> Self {
        let is_inexact = is_inexact(wkb);
        let original = is_inexact.then(|| decode_original(wkb)).flatten();
        Self {
            wkb: original.map_or(wkb, |original| original.wkb),
            crs: original.map_or(Crs::LonLat, |original| original.crs),
            is_inexact,
            original,
        }
    }
}

/// The geometry of the probe side. It is only converted once for all candidates.
struct Probe<'a> {
    input: Input<'a>,
    /// The geometry in the required CRSs. [None] if it cannot be transformed.
    geometries: Vec<(Crs, Option<PreparableGeometry>)>,
}

impl<'a> Probe<'a> {
    fn new(wkb: &'a Wkb<'_>) -> Self {
        Self {
            input: Input::new(wkb.buf()),
            geometries: Vec::new(),
        }
    }

    fn geometry(&mut self, crs: Crs) -> DFResult<Option<&mut PreparableGeometry>> {
        let idx = match self.geometries.iter().position(|(c, _)| *c == crs) {
            Some(idx) => idx,
            None => {
                let geometry = PreparableGeometry::try_new(&self.input, crs)?;
                self.geometries.push((crs, geometry));
                self.geometries.len() - 1
            }
        };
        Ok(self.geometries[idx].1.as_mut())
    }
}

/// A geometry that is prepared when this is required for the first time.
struct PreparableGeometry {
    // The fields are dropped in this order.
    prepared: Option<PreparedGeometry<'static>>,
    geometry: Geometry,
}

impl PreparableGeometry {
    /// Transforms a geometry to the given CRS. Returns [None] if this is not possible.
    fn try_new(input: &Input<'_>, crs: Crs) -> DFResult<Option<Self>> {
        let geometry = if input.crs == crs {
            to_geos(input.wkb)?
        } else {
            let Some(wkb) = transform(input.wkb, input.crs, crs)? else {
                return Ok(None);
            };
            let geometry = to_geos(&wkb)?;
            // The transformation can invalidate a geometry.
            if !geometry.is_valid().unwrap_or(false) {
                return Ok(None);
            }
            geometry
        };
        Ok(Some(Self {
            prepared: None,
            geometry,
        }))
    }

    /// Returns [None] if GEOS reports an error.
    fn prepared(&mut self) -> Option<&PreparedGeometry<'static>> {
        if self.prepared.is_none() {
            let prepared = self.geometry.to_prepared_geom().ok()?;
            // SAFETY: The prepared geometry refers to the object of GEOS, which is allocated on the heap
            // and owned by `geometry`. Moving `geometry` does not move this object, and it is dropped
            // after `prepared`. Both fields are private and never replaced or moved out of the struct.
            self.prepared = Some(unsafe {
                std::mem::transmute::<PreparedGeometry<'_>, PreparedGeometry<'static>>(
                    prepared,
                )
            });
        }
        self.prepared.as_ref()
    }
}

fn to_geos(wkb: &[u8]) -> DFResult<Geometry> {
    thread_local! {
        static FACTORY: GEOSWkbFactory = GEOSWkbFactory::new();
    }
    let wkb = read_geometry(wkb)?;
    FACTORY.with(|factory| {
        factory
            .create(&wkb)
            .map_err(|err| exec_datafusion_err!("GEOS cannot read a geometry: {err}"))
    })
}
