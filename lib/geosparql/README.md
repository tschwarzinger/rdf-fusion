# RDF Fusion GeoSPARQL

Optional [GeoSPARQL 1.1](https://docs.ogc.org/is/22-047r1/22-047r1.html) support for RDF Fusion, based on the DataFusion
extension of [Apache SedonaDB](https://github.com/apache/sedona-db). The crate is experimental, native-only (no Wasm) and
not published on crates.io (see [below](#switching-to-sedonadb-060)).

```rust
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::store::Store;
use rdf_fusion_geosparql::GeoSparqlExt;

let store: Store = RdfFusionContextBuilder::default()
    .in_memory()
    .with_geosparql()
    .try_into()?;
```

## Requirements

SedonaDB uses the API of GEOS 3.12. Hence, GEOS 3.12 or newer must be installed, including its development files:

| System                             | Command                                    |
| ---------------------------------- | ------------------------------------------ |
| Debian (13 or newer), Ubuntu 24.04 | `apt-get install libgeos-dev pkg-config`   |
| Fedora                             | `dnf install geos-devel pkgconf`           |
| macOS                              | `brew install geos pkgconf`                |

Debian 12 and Ubuntu 22.04 have older versions. Alternatively, `--features static-geos` builds GEOS from source and links it
statically. This requires a C++ compiler and CMake.

As the other crates do not need GEOS, `just test` and `just lint` exclude this crate. Use `just test-geosparql` and
`just lint-geosparql` instead.

### License of GEOS

GEOS is licensed under the LGPL-2.1. This has no effect on the binaries that RDF Fusion releases, as neither the CLI nor any
published crate depends on this crate. If you distribute a binary that uses this crate:

- With the system library (default), GEOS is linked dynamically. You have to state that GEOS is used, include its license, and
  allow users to replace the library, which dynamic linking does.
- With `static-geos`, GEOS becomes a part of the binary. Additionally, you have to enable users to relink the application with
  a modified version of GEOS (e.g., by providing the source code or the object files).

`cargo deny` does not report GEOS, as only its Rust bindings (MIT) are known to Cargo. This is a summary and not legal advice.

## Functions

All functions are in the namespace `http://www.opengis.net/def/function/geosparql/` (`geof:`).

| Functions                                                                                        | Notes                                                      |
| ------------------------------------------------------------------------------------------------ | ---------------------------------------------------------- |
| `sfEquals`, `sfDisjoint`, `sfIntersects`, `sfTouches`, `sfCrosses`, `sfWithin`, `sfContains`, `sfOverlaps` | Simple Features                                  |
| `ehEquals`, `ehDisjoint`, `ehMeet`, `ehOverlap`, `ehCovers`, `ehCoveredBy`, `ehInside`, `ehContains` | DE-9IM patterns of the standard                        |
| `rcc8eq`, `rcc8dc`, `rcc8ec`, `rcc8po`, `rcc8tppi`, `rcc8tpp`, `rcc8ntpp`, `rcc8ntppi`           | DE-9IM patterns of the standard, only useful for polygons  |
| `relate`                                                                                         | With a DE-9IM pattern as third argument                    |
| `distance`, `buffer`                                                                             | With a unit as last argument                               |
| `convexHull`, `envelope`, `boundary`                                                             |                                                            |
| `intersection`, `union`, `difference`, `symDifference`                                           |                                                            |
| `getSRID`                                                                                        | Returns an `xsd:anyURI`, also for unsupported CRSs         |

### Serializations

Geometries can be `geo:wktLiteral`s or `geo:gmlLiteral`s, and functions accept any combination of them. Functions that return a
geometry use the serialization of the first one.

The GML parser supports the geometries of the GML simple features profile (`Point`, `LineString`, `Curve`, `Polygon`, `Surface`,
`MultiPoint`, `MultiCurve`, `MultiSurface`, `MultiGeometry`), `Envelope`, and the corresponding elements of GML 2 (e.g.,
`coordinates` and `outerBoundaryIs`). It only considers the local names of elements, so that all versions of the GML namespace
work. Other elements (e.g., arcs and solids) are treated like invalid literals. The CRS is CRS84 if there is no `srsName`, and
the URNs of EPSG and CRS84 (e.g., `urn:ogc:def:crs:EPSG::4326`) are equivalent to the IRIs below. New literals conform to GML 3.2.
M values are not part of them, as GML does not support them.

### Coordinate Reference Systems

As defined by the standard, functions calculate in the CRS of the first geometry:

- Relations, `relate`, `intersection`, `union`, `difference`, and `symDifference` transform the second geometry to the CRS of
  the first one. Geometries that are the result of a function have this CRS, too.
- `distance` and `buffer` with a unit of length are planar if the (first) geometry has a projected CRS. The unit of the CRS
  (e.g., feet) is taken into account. Otherwise, they are measured on the ellipsoid. **Lengths in EPSG:3857 (Web Mercator) are
  distorted** by about 1 / cos(latitude), i.e., 1,000 "metres" in Vienna are about 670 m on the ground. Use CRS84 as CRS of
  the first geometry for correct distances.
- `distance` and `buffer` with an angular unit always use longitude and latitude.

Therefore, the result can depend on the order of the arguments.

The coordinates of literals have the axis order of the CRS (e.g., northing first for EPSG:31256). CRSs with other axes than
east and north are not supported.

Calculations with geometries that have the same CRS are exact, and so are transformations between CRS84 and EPSG:4326. For
all other transformations, keep in mind that

- only the vertices are transformed. Thus, relations that depend on points exactly on an edge (e.g., `sfTouches` if a corner is
  in the middle of an edge) are not reliable,
- the accuracy depends on the grid files that are installed for PROJ. Without them, transformations between datums can be off by
  some metres, and
- coordinates outside the area of a CRS can lead to expression errors.

PROJ is not required for building the crate. Its shared library (version 9, e.g., `apt-get install libproj25`,
`dnf install proj`, or `brew install proj`) is loaded when the first geometry with such a CRS is used. Applications can set
another location with `crs::configure_global_proj_engine`.

### Semantics

- **CRS**: The default is CRS84 (longitude, latitude). `http://www.opengis.net/def/crs/EPSG/0/4326` (latitude, longitude) is
  also built-in, and all other two-dimensional CRSs of the EPSG dataset (`http://www.opengis.net/def/crs/EPSG/0/<code>`) are
  supported with [PROJ](#coordinate-reference-systems). Unsupported CRSs lead to an error of the whole query, so that missing
  results are not mistaken for an empty result.
- **Expression errors**: Invalid literals, arguments of a wrong type, and unknown units lead to expression errors. The same
  holds for topologically invalid geometries (e.g., a polygon that intersects itself) if the function requires a valid one, and
  for geometry collections as arguments of relations (except `sfIntersects` and `sfDisjoint`).
- **Edges** are straight lines in the coordinate space and not geodesics. Geometries that cross the antimeridian must be split.
- **Units**: Metres and kilometres are measured along geodesics on the WGS 84 ellipsoid, unless the first geometry has a
  [projected CRS](#coordinate-reference-systems). Degrees and radians are planar distances between longitudes and latitudes. The supported IRIs are `uom:metre`, `uom:degree`, and `uom:radian` (of
  `http://www.opengis.net/def/uom/OGC/1.0/`), and `unit:M`, `unit:KiloM`, `unit:DEG`, and `unit:RAD` (of
  `http://qudt.org/vocab/unit/`).
- **Buffers** in metres around longitudes and latitudes are computed in a local projection. The result is an expression error if it contains a pole, crosses the
  antimeridian, or is larger than about 1000 km.
- `sfEquals` compares the sets of points. The pattern in the standard (`TFFFTFFFT`) can never match two points, as they do not
  have a boundary. `ehEquals` and `rcc8eq` use this pattern.
- Geometries are stored as regular literals. Within a query, the value of a literal is parsed, and functions that return a
  geometry create a new lexical form.

Not supported: other serializations (GeoJSON, KML, and DGGS), inference, spatial indexes in the storage, and nearest-neighbor
joins.

## Topological Properties

All relations can also be used as predicates (e.g., `?a geo:sfWithin ?b`), as defined by the query rewrite extension of the
standard. The pattern matches

- existing triples, and
- all pairs of spatial objects in the active graph whose geometries have this relation. A spatial object is either a geometry with
  `geo:asWKT` or `geo:asGML`, or a feature with such a geometry as `geo:hasDefaultGeometry`. Geometries that are only linked
  with `geo:hasGeometry` do not represent the feature.

```sparql
SELECT ?city ?region {
    ?city a :City ; geo:sfWithin ?region .
    ?region a :Region .
}
```

As features and their geometries are separate objects, a pattern without other conditions (e.g., `?a geo:sfWithin :austria`)
returns both. Patterns that only restrict one of the objects, like the classes in this example, are evaluated before the spatial
join. Without them, the relation is computed for all objects in the active graph.

Limitations:

- Relations are derived for constant predicates, including property paths, but not for variables (`:vienna ?p :austria`).
  Methods that access the quads of a store directly (e.g., `Store::quads_for_pattern`) only return existing quads.
- The predicate takes about twice as long as an equivalent filter, as it considers all serializations and removes duplicates.
- Without a spatial join (e.g., for `geo:sfDisjoint`), all pairs of objects are compared.

If the relations have been materialized, disable the rewriting such that only existing triples match:

```rust
use rdf_fusion_geosparql::options::GeoSparqlOptions;

let mut options = GeoSparqlOptions::default();
options.query_rewriting = false;
let builder = RdfFusionContextBuilder::default()
    .with_config_extension(options)
    .with_geosparql();
```

## Spatial Joins

A filter that relates geometries of two otherwise unconnected groups of patterns is evaluated with SedonaDB's spatial join:

```sparql
SELECT ?city ?region {
    ?city a :City ; geo:hasGeometry/geo:asWKT ?a .
    ?region a :Region ; geo:hasGeometry/geo:asWKT ?b .
    FILTER(geof:sfWithin(?a, ?b))
}
```

This applies to all relations except `sfDisjoint`, `ehDisjoint`, and `rcc8dc`, and to filters that compare `geof:distance` with
an upper bound (e.g., `geof:distance(?a, ?b, uom:metre) < 1000`). Each literal is parsed once per side of the join. The index
contains longitudes and latitudes, so that both sides can have any mixture of CRSs. Otherwise, the filter is evaluated for each
pair. This is the case if

- both sides share a variable, as this usually leads to a small join,
- the geometries are not in the same group of patterns (e.g., one of them is in an `OPTIONAL` or a `UNION`), or
- spatial joins are disabled in the `SedonaOptions` (`spatial_join.enable`) of the session.

`SedonaOptions` also contain settings for the index and the memory usage. The library for the exact predicates cannot be
changed, as relations between different CRSs require our own implementation. It always uses GEOS, like the functions. Pass your own options with
`RdfFusionContextBuilder::with_config_extension` before calling `with_geosparql`.

The spatial join uses RDF Fusion's general mechanism for replacing parts of a basic graph pattern, see
[BGP extractions](../../misc/design/bgp-extractions.md). SedonaDB does not export its logical `SpatialJoinPlanNode`. Therefore,
we create a regular join and call SedonaDB's optimizer rule that creates this node.

### Benchmark

`cargo bench -p rdf-fusion-geosparql` assigns random points to polygons with 32 vertices (in-memory storage, one partition). The
following estimates (Criterion) have been measured in a virtual machine with 4 cores and the profile `release-nonlto`. Combinations marked
with - would take too long and are skipped.

| Filter                            | Points x polygons | Spatial join | Nested loops |
| --------------------------------- | ----------------- | -----------: | -----------: |
| `sfWithin`                        | 1,000 x 100       |       3.2 ms |       304 ms |
| `sfWithin`                        | 10,000 x 100      |        16 ms |     2,932 ms |
| `sfWithin`                        | 50,000 x 1,000    |        90 ms |            - |
| `sfWithin` (points in EPSG:3857)  | 1,000 x 100       |       5.7 ms |     1,074 ms |
| `sfWithin` (points in EPSG:3857)  | 10,000 x 100      |        33 ms |            - |
| `sfWithin` (points in EPSG:3857)  | 50,000 x 1,000    |       176 ms |            - |
| `ehInside`                        | 1,000 x 100       |       7.8 ms |       433 ms |
| `ehInside`                        | 10,000 x 100      |        57 ms |            - |
| `ehInside`                        | 50,000 x 1,000    |       273 ms |            - |
| `distance(..., uom:metre) < 1000` | 1,000 x 100       |        12 ms |     2,253 ms |
| `distance(..., uom:metre) < 1000` | 10,000 x 100      |        90 ms |            - |
| `distance(..., uom:metre) < 1000` | 50,000 x 1,000    |       568 ms |            - |
| Features, `geof:sfWithin`         | 50,000 x 1,000    |       514 ms |            - |
| Features, `geo:sfWithin`          | 50,000 x 1,000    |     1,024 ms |            - |

The features have a class and a default geometry. `ehInside` shows the costs of an exact check for each candidate of the spatial join (7 to 8 µs per candidate). With points in
EPSG:3857, the polygons are transformed to this CRS once, and each point is transformed once for the index.

## Verification

- [`examples/points_in_polygons.rs`](examples/points_in_polygons.rs) is a small runnable example.
- `tests/spatial_join.rs` compares spatial joins with nested loops on random geometries, CRSs, and serializations.
- `tests/topology.rs` tests topological properties with all storages.
- `tests/spargeo.rs` compares the functions with [spargeo](https://crates.io/crates/spargeo), Oxigraph's implementation.
- [`examples/compliance_benchmark.rs`](examples/compliance_benchmark.rs) runs the
  [GeoSPARQL Compliance Benchmark](https://github.com/OpenLinkSoftware/GeoSPARQLBenchmark). It is licensed under the GPL and
  must be downloaded separately. The score is 77.16 % (166 of 206 queries), and 78.45 % (169 of 206 queries) without query
  rewriting (`--no-query-rewriting`). The remaining queries
  - are contradictory: for the same kind of query (e.g., `my:A geo:sfEquals ?f`), r04 to r06 only expect the existing triples of
    the dataset (19 failures with query rewriting), whereas r28 to r30 expect derived relations (24 failures without it),
  - need RDFS inference (6 queries, r25 to r27), or
  - expect results that do not follow the standard: r19-1 (4 queries, imprecise distances), r19-2 (2 queries, a buffer of 10
    *metres* with a radius of 10 degrees), r19-8-1 (malformed WKT), and 8 queries of r28 to r30 (e.g., `geo:ehCovers` and
    `geo:rcc8tppi` for geometries whose boundaries do not intersect).

## Switching to SedonaDB 0.6.0

The crate uses an unreleased commit of SedonaDB 0.6.0, as version 0.5.0 requires an older version of DataFusion. crates.io
does not accept crates with git dependencies. Once 0.6.0 has been released:

1. Replace the `git` and `rev` keys of all `sedona-*` dependencies in the workspace's `Cargo.toml` with `"0.6"`.
2. Check that `cargo tree -d` lists neither `datafusion` nor `arrow`.
3. Remove `publish = false` from `lib/geosparql/Cargo.toml` and add a version to the `rdf-fusion-geosparql` dependency in the
   workspace's `Cargo.toml`.
4. Remove `allow-git` from `deny.toml`.
5. Optionally, add a feature to the CLI that is disabled by default. Released binaries with this feature contain or require
   GEOS.
