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
