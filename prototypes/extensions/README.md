# Prototype: native extensions for RDF Fusion

Extensions are dynamic libraries that RDF Fusion loads at startup. This is a feasibility study. The
results are in [`misc/extensions/report.md`](../../misc/extensions/report.md).

This directory is a separate workspace. The production crates neither depend on it nor contain
changes for it.

| Directory | Content |
| --- | --- |
| `core` | The part of the interface without DataFusion. Web extensions only need this crate. |
| `sdk` | The interface: the ABI, and safe wrappers for both sides. Extensions and the host link it. |
| `host` | The loader, the wrapper nodes, index maintenance, and the CLI `rdf-fusion-ext`. |
| `usecases` | One small use case per extension point, independent of how it is loaded. |
| `cdylibs` | The use cases as libraries, and a library with deliberate faults. |
| `outside` | Extensions that are not part of this workspace, written in Rust and in C. |
| `bench` | Compares use cases that are compiled in with the same code loaded at runtime. |

## Usage

```shell
cargo build --workspace
# The library must be built with the same versions, see `--policy`.
target/debug/rdf-fusion-ext --extension target/debug/libext_functions.so --help
```

### YASGUI

```shell
(cd outside/yasgui && npm ci && cargo build --release)
target/debug/rdf-fusion-ext --extension outside/yasgui/target/release/libext_yasgui.so \
  --load ../../examples/data/spiderman.ttl --serve 127.0.0.1:7879
# Open http://127.0.0.1:7879/extensions/yasgui/, or run the test in a browser:
node outside/yasgui/tests/browser.js http://127.0.0.1:7879
```

## Tests

The libraries must exist before the tests run. Otherwise, the tests fail.

```shell
cargo build --workspace && cargo test --workspace
```

To run tests with a library that was built by another compiler:

```shell
(cd outside/rust && cargo +1.94.0 build)
RDF_FUSION_EXT_OUTSIDE=$PWD/outside/rust/target/debug/libext_outside.so \
  cargo test -p rdf-fusion-ext-host --test functions --test indexes --test storage
```

## Benchmarks

`just bench prepare-benches-tests` must have downloaded the BSBM dataset.

```shell
cargo build --release --workspace
# The same layout as in `bench/justfile`.
RDF_FUSION_STORAGE_PARQUET_PAGE_STATISTICS_COLUMNS=3 \
  DATAFUSION_EXECUTION_PARQUET_DATA_PAGE_ROW_COUNT_LIMIT=8192 \
  DATAFUSION_EXECUTION_PARQUET_MAX_ROW_GROUP_SIZE=131072 \
  target/release/rdf-fusion-ext-bench prepare
target/release/rdf-fusion-ext-bench pushdown explore
# Uses `bench/data/bsbm-10000`, see `just bench prepare-bsbm 10000`.
BSBM_PRODUCTS=10000 target/release/rdf-fusion-ext-bench pushdown bi
```
