# RDF Fusion

Embeddable SPARQL engine written in Rust on top of Apache DataFusion (forked from Oxigraph). Experimental: APIs, encodings, and storage formats are unstable.

## Setup

- Clone with `--recursive` (or run `git submodule update --init`). `testsuite/suites/rdf-tests` is the w3c/rdf-tests submodule; it is fetched into the workspace checkout, not via the network at test time.
- Git LFS is used (`*.bz2` BSBM query files under `bench/bench_files`). CI installs `git-lfs`; a plain clone that skips LFS will have missing/stub benchmark inputs.
- Toolchain: `cargo` + `just` + `taplo-cli` (TOML formatter). MSRV is DataFusion's (currently `rust-version = "1.94"`); edition 2024.

## Common commands

Everything goes through the [`justfile`](./justfile) (plus `bench/justfile` for the bench module).

| Command | Purpose |
| --- | --- |
| `just test` | Run the suite: `cargo test --workspace --exclude rdf-fusion-examples --exclude rdf-fusion-wasm --exclude rdf-fusion-bench --profile test`. Excludes examples, wasm, and the benchmark tests by design. |
| `just bench test` | Run the tests of the `bench` crate (query plans and results on the benchmark data) in an optimized build (profile `test-optimized`). Not part of `just test`. |
| `just bench prepare-benches-tests` | **Must run before `just bench test`** (network download to `bench/data/bsbm-1000` and `bench/data/go`). |
| `just lint` | `cargo fmt --all -- --check` + `taplo fmt **.toml --check` + `cargo clippy --workspace --all-targets --profile dev -- -D warnings -D clippy::all`. Pass a profile arg (`ci`) to mirror CI. |
| `just lint-os` | Clippy for Windows and macOS (needs `rustup target add x86_64-pc-windows-gnu aarch64-apple-darwin`). CI runs it for PRs with the `os` label and for releases. |
| `just test-integration` | Build the `rdf-fusion` binary and run `cli/tests/integration.py` (Python, stdlib only): every CLI command plus SPARQL endpoint smoke tests against `examples/data`. Not part of `just test`. Run the script with `--bin <path>` to test another binary (e.g., a release). |
| `just test-examples` | Run the `examples/` examples (excluded from `just test`). |
| `just rustdoc` | `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --document-private-items`. |
| `just fmt` | Formats Rust, TOML, and web css/html (prettier). |
| `just serve` | Run the CLI query server on `0.0.0.0:7878` (`--profile profiling-nonlto`). |
| `just lint-wasm` / `just lint-web` / `just test-web` | WAsm/web targets; see "Web / Wasm" below. |

The canonical check order is `lint` then `test` (as in CI). CI runs `just test ci` and `just bench test` in separate jobs, so each build type has its own cache. CI runs `cli/tests/integration.py` in the test job against the binary that `just test ci` builds for the CLI tests.

## Workspace layout

- `lib/rdf-fusion` — the public facade crate (`rdf_fusion`). This is the API consumers use; keep user-facing types here and re-export layer crates (`rdf_fusion::common`, `::encoding`, `::execution`, `::storage`, `::sparql_parser`, `::logical`, `::physical`, `::functions`, `::compute`, `::extensions`).
- `lib/*` — one crate per architecture layer, mirroring DataFusion: `logical` (planning), `physical` (execution plans), `execution`, `compute`, `functions`, `common`, `encoding` (quad storage encoding), `storage` (shared storage building blocks: RDF file scanning, quad table names, block cache, and the simple `MemoryQuadStorage` used by `Store::new_in_memory` and tests), `storage-parquet` (Parquet quad storage), `storage-deltalake` (Delta Lake quad storage; depends on `storage-parquet`, native-only), `sparql-parser`, `extensions` (DataFusion extension points), `wasm` (wasm-bindgen bindings), `web` (HTTP service, used only by the CLI).
- `cli/` — package `rdf-fusion-cli`, binary **`rdf-fusion`** (build.rs generates shell completions + manpages). Think "main" entrypoint for runnable pie -- it is the `bench` crate's sibling, not the lib.
- `bench/` — `rdf-fusion-bench` binary + criterion benches (`harness = false`), BSBM datasets. `bench/justfile` (wired in via `mod bench`) has dataset prep and bench commands.
- `testsuite/` — end-to-end and W3C SPARQL conformance tests (insta snapshots), plus a CLI wrapper crate.
- `examples/` — runnable usage examples, excluded from `just test`.

## Lint gotchas

`clippy.toml` (inherited from DataFusion) is enforced with `-D warnings`:

- `large_futures` threshold is lowered to `future-size-threshold = 10000` to prevent stack-overflow crashes. Keep stack-allocated futures small.
- Disallowed: `tokio::task::spawn`/`spawn_blocking` (use `SpawnedTask::…` instead), `std::thread::sleep` and `std::fs::read`/`read_to_string` in async contexts (use `tokio::time`/`tokio::fs`), and `std::time::Instant` (use `datafusion_common::instant::Instant` for wasm compatibility).

## Build profiles

- `dev` and `test` set `overflow-checks = false` (workaround for DataFusion join-estimation overflow). Don't re-enable casually.
- `release` enables `lto = true` and is slow. Use `release-nonlto` for local "release-ish" builds during development.
- Release binaries (Linux with glibc and musl, and Windows; x86-64 and ARM64) are cross-compiled on Linux with `cargo-zigbuild` (`misc/ci/build-binary.sh <target>`). Native Linux x86-64 binaries are tested in Forgejo CI; cross-compiled targets are tested on real machines before releasing.
- Releases have two steps on the **same commit**, whose version in `Cargo.toml` is already the final one (e.g., `0.4.0`): the tag `rc/0.4.0-rc.1` builds and validates everything and uploads the candidate (`release-candidate.yaml`); the tag `release/0.4.0` promotes the files of the newest candidate without rebuilding them, then publishes to crates.io and pushes the multi-arch (`linux/amd64` + `linux/arm64`) container image (`release.yaml`). Any change requires a new candidate.
- The files of candidates and releases are hosted on the CDN (`releases/<version>/`, see `misc/ci/upload-release.sh`); the release pages on Codeberg only carry source archives and links to the CDN.
- CI uses `ci` (make deps smaller for caching); bench/`serve` uses `profiling-nonlto`.
- `just bench test` uses `test-optimized` (optimized, but with debug assertions for our own crates), both locally and in CI.

## Testing quirks

- W3C conformance/parser tests (`testsuite/tests/*.rs`, `testsuite/src/w3c/*`) reference manifests by their public URLs (`https://w3c.github.io/rdf-tests/...`, `codeberg.org`, `www.w3.org`), but `TEST_RUNTIME_ENV` (`testsuite/src/w3c/files.rs`) maps these onto the local `testsuite/suites/` checkout (the `rdf-tests` submodule and `rdf-fusion-tests`). No network access is needed; the submodule must be initialized. They can be slow.
- Parser/conformance assertions use **insta snapshots** (`testsuite/tests/parser/**/*.snap`). Update with `INSTA_UPDATE=always cargo test -p rdf-fusion-testsuite ...` (or `cargo insta`); do not hand-edit snapshots.
- Repo-local SPARQL tests (new `.rq`/`.ttl`/`.srx` + `manifest.ttl`) live under `testsuite/suites/rdf-fusion-tests/sparql/`, referenced by a manifest URL.
- Benchmarks (criterion, `harness = false`) require prepared BSBM data in `bench/data/`.

## Web / Wasm

- `lib/wasm` — wasm-bindgen bindings; requires the `wasm32-unknown-unknown` target. `wasm-bindgen`/`wasm-bindgen-futures` are pinned (`=0.2.129` / `=0.4.79`). `.cargo/config.toml` sets wasm rustflags.
- `misc/pages` — website + playground (Hugo + Svelte/Rollup). `npm ci` there, then `just test-web` runs the Playwright (Firefox) E2E suite (build wasm first, needs `playground-browsers` once). `just test-web-update` regenerates golden screenshots.
- `lib/web` is not re-exported from the `rdf-fusion` crate; it is wired directly into the CLI.
