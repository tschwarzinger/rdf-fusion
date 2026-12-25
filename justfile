mod bench

# List available commands
default:
    @just --list

# Runs all relevant formatters
fmt:
    cargo fmt
    taplo fmt **.toml
    npx --yes prettier@3 --write "**/*.{css,html}"

# Run all Rust lints (e.g., formatting, clippy)
lint profile="dev": (lint-rust profile)

# Run all Rust lints (e.g., formatting, clippy)
lint-rust profile="dev":
    cargo fmt --all -- --check
    taplo fmt **.toml --check
    cargo clippy --workspace --exclude rdf-fusion-geosparql --all-targets --profile {{ profile }} -- -D warnings -D clippy::all

# Lint the GeoSPARQL crate and its documentation (requires GEOS >= 3.12, see lib/geosparql/README.md)
lint-geosparql profile="dev":
    cargo clippy --package rdf-fusion-geosparql --no-deps --all-targets --profile {{ profile }} -- -D warnings -D clippy::all
    RUSTDOCFLAGS="-D warnings" cargo doc --package rdf-fusion-geosparql --no-deps --document-private-items

# Lint the Wasm bindings (requires a Rust toolchain + wasm32 target).
# Only used by the wasm CI workflow.
lint-wasm:
    cargo clippy --package rdf-fusion-wasm --target wasm32-unknown-unknown -- -D warnings -D clippy::all

# Lint the CLI and the library crates for Windows and macOS (requires the Rust targets). Used by the
# os CI workflow and the release.
# As nothing is linked, the C dependencies are not compiled: their build scripts run `true` instead of
# a C compiler and CMake. Hence, no cross-compilation tools are required.
lint-os: (lint-target "x86_64-pc-windows-gnu") (lint-target "aarch64-apple-darwin")

[private]
lint-target target suffix=replace(target, "-", "_"):
    CMAKE=true CC_{{ suffix }}=true CXX_{{ suffix }}=true AR_{{ suffix }}=true \
        cargo clippy --package rdf-fusion-cli --target {{ target }} -- -D warnings -D clippy::all

# Lint the web app / playground frontend (no Rust toolchain required; needs `npm ci` in misc/pages first).
# Only used by the web CI workflow.
lint-web:
    npx --yes prettier@3 --check "**/*.{css,html}"
    npm run lint --prefix misc/pages

# Run all regular tests
test profile="test":
    cargo test --workspace --exclude rdf-fusion-examples --exclude rdf-fusion-wasm --exclude rdf-fusion-geosparql --profile {{ profile }}

# Run the tests of the GeoSPARQL crate (requires GEOS >= 3.12, see lib/geosparql/README.md)
test-geosparql profile="test":
    cargo test --package rdf-fusion-geosparql --lib --tests --examples --profile {{ profile }}

# Builds the `rdf-fusion` binary and runs the integration tests (`cli/tests/integration.py`) that use
# every command on the demo data, including smoke tests of the SPARQL endpoint.
test-integration profile="dev":
    cargo build --package rdf-fusion-cli --bin rdf-fusion --profile {{ profile }}
    python3 cli/tests/integration.py --bin target/{{ if profile =~ '^(dev|test)$' { "debug" } else { profile } }}/rdf-fusion

# Run the Playwright webdriver tests for the playground / Wasm bindings.
test-web:
    wasm-pack build --target web --dev lib/wasm
    npm run e2e --prefix misc/pages

# Re-generate the golden screenshot baselines for the playground E2E suite.
test-web-update:
    wasm-pack build --target web --dev lib/wasm
    npm run e2e:update --prefix misc/pages

# Install the Playwright browsers used by the E2E suite (needs network).
playground-browsers:
    npm run e2e:browsers --prefix misc/pages

# Runs all examples to see whether they fail
test-examples:
    cargo test --package rdf-fusion-examples --examples
    cargo run --package rdf-fusion-examples --example custom_aggregate_function
    cargo run --package rdf-fusion-examples --example custom_function
    cargo run --package rdf-fusion-examples --example custom_storage
    cargo run --package rdf-fusion-examples --example plan_builder
    cargo run --package rdf-fusion-examples --example query_store
    cargo run --package rdf-fusion-examples --example use_store

# Build and check documentation
rustdoc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --exclude rdf-fusion-geosparql --no-deps --document-private-items

# Starts a webserver that can answer SPARQL queries
serve profile="profiling-nonlto":
    RUSTFLAGS="-C target-cpu=native" cargo run --profile {{ profile }} --bin rdf-fusion -- --storage-type "delta-quads" --location "memory:///" serve --bind 0.0.0.0:7878 --cors

