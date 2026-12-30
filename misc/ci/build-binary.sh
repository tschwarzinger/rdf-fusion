#!/usr/bin/env bash
# Builds the release binary for a target and packages it (.tar.gz for Linux, .zip for Windows).
#
# Usage: build-binary.sh <target>
#
# Cross-compiles with cargo-zigbuild, so all targets can be built on a single Linux machine.
# Requires `cargo-zigbuild` and `zig` (`pip install ziglang cargo-zigbuild`).
set -euo pipefail

# There are two builds for Linux: `*-linux-gnu` is the default and `*-linux-musl` is statically linked,
# so it runs on any distribution (e.g., Alpine or systems with an older glibc). The musl build is
# slower (on x86-64, roughly 15-20% for BSBM and 35% for loading), as musl's `memcpy` and `memcmp` are
# not vectorized.

# The oldest glibc that the `*-linux-gnu` binaries support (e.g., Debian 10, Ubuntu 20.04, RHEL 8).
GLIBC_VERSION="2.28"

TARGET="${1:-}"
if [ -z "$TARGET" ]; then
    echo "Usage: $0 <target>"
    exit 1
fi

VERSION=$(grep -m 1 "^version = " Cargo.toml | cut -d '"' -f 2)
BINARY_DIR="target/$TARGET/release"
ARCHIVE="target/rdf-fusion-$VERSION-$TARGET"

case "$TARGET" in
    *-linux-gnu)
        cargo zigbuild --locked --profile release --bin rdf-fusion --target "$TARGET.$GLIBC_VERSION"
        ARCHIVE="$ARCHIVE.tar.gz"
        tar -czf "$ARCHIVE" -C "$BINARY_DIR" rdf-fusion
        ;;
    *-linux-musl)
        cargo zigbuild --locked --profile release --bin rdf-fusion --target "$TARGET"
        ARCHIVE="$ARCHIVE.tar.gz"
        tar -czf "$ARCHIVE" -C "$BINARY_DIR" rdf-fusion
        ;;
    *-windows-gnullvm)
        cargo zigbuild --locked --profile release --bin rdf-fusion --target "$TARGET"
        ARCHIVE="$ARCHIVE.zip"
        rm -f "$ARCHIVE"
        # Uses Python as `zip` is not installed by default.
        python3 -m zipfile -c "$ARCHIVE" "$BINARY_DIR/rdf-fusion.exe"
        ;;
    *)
        echo "Unsupported target: $TARGET"
        exit 1
        ;;
esac
echo "Created $ARCHIVE"
