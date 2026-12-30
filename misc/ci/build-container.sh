#!/usr/bin/env bash
# Builds the RDF Fusion container image from released binary tarballs and pushes it to Codeberg.
#
# Usage: build-container.sh <version> <amd64-tarball> [arm64-tarball]
#
#   version         e.g., 0.4.0 (without the `release/` prefix)
#   amd64-tarball   e.g., rdf-fusion-0.4.0-x86_64-unknown-linux-gnu.tar.gz
#   arm64-tarball   optional; e.g., rdf-fusion-0.4.0-aarch64-unknown-linux-gnu.tar.gz
#                   When provided, builds and pushes a multi-arch (linux/amd64 + linux/arm64) index.
#
# Environment:
#   CODEBERG_PACKAGES_TOKEN  Codeberg access token with the `write:package` scope.

set -euo pipefail

VERSION="$1"
AMD64_TARBALL="$2"
ARM64_TARBALL="${3:-}"
REGISTRY="codeberg.org"
REGISTRY_USERNAME="tschwarzinger"
IMAGE="$REGISTRY/rdf-fusion/rdf-fusion"
BASE_IMAGE="gcr.io/distroless/cc-debian13:nonroot"

if [[ ! "$VERSION" =~ ^([0-9]+)\.([0-9]+)\.[0-9]+$ ]]; then
  echo "Invalid version: $VERSION" >&2
  exit 1
fi
MINOR_VERSION="${BASH_REMATCH[1]}.${BASH_REMATCH[2]}"

RELEASES=$(
  {
    git ls-remote --tags --refs origin 'release/*' | sed 's|.*refs/tags/release/||'
    echo "$VERSION"
  } | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' | sort -uV
)
NEWEST=$(echo "$RELEASES" | tail -n 1)
NEWEST_IN_MINOR=$(echo "$RELEASES" | awk -F . -v minor="$MINOR_VERSION" '$1 "." $2 == minor' | tail -n 1)

TAGS=("$VERSION")
if [ "$VERSION" = "$NEWEST_IN_MINOR" ]; then
  TAGS+=("$MINOR_VERSION")
fi
if [ "$VERSION" = "$NEWEST" ]; then
  TAGS+=("latest")
fi

CONTEXT=$(mktemp -d)
trap 'rm -rf "$CONTEXT"' EXIT

# Builds and pushes a single-platform image, printing its mutated digest reference to stdout.
build_platform_image() {
  local platform="$1"
  local tarball="$2"
  local target_tag="$3"
  local dir="$CONTEXT/${platform//\//-}"

  mkdir -p "$dir/rootfs"
  mkdir -m 0775 "$dir/rootfs/data"

  tar -xzf "$tarball" -C "$dir" rdf-fusion
  chmod 0755 "$dir/rdf-fusion"

  # Create the layer tarball in userspace (no lchown needed)
  tar -cf "$dir/layer.tar" \
    --transform='s|^rdf-fusion$|usr/local/bin/rdf-fusion|' \
    --owner=0 --group=0 -C "$dir" rdf-fusion

  # Append /data owned by 65532:0
  tar -rf "$dir/layer.tar" \
    --owner=65532 --group=0 -C "$dir/rootfs" data

  crane append \
    --platform "$platform" \
    -b "$BASE_IMAGE" \
    -f "$dir/layer.tar" \
    -t "$target_tag" >/dev/null

  crane mutate "$target_tag" \
    --label "org.opencontainers.image.title=rdf-fusion" \
    --label "org.opencontainers.image.version=$VERSION" \
    --label "org.opencontainers.image.source=https://codeberg.org/rdf-fusion/rdf-fusion" \
    --label "org.opencontainers.image.licenses=Apache-2.0" \
    --workdir "/data" \
    --exposed-ports "7878/tcp" \
    --entrypoint "/usr/local/bin/rdf-fusion" \
    --cmd "--storage-type" \
    --cmd "delta-quads" \
    --cmd "--location" \
    --cmd "file:///data/" \
    --cmd "serve" \
    --cmd "--bind" \
    --cmd "0.0.0.0:7878"
}

# Authenticate to Codeberg
echo "$CODEBERG_PACKAGES_TOKEN" | crane auth login "$REGISTRY" -u "$REGISTRY_USERNAME" --password-stdin

if [ -n "$ARM64_TARBALL" ]; then
  AMD64_REF=$(build_platform_image "linux/amd64" "$AMD64_TARBALL" "$IMAGE:$VERSION-amd64")
  ARM64_REF=$(build_platform_image "linux/arm64" "$ARM64_TARBALL" "$IMAGE:$VERSION-arm64")
  crane index append -t "$IMAGE:$VERSION" -m "$AMD64_REF" -m "$ARM64_REF"
else
  build_platform_image "linux/amd64" "$AMD64_TARBALL" "$IMAGE:$VERSION" >/dev/null
fi

# Tag minor / latest (server-side, instant)
for TAG in "${TAGS[@]}"; do
  [ "$TAG" = "$VERSION" ] || crane tag "$IMAGE:$VERSION" "$TAG"
done
