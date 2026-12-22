#!/usr/bin/env bash
# Builds the RDF Fusion container image from a released binary tarball and pushes it to Codeberg.
#
# Usage: build-container.sh <binary-tarball> <version>
#
#   binary-tarball  e.g., rdf-fusion-0.3.1-x86_64-unknown-linux-gnu.tar.gz (from build-binary.sh)
#   version         e.g., 0.3.1 (without the `release/` prefix)
#
# Environment:
#   CODEBERG_PACKAGES_TOKEN  Codeberg access token with the `write:package` scope.

set -euo pipefail

TARBALL="$1"
VERSION="$2"
REGISTRY="codeberg.org"
REGISTRY_USERNAME="tschwarzinger"
IMAGE="$REGISTRY/rdf-fusion/rdf-fusion"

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

tar -xzf "$TARBALL" -C "$CONTEXT" rdf-fusion
chmod 0755 "$CONTEXT/rdf-fusion"
mkdir -p "$CONTEXT/rootfs"
mkdir -m 0775 "$CONTEXT/rootfs/data"

# 1. Create the layer tarball in userspace (no lchown needed)
tar -cf "$CONTEXT/layer.tar" \
  --transform='s|^rdf-fusion$|usr/local/bin/rdf-fusion|' \
  --owner=0 --group=0 -C "$CONTEXT" rdf-fusion

# Append /data owned by 65532:0
tar -rf "$CONTEXT/layer.tar" \
  --owner=65532 --group=0 -C "$CONTEXT/rootfs" data

# 2. Authenticate to Codeberg
echo "$CODEBERG_PACKAGES_TOKEN" | crane auth login "$REGISTRY" -u "$REGISTRY_USERNAME" --password-stdin

# 3. Append layer to distroless and push the primary tag
crane append \
  --platform linux/amd64 \
  -b gcr.io/distroless/cc-debian13:nonroot \
  -f "$CONTEXT/layer.tar" \
  -t "$IMAGE:$VERSION"

# 4. Apply labels and entrypoint
# 4. Apply labels, workdir, exposed port, entrypoint, and default CMD
crane mutate "$IMAGE:$VERSION" \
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

# 5. Tag minor / latest (server-side, instant)
for TAG in "${TAGS[@]}"; do
  [ "$TAG" = "$VERSION" ] || crane tag "$IMAGE:$VERSION" "$TAG"
done