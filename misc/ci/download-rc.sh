#!/usr/bin/env bash
# Downloads the files of the newest release candidate that was built from the current commit.
#
# Usage: download-rc.sh <version> <directory>
#
# Fails if there is no candidate for this commit, so a release never contains anything untested.
set -euo pipefail

VERSION="$1"
DIRECTORY="$2"
RELEASES_URL="${RDF_FUSION_RELEASES_URL:-https://cdn.rdf-fusion.org/releases}"

COMMIT=$(git rev-parse HEAD)
# Annotated tags are listed twice. The entry with the suffix `^{}` contains the commit.
TAG=$(git ls-remote --tags origin "rc/$VERSION-rc.*" |
  awk -v commit="$COMMIT" '$1 == commit { sub("refs/tags/", "", $2); sub(/\^\{\}$/, "", $2); print $2 }' |
  sort -V | tail -n 1)
if [ -z "$TAG" ]; then
  echo "Error: There is no release candidate rc/$VERSION-rc.<n> for commit $COMMIT" >&2
  exit 1
fi
echo "Using release candidate $TAG"

mkdir -p "$DIRECTORY"
cd "$DIRECTORY"
download() {
  curl -fsSL --retry 5 --retry-delay 10 -o "$1" "$RELEASES_URL/${TAG#rc/}/$1"
}
download SHA256SUMS
while read -r _ FILE; do
  download "$FILE"
done <SHA256SUMS
sha256sum --check --strict SHA256SUMS
