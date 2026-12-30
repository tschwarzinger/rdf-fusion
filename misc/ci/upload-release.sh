#!/usr/bin/env bash
# Uploads the files of a release or a release candidate to the CDN.
#
# Usage: upload-release.sh <directory> <tag>
#
#   directory  contains the files and their checksums (SHA256SUMS)
#   tag        e.g., release/0.4.0 or rc/0.4.0-rc.1
#
# The files are available at https://cdn.rdf-fusion.org/releases/<version>/ (e.g., `0.4.0` or
# `0.4.0-rc.1`). For the newest release, `releases/latest.txt` contains the version, which the install
# scripts use. The CDN caches files for some hours, so files of existing versions are never replaced.
#
# Requires the AWS CLI and its credentials for the bucket. If `BUNNY_API_KEY` is set, the CDN cache
# entry for `releases/latest.txt` is purged after updating it.
set -euo pipefail

DIRECTORY="$1"
TAG="$2"
VERSION="${TAG#*/}"
ENDPOINT_URL="${RDF_FUSION_S3_ENDPOINT_URL:-https://de-s3.storage.bunnycdn.com}"
RELEASES="s3://rdf-fusion-public/releases"

s3_cp() {
  aws s3 cp --no-progress --endpoint-url "$ENDPOINT_URL" "$@"
}

(cd "$DIRECTORY" && sha256sum --check --strict --quiet SHA256SUMS)

if EXISTING=$(s3_cp "$RELEASES/$VERSION/SHA256SUMS" - 2>/dev/null); then
  if [ "$EXISTING" != "$(cat "$DIRECTORY/SHA256SUMS")" ]; then
    echo "Error: $VERSION has already been uploaded with different files. Create a new candidate." >&2
    exit 1
  fi
  echo "$VERSION has already been uploaded"
else
  while read -r _ FILE; do
    s3_cp "$DIRECTORY/$FILE" "$RELEASES/$VERSION/$FILE"
  done <"$DIRECTORY/SHA256SUMS"
  # Last, as it marks the upload as complete.
  s3_cp "$DIRECTORY/SHA256SUMS" "$RELEASES/$VERSION/SHA256SUMS"
fi

# Candidates and releases of older versions (e.g., backports) must not become the latest version.
if [[ "$TAG" == release/* ]]; then
  NEWEST=$({
    git ls-remote --tags --refs origin 'release/*' | sed 's|.*refs/tags/release/||'
    echo "$VERSION"
  } | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' | sort -uV | tail -n 1)
  if [ "$VERSION" = "$NEWEST" ]; then
    echo "$VERSION" | s3_cp - "$RELEASES/latest.txt" --content-type text/plain
    if [ -n "${BUNNY_API_KEY:-}" ]; then
      curl --fail-with-body -sS -X POST \
        -H "AccessKey: $BUNNY_API_KEY" \
        "https://api.bunny.net/purge?url=https%3A%2F%2Fcdn.rdf-fusion.org%2Freleases%2Flatest.txt"
    fi
  fi
fi
