#!/usr/bin/env bash
# Generates Markdown release notes linking to the artifacts on the CDN.
#
# Usage: prepare-release-notes.sh <checksums-file> <version> <output-file>
set -euo pipefail

CHECKSUMS="$1"
VERSION="$2"
OUTPUT="$3"
BASE_URL="${RDF_FUSION_RELEASES_URL:-https://cdn.rdf-fusion.org/releases}/$VERSION"

{
  echo "## Downloads"
  echo
  while read -r _ FILE; do
    echo "- [$FILE]($BASE_URL/$FILE)"
  done <"$CHECKSUMS"
  echo "- [SHA256SUMS]($BASE_URL/SHA256SUMS)"
} >"$OUTPUT"
