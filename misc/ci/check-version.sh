#!/usr/bin/env bash
# Checks that the version in Cargo.toml matches a tag (`release/<version>` or `rc/<version>-rc.<n>`).
set -euo pipefail

REF_NAME="${1#refs/tags/}"

VERSION=$(grep -m 1 "^version = " Cargo.toml | cut -d '"' -f 2)
case "$REF_NAME" in
  rc/*)
    if [[ ! "$REF_NAME" =~ ^rc/([0-9]+\.[0-9]+\.[0-9]+)-rc\.[0-9]+$ ]]; then
      echo "Error: Invalid tag $REF_NAME (expected rc/<version>-rc.<n>, e.g., rc/0.4.0-rc.1)"
      exit 1
    fi
    # Candidates are built with the final version, as the release uses the same binaries.
    EXPECTED_VERSION="${BASH_REMATCH[1]}"
    ;;
  *)
    EXPECTED_VERSION="${REF_NAME#release/}"
    EXPECTED_VERSION="${EXPECTED_VERSION#v}"
    ;;
esac
if [ "$VERSION" != "$EXPECTED_VERSION" ]; then
  echo "Error: Version mismatch. Cargo.toml has $VERSION, but tag is $REF_NAME (expected $EXPECTED_VERSION)"
  exit 1
fi
echo "Version match verified: $VERSION"
