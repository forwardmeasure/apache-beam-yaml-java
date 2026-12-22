#!/usr/bin/env bash
set -euo pipefail

# Bootstraps the pinned upstream Apache Beam pipeline.schema.yaml into
# beam-yaml-model/src/main/schema/upstream/<version>/ with provenance and SHA-256.
#
# Uses whichever downloader is available on the host (curl, wget, or python3).
# Normal Maven builds read the vendored copy offline and never call this script.

BEAM_VERSION="${1:-2.78.0}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
OUT_DIR="${REPO_ROOT}/beam-yaml-model/src/main/schema/upstream/${BEAM_VERSION}"
TARGET_FILE="${OUT_DIR}/pipeline.schema.yaml"
SOURCE_URL="https://raw.githubusercontent.com/apache/beam/v${BEAM_VERSION}/sdks/python/apache_beam/yaml/pipeline.schema.yaml"

mkdir -p "${OUT_DIR}"

download() {
  local url="$1"
  local dest="$2"
  if command -v curl >/dev/null 2>&1; then
    echo "Downloading via curl: ${url}"
    curl -fsSL "${url}" -o "${dest}"
  elif command -v wget >/dev/null 2>&1; then
    echo "Downloading via wget: ${url}"
    wget -qO "${dest}" "${url}"
  elif command -v python3 >/dev/null 2>&1; then
    echo "Downloading via python3: ${url}"
    python3 -c "import urllib.request, sys; urllib.request.urlretrieve(sys.argv[1], sys.argv[2])" "${url}" "${dest}"
  else
    echo "ERROR: None of curl, wget, or python3 is available to download ${url}" >&2
    exit 1
  fi
}

sha256_file() {
  local file="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "${file}" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "${file}" | awk '{print $1}'
  elif command -v python3 >/dev/null 2>&1; then
    python3 -c "import hashlib, sys; print(hashlib.sha256(open(sys.argv[1],'rb').read()).hexdigest())" "${file}"
  else
    echo "ERROR: No SHA-256 tool available" >&2
    exit 1
  fi
}

download "${SOURCE_URL}" "${TARGET_FILE}"
DIGEST="$(sha256_file "${TARGET_FILE}")"

# Resolve tag commit if curl/python3 available (best effort; non-fatal offline).
COMMIT="unknown"
TAG_API="https://api.github.com/repos/apache/beam/git/ref/tags/v${BEAM_VERSION}"
if command -v curl >/dev/null 2>&1 && command -v python3 >/dev/null 2>&1; then
  COMMIT="$(curl -fsSL "${TAG_API}" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("object",{}).get("sha","unknown"))' 2>/dev/null || echo "unknown")"
fi

cat > "${OUT_DIR}/provenance.properties" <<EOF
upstream.project=Apache Beam
upstream.version=${BEAM_VERSION}
upstream.tag=v${BEAM_VERSION}
upstream.commit=${COMMIT}
upstream.source.path=sdks/python/apache_beam/yaml/pipeline.schema.yaml
upstream.source.url=${SOURCE_URL}
upstream.license=Apache-2.0
sha256=${DIGEST}
EOF

echo "Vendored ${TARGET_FILE}"
echo "SHA-256: ${DIGEST}"
echo "Tag SHA: ${COMMIT}"
