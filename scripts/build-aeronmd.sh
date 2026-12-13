#!/usr/bin/env bash
set -euo pipefail

AERON_VERSION="${AERON_VERSION:-1.54.3}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TOOLS_DIR="${ROOT_DIR}/.tools"
SRC_DIR="${TOOLS_DIR}/src/aeron-${AERON_VERSION}"
BUILD_DIR="${TOOLS_DIR}/build/aeron-${AERON_VERSION}"
BIN_DIR="${TOOLS_DIR}/aeron/bin"
TARGET_BIN="${BIN_DIR}/aeronmd"

if [[ -x "${TARGET_BIN}" && "${FORCE_REBUILD:-0}" != "1" ]]; then
    echo "aeronmd ${AERON_VERSION} already built at ${TARGET_BIN}"
    exit 0
fi

mkdir -p "${TOOLS_DIR}/src" "${BUILD_DIR}" "${BIN_DIR}"

if [[ ! -d "${SRC_DIR}/.git" ]]; then
    echo "Cloning aeron-io/aeron tag ${AERON_VERSION}..."
    git clone --depth 1 --branch "${AERON_VERSION}" https://github.com/aeron-io/aeron.git "${SRC_DIR}"
fi

echo "Configuring aeronmd (Release)..."
cmake -S "${SRC_DIR}" -B "${BUILD_DIR}" \
    -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_AERON_DRIVER=ON \
    -DBUILD_AERON_ARCHIVE_API=OFF \
    -DAERON_TESTS=OFF \
    -DAERON_SYSTEM_TESTS=OFF \
    -DAERON_BUILD_SAMPLES=OFF \
    -DAERON_BUILD_DOCUMENTATION=OFF \
    -DAERON_INSTALL_TARGETS=OFF

JOBS="$(nproc 2>/dev/null || echo 4)"
echo "Building static aeronmd_s with -j${JOBS}..."
cmake --build "${BUILD_DIR}" --target aeronmd_s --parallel "${JOBS}"

BUILT_BIN="$(find "${BUILD_DIR}" -type f -name aeronmd_s -perm -u+x | head -n 1)"
if [[ -z "${BUILT_BIN}" ]]; then
    echo "ERROR: aeronmd_s binary not found under ${BUILD_DIR}" >&2
    exit 1
fi

cp -f "${BUILT_BIN}" "${TARGET_BIN}"
chmod +x "${TARGET_BIN}"
echo "Installed aeronmd ${AERON_VERSION} -> ${TARGET_BIN}"
