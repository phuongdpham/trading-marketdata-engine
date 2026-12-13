#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
AERONMD="${ROOT_DIR}/.tools/aeron/bin/aeronmd"

if [[ ! -x "${AERONMD}" ]]; then
    "${ROOT_DIR}/scripts/build-aeronmd.sh"
fi

if [[ -z "${AERON_DIR:-}" ]]; then
    if [[ -d /dev/shm && -w /dev/shm ]]; then
        export AERON_DIR="/dev/shm/aeron-tme-c"
    else
        export AERON_DIR="/tmp/aeron-tme-c"
    fi
fi
export EMBEDDED_DRIVER="false"

MODE="${AERONMD_MODE:-bench}"
if [[ "${MODE}" == "bench" ]]; then
    export AERON_THREADING_MODE="DEDICATED"
    export AERON_CONDUCTOR_IDLE_STRATEGY="spin"
    export AERON_SENDER_IDLE_STRATEGY="spin"
    export AERON_RECEIVER_IDLE_STRATEGY="spin"
    export AERON_TERM_BUFFER_SPARSE_FILE="false"
else
    export AERON_THREADING_MODE="SHARED"
    export AERON_SHARED_IDLE_STRATEGY="backoff"
    export AERON_TERM_BUFFER_SPARSE_FILE="true"
fi

export AERON_SPIES_SIMULATE_CONNECTION="true"
export AERON_DIR_DELETE_ON_START="true"
export AERON_DIR_DELETE_ON_SHUTDOWN="true"

"${AERONMD}" > "${TMPDIR:-/tmp}/aeronmd.log" 2>&1 &
DRIVER_PID=$!

cleanup() {
    if kill -0 "${DRIVER_PID}" 2>/dev/null; then
        kill -TERM "${DRIVER_PID}" 2>/dev/null || true
        wait "${DRIVER_PID}" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM

for _ in $(seq 1 100); do
    if [[ -f "${AERON_DIR}/cnc.dat" ]]; then
        break
    fi
    if ! kill -0 "${DRIVER_PID}" 2>/dev/null; then
        echo "ERROR: aeronmd exited prematurely:" >&2
        cat "${TMPDIR:-/tmp}/aeronmd.log" >&2
        exit 1
    fi
    sleep 0.05
done

if [[ ! -f "${AERON_DIR}/cnc.dat" ]]; then
    echo "ERROR: timed out waiting for ${AERON_DIR}/cnc.dat" >&2
    exit 1
fi

"$@"
