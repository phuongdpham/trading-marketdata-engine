#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BENCH_BIN="${ROOT_DIR}/hot-plane-rust/target/release/tme_ipc_bench"

if [[ ! -x "${BENCH_BIN}" ]]; then
    cargo build --release --manifest-path "${ROOT_DIR}/hot-plane-rust/Cargo.toml" --bin tme_ipc_bench
fi

PROBE_LOG="${TMPDIR:-/tmp}/tme-rust-probe.log"
rm -f "${PROBE_LOG}"

PROBE_ARGS=(--mode probe)
if [[ -n "${SUB_CPU:-}" ]]; then
    PROBE_ARGS+=(--cpu "${SUB_CPU}")
fi
PROD_ARGS=(--mode producer)
if [[ -n "${PUB_CPU:-}" ]]; then
    PROD_ARGS+=(--cpu "${PUB_CPU}")
fi

"${BENCH_BIN}" "${PROBE_ARGS[@]}" > "${PROBE_LOG}" 2>&1 &
PROBE_PID=$!

cleanup() {
    if kill -0 "${PROBE_PID}" 2>/dev/null; then
        kill -TERM "${PROBE_PID}" 2>/dev/null || true
        wait "${PROBE_PID}" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM

for _ in $(seq 1 100); do
    if [[ -f "${PROBE_LOG}" ]] && grep -q "^READY " "${PROBE_LOG}"; then
        break
    fi
    sleep 0.02
done

"${BENCH_BIN}" "${PROD_ARGS[@]}"
wait "${PROBE_PID}"
cat "${PROBE_LOG}"
