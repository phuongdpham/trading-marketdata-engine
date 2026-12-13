#!/usr/bin/env bash
set -euo pipefail

# Production core-isolation / physical-core-pinning benchmark harness.
# Uses kernel-isolated CPUs (/sys/devices/system/cpu/isolated) automatically when present;
# otherwise pins all 5 busy-spinning roles to distinct physical (non-HT-sibling) cores and
# reports honest preflight isolation status + steady-state nonvoluntary context switches.
# Pass --require-isolcpus to fail fast if true Linux kernel core isolation is not active.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REQUIRE_ISOL=0
SKIP_JAVA="${SKIP_JAVA:-0}"

for arg in "$@"; do
    case "${arg}" in
        --require-isolcpus) REQUIRE_ISOL=1 ;;
        --skip-java) SKIP_JAVA=1 ;;
        *) echo "Unknown arg: ${arg} (supported: --require-isolcpus, --skip-java)" >&2; exit 2 ;;
    esac
done

expand_cpulist() {
    local spec="$1"
    local out=()
    [[ -z "${spec}" ]] && return 0
    IFS=',' read -ra parts <<< "${spec}"
    for part in "${parts[@]}"; do
        if [[ "${part}" == *-* ]]; then
            local lo="${part%-*}"
            local hi="${part#*-}"
            for ((c = lo; c <= hi; c++)); do
                out+=("${c}")
            done
        else
            out+=("${part}")
        fi
    done
    printf '%s\n' "${out[@]}"
}

ISOLATED_RAW="$(cat /sys/devices/system/cpu/isolated 2>/dev/null || true)"
NOHZ_RAW="$(cat /sys/devices/system/cpu/nohz_full 2>/dev/null || true)"
mapfile -t ISOLATED_CPUS < <(expand_cpulist "${ISOLATED_RAW}")

echo "=== Production Core-Isolation Preflight ==="
echo "Kernel isolated CPUs (/sys/.../isolated):  ${ISOLATED_RAW:-<none>}"
echo "Kernel nohz_full CPUs (/sys/.../nohz_full): ${NOHZ_RAW:-<none>}"

if [[ ${#ISOLATED_CPUS[@]} -ge 5 ]]; then
    MODE_LABEL="KERNEL-ISOLATED (isolcpus active)"
    if [[ -n "${ISOL_CPUS:-}" ]]; then
        mapfile -t SELECTED < <(expand_cpulist "${ISOL_CPUS}")
    else
        SELECTED=("${ISOLATED_CPUS[@]:0:5}")
    fi
else
    MODE_LABEL="BEST-EFFORT PHYSICAL-CORE PINNING (no host isolcpus active)"
    if [[ "${REQUIRE_ISOL}" == "1" ]]; then
        echo "ERROR: --require-isolcpus set, but fewer than 5 isolated CPUs are configured." >&2
        echo "Boot Linux host with e.g.:" >&2
        echo "  isolcpus=domain,managed_irq,3-7,11-15 nohz_full=3-7,11-15 rcu_nocbs=3-7,11-15 irqaffinity=0-2,8-10" >&2
        exit 1
    fi
    if [[ -n "${ISOL_CPUS:-}" ]]; then
        mapfile -t SELECTED < <(expand_cpulist "${ISOL_CPUS}")
    else
        # Pick 5 distinct physical cores (1 logical CPU per physical core, avoiding HT siblings).
        mapfile -t PHYS_CPUS < <(lscpu -e=CPU,CORE | awk 'NR>1 && !seen[$2]++ {print $1}')
        if [[ ${#PHYS_CPUS[@]} -lt 5 ]]; then
            echo "ERROR: need at least 5 physical cores, found ${#PHYS_CPUS[@]}" >&2
            exit 1
        fi
        # Prefer the highest physical cores so OS/IRQ activity on core 0 stays out of the way.
        START_IDX=$(( ${#PHYS_CPUS[@]} - 5 ))
        SELECTED=("${PHYS_CPUS[@]:START_IDX:5}")
    fi
fi

COND_CPU="${SELECTED[0]}"
SEND_CPU="${SELECTED[1]}"
RECV_CPU="${SELECTED[2]}"
PUB_CPU="${SELECTED[3]}"
SUB_CPU="${SELECTED[4]}"

echo "Mode: ${MODE_LABEL}"
echo "Pin map (5 distinct physical cores, zero HT sibling overlap):"
echo "  aeronmd conductor=${COND_CPU} | sender=${SEND_CPU} | receiver=${RECV_CPU} | producer=${PUB_CPU} | probe=${SUB_CPU}"
if [[ ${#ISOLATED_CPUS[@]} -lt 5 ]]; then
    echo "Tip: for zero nonvoluntary context switches on bare-metal Linux, add to kernel cmdline:"
    echo "  isolcpus=domain,managed_irq,${COND_CPU}-${SUB_CPU} nohz_full=${COND_CPU}-${SUB_CPU} rcu_nocbs=${COND_CPU}-${SUB_CPU} irqaffinity=0-2"
elif ! grep -q "irqaffinity=" /proc/cmdline 2>/dev/null; then
    echo "Note: irqaffinity= not set in /proc/cmdline; unmanaged PCIe IRQs (GPU/USB/audio) may still hit isolated cores."
fi
echo ""

"${ROOT_DIR}/scripts/build-aeronmd.sh" >/dev/null
if [[ ! -x "${ROOT_DIR}/hot-plane-rust/target/release/tme_ipc_bench" ]]; then
    cargo build --release --manifest-path "${ROOT_DIR}/hot-plane-rust/Cargo.toml" --bin tme_ipc_bench
fi

export AERON_CONDUCTOR_CPU_AFFINITY="${COND_CPU}"
export AERON_SENDER_CPU_AFFINITY="${SEND_CPU}"
export AERON_RECEIVER_CPU_AFFINITY="${RECV_CPU}"
export PUB_CPU
export SUB_CPU

echo "--- [1/3] Rust 2-thread -> pinned C aeronmd ---"
"${ROOT_DIR}/scripts/run-with-aeronmd.sh" \
    "${ROOT_DIR}/hot-plane-rust/target/release/tme_ipc_bench" \
    --mode threads --pub-cpu "${PUB_CPU}" --sub-cpu "${SUB_CPU}"
echo ""

echo "--- [2/3] Rust 2-process (separate OS processes) -> pinned C aeronmd ---"
"${ROOT_DIR}/scripts/run-with-aeronmd.sh" "${ROOT_DIR}/scripts/bench-rust-multiprocess.sh"
echo ""

if [[ "${SKIP_JAVA}" != "1" ]]; then
    echo "--- [3/3] Java 25 (--no-daemon) -> pinned C aeronmd (conductor=${COND_CPU},sender=${SEND_CPU},receiver=${RECV_CPU}) ---"
    "${ROOT_DIR}/scripts/run-with-aeronmd.sh" \
        "${ROOT_DIR}/hot-plane/gradlew" -p "${ROOT_DIR}/hot-plane" --no-daemon ipcLatencyBench --offline
fi
