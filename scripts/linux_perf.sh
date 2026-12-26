#!/usr/bin/env bash
# Reproducible Linux hardware-counter profiling & core-isolation checklist.
# Run on a bare-metal Linux machine (NOT inside Windows / unpinned containers)
# to gather real perf counters and flamegraphs for OrderBook.
#
# Recommended kernel boot parameters for isolated measurement core (example: CPU 2):
#   isolcpus=2,3 nohz_full=2,3 rcu_nocbs=2,3 intel_pstate=disable
# Recommended runtime setup:
#   sudo cpupower frequency-set -g performance
#   echo 0 | sudo tee /proc/sys/kernel/nmi_watchdog
#   # Pin IRQs away from isolated cores via /proc/irq/*/smp_affinity_list
#   # Ensure hyperthread sibling (e.g. CPU 3 if 2/3 share a physical core) stays idle.

set -euo pipefail

CORE="${ENGINE_CORE:-2}"
BIN_EVAL="./target/release/bench"
BIN_UDP="./target/release/udp_t2t"
BIN_ITCH="./target/release/itch_replay"

echo "=== Building release binaries with target-cpu=native ==="
cargo build --release -p bench -p server --bins

echo "=== Full Reproducible Proof Bundle (SVGs + JSON + Crash Recovery) ==="
./target/release/proof_run --out-dir docs

echo "=== Environment ==="
uname -a
lscpu | grep -E "Model name|CPU\(s\)|Thread\(s\) per core|Core\(s\) per socket|L1d|L2|L3" || true
cat /sys/devices/system/cpu/cpu"${CORE}"/cpufreq/scaling_governor 2>/dev/null || echo "governor: unknown"

echo "=== perf stat: FlatBook 1M-sample evaluation (pinned to core ${CORE}) ==="
taskset -c "${CORE}" perf stat \
  -e cycles,instructions,branch-instructions,branch-misses,L1-dcache-loads,L1-dcache-load-misses,LLC-loads,LLC-load-misses,dTLB-load-misses \
  "${BIN_EVAL}" evaluate --samples 1000000

echo "=== perf stat: Multi-symbol ITCH 5.0 replay (5M synthetic msgs or ITCH_FILE) ==="
if [[ -n "${ITCH_FILE:-}" ]]; then
  taskset -c "${CORE}" perf stat \
    -e cycles,instructions,branch-misses,L1-dcache-load-misses,LLC-load-misses,dTLB-load-misses \
    "${BIN_ITCH}" --itch-file "${ITCH_FILE}"
else
  taskset -c "${CORE}" perf stat \
    -e cycles,instructions,branch-misses,L1-dcache-load-misses,LLC-load-misses,dTLB-load-misses \
    "${BIN_ITCH}" --generate 5000000 --symbols 64
fi

echo "=== Open-loop UDP loopback tick-to-trade (Disabled vs Async WAL vs StrictSync WAL) ==="
"${BIN_UDP}" --count 50000 --rate 20000 --wal-mode disabled --engine-core "${CORE}"
"${BIN_UDP}" --count 50000 --rate 20000 --wal-mode disabled --handle-only --engine-core "${CORE}"
"${BIN_UDP}" --count 50000 --rate 20000 --wal-mode async --engine-core "${CORE}"
"${BIN_UDP}" --count 2000 --rate 0 --wal-mode strict-sync --engine-core "${CORE}"

if command -v cargo-flamegraph >/dev/null 2>&1 || perf record --version >/dev/null 2>&1; then
  echo "=== Recording perf profile (flat_bench_perf.data) ==="
  taskset -c "${CORE}" perf record -F 999 -g --call-graph dwarf -o flat_bench_perf.data \
    "${BIN_EVAL}" evaluate --samples 1000000
  echo "Inspect with: perf report -i flat_bench_perf.data"
fi
