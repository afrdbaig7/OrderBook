# Verifiable Proof Report — OrderBook (Safe Rust Matching Engine)

> **Generated live by:** `cargo run --release -p server --bin proof_run`  
> **Commit:** `da17186` | **Host:** `windows / x86_64` | **TSC:** `3.110 GHz` | **Empty bracket:** `15.11 ns`  
> **Raw JSON:** [`proof_results.json`](proof_results.json)

## 0. Live Exchange Capture Reconciliation

Real live **Binance Spot BTCUSDT** session captured via `scripts/capture_binance.py` (`docs/captures/btcusdt_live.obcap`, `sha256: 42c7a3e7cf8ad571707fac86f97f962db7c682764ac3880d9c63b4f60cef4b48`):

```text
verify_capture: bytes=253227 records=135 price_scale=2 qty_scale=5 sha256=42c7a3e7cf8ad571707fac86f97f962db7c682764ac3880d9c63b4f60cef4b48
verify_capture: diffs_applied=125 diffs_skipped_stale=5 level_updates=4971 sequence_gaps=0 crossed_violations=0
verify_capture: snapshots_seen=5 snapshots_reconciled=3 levels_compared=5968 outer_edge_uninitialized=32 price_mismatches=0 qty_mismatches=0
verify_capture: final_bbo bid=Some((4594584, 145308)) ask=Some((4594585, 165950)) elapsed_ms=3.47 updates_per_sec=1433267 diff_p50=2401ns p99=351231ns p99.9=366335ns
```

## 1. Correctness & Crash-Recovery Proofs

| Proof | Result | Evidence |
|---|---|---|
| **Differential Parity** (`FlatBook` vs. `OrderBook`) | **PASS** | 10000 commands, 25309 events matched byte-for-byte; snapshot SHA-256 `eb718d5703a60eec` |
| **Subprocess Crash-Kill WAL Recovery** (exit `137`) | **PASS** | 500 durable cmds (16 batched `fsync`s); torn tail detected=`true`, 1-bit flip detected=`true`, exact FIFO state SHA-256 `8f3befd38f03ecc8` == reference |

## 2. O(1) vs. O(n) Mid-Queue Cancel Scaling

![Depth Scaling](charts/depth_scaling.svg)

| Resting Orders (same level) | `OrderBook` (`VecDeque`) p50 | `FlatBook` (`IdIndex`) p50 | `FlatBook` (`OrderHandle`) p50 |
|---:|---:|---:|---:|
| 10 | 91 ns | 33 ns | **22 ns** |
| 100 | 131 ns | 33 ns | **22 ns** |
| 1000 | 345 ns | 32 ns | **23 ns** |
| 10000 | 2951 ns | 40 ns | **27 ns** |
| 100000 | 61471 ns | 42 ns | **28 ns** |

## 3. Cache-Temperature Ladder (Warm L1 → 32 MiB Cold LLC)

![Cache Ladder](charts/cache_ladder.svg)

| Tier | Thrash Size | Samples | p50 | p99 | p99.9 | p99.99 |
|---|---:|---:|---:|---:|---:|---:|
| Warm L1 | 0 B | 50000 | 40 ns | 42 ns | 49 ns | 119 ns |
| L2 (512 KiB) | 524288 B | 5000 | 53 ns | 72 ns | 212 ns | 394 ns |
| L3 (4 MiB) | 4194304 B | 3000 | 186 ns | 658 ns | 1228 ns | 3709 ns |
| Cold LLC (32 MiB) | 33554432 B | 1500 | 523 ns | 2049 ns | 2733 ns | 3051 ns |

## 4. Open-Loop Wait-Free SPSC Pipeline Load Curve

![Open-Loop Load Curve](charts/open_loop_load.svg)

| Load % | Target ops/s | Achieved ops/s | p50 | p99 | p99.9 | p99.99 |
|---:|---:|---:|---:|---:|---:|---:|
| 10% | 1372803 | 1372817 | 271 ns | 672255 ns | 983039 ns | 1014271 ns |
| 25% | 3432008 | 3431987 | 259 ns | 122879 ns | 202751 ns | 214143 ns |
| 50% | 6864017 | 6863760 | 304 ns | 2897 ns | 13399 ns | 18159 ns |
| 75% | 10296026 | 10293842 | 442 ns | 2819 ns | 4823 ns | 5747 ns |
| 90% | 12355231 | 12353165 | 629 ns | 8927 ns | 14071 ns | 15831 ns |

## 5. Durability Trade-Off Ladder (In-Memory → Group-Commit → Strict fsync)

![Durability Ladder](charts/durability_ladder.svg)

| Mode | Orders | `fsync`s | Throughput | Batch/Ack p50 | Batch/Ack p99 | Crash-Safe on Ack? |
|---|---:|---:|---:|---:|---:|:---:|
| Disabled | 20000 | 0 | **13174363 ops/s** | 1 µs | 1 µs | no |
| Async SPSC | 20000 | 0 | **3872517 ops/s** | 1 µs | 1 µs | no |
| GroupCommit(1) | 256 | 256 | **1031 ops/s** | 889 µs | 1980 µs | yes |
| GroupCommit(16) | 2048 | 128 | **16218 ops/s** | 911 µs | 3763 µs | yes |
| GroupCommit(64) | 4096 | 64 | **65705 ops/s** | 889 µs | 3137 µs | yes |
| GroupCommit(256) | 8192 | 32 | **217953 ops/s** | 1142 µs | 1746 µs | yes |
| StrictSync | 256 | 256 | **890 ops/s** | 861 µs | 5835 µs | yes |

## 6. `OrderHandle` A/B & Safe Rust vs. `unsafe` Cost

![Safe vs Unsafe](charts/safe_vs_unsafe.svg)

| Variant | Batch Mean | p50 (incl. bracket) | p99 | p99.9 | p99.99 |
|---|---:|---:|---:|---:|---:|
| IdIndex + Vec<Event> | **38.95 ns** | 68 ns | 110 ns | 194 ns | 904 ns |
| IdIndex + EventSink | **25.19 ns** | 57 ns | 117 ns | 376 ns | 1328 ns |
| OrderHandle (no hash) | **20.00 ns** | 46 ns | 73 ns | 105 ns | 1184 ns |

Isolated bitmap+level kernel (`1,000,000` iters, `crates/bench/src/safe_vs_unsafe.rs`): **`SafeMasked` = 2.62 ns** (p50 26 ns) vs. **`UnsafeUnchecked` = 2.02 ns** (p50 24 ns) — delta **`+0.60 ns` (+29.7%)**. `crates/engine` keeps `#![forbid(unsafe_code)]`.

## 7. Honest Environment Limits

- Executed on **windows (x86_64)** without Linux `isolcpus`, `nohz_full`, `SCHED_FIFO`, or kernel-bypass NIC (`AF_XDP`/`DPDK`).
- Run `ENGINE_CORE=2 bash scripts/linux_perf.sh` on bare-metal Linux to attach hardware `perf stat` counters (IPC, branch misses, L1d/LLC/dTLB misses) and flamegraphs.
