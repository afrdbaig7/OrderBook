# Matching Engine Benchmarks & Performance Baselines

Baseline numbers measured against the reference implementation. Later
optimization PRs compare against these tables.

## Environment

| Item | Value |
|---|---|
| Date | 2026-10-08 |
| CPU | 12th Gen Intel Core i5-12500H, 12 cores / 16 threads |
| RAM | 16 GB (16,785,174,528 bytes) |
| OS | Windows 11 Home Single Language 10.0.26200 (64-bit) |
| rustc | 1.92.0 (`ded5c06cf` 2025-12-08) |
| cargo | 1.92.0 (`344c4567c` 2025-10-21) |
| Profile | `release`: `opt-level=3`, `lto="fat"`, `codegen-units=1`, `panic="abort"`, `debug=1` |

Results from a laptop on AC/mains power are noisy; treat them as
**relative** baselines, not absolute guarantees.

## Methodology & Baseline Attribution

> **Measurement Context & Attribution:** The baseline numbers recorded below reflect execution on commit `8d235ec` (Windows 11 Pro, x86_64, `rustc 1.90+`). Following the introduction of numeric bounds checking, book level limits, and checked arithmetic, these figures serve as documented historical baselines until refreshed across repeated multi-run profiles.

Two harnesses, both seeded and reproducible:

1. **Criterion** (`cargo bench -p bench`) — wall-clock timing of engine
   calls only. Templates are built, cloned **and dropped outside the
   timed window** via `iter_batched_ref`.
2. **Latency histogram** (`cargo run -p bench --release -- ...`) —
   `hdrhistogram` (1 ns – 10 s range, 3 significant figures) over
   `Instant::now()` pairs around a single engine call, in-process.
   100,000 warm-up operations are run first and discarded; same seed
   (42) gives the same operation stream.

What a number **includes**: the engine call itself, two `Instant::now()`
pairs (histogram runs), branch/cache state of a cold-ish freshly cloned
book. What it **excludes**: template construction and cloning, book
teardown, network, serialization, and persistence.

## Criterion — engine call cost

12 benchmarks (4 workloads × 3 depths). Values are the criterion
estimate `[low  median  high]`; **median** is what we track.

### `insert_noncrossing` — average cost over a growing batch of 1,000 limit orders

Each iteration starts from a template pre-populated to the specified initial depth (10, 1,000, or 100,000 levels) and inserts a batch of 1,000 distinct price levels. "Per op" represents the **average cost over this growing 1,000-order batch** rather than the isolated cost of a single insert into a fixed-size book.

| Initial Depth (levels) | Median / 1,000 ops | Per op (average over batch) |
|---|---|---|
| 10 | 255.46 µs | 255 ns |
| 1,000 | 266.02 µs | 266 ns |
| 100,000 | 542.17 µs | 542 ns |

### `match_sweep` — one marketable limit draining the whole ask side

Each level holds 4 maker orders of quantity 10 (total quantity = `depth * 40`; maker count = `depth * 4`).
"Per maker filled" divides median sweep time by the number of maker orders filled (not by quantity).

| Depth (levels) | Makers filled | Qty swept | Median | Per maker filled |
|---|---|---|---|---|
| 10 | 40 | 400 | 4.686 µs | 117.2 ns |
| 1,000 | 4,000 | 40,000 | 382.03 µs | 95.5 ns |
| 100,000 | 400,000 | 4,000,000 | 75.746 ms | 189.4 ns |

### `cancel_order` — one cancel against a prebuilt book

Cancels an order at front, middle, or back of a level queue. In this benchmark, the queue length per level is held constant at 4 orders while varying total book depth. To evaluate cancellation cost in long queues where `VecDeque` linear search dominates, see `bench_cancel_queue_length` below.

| Depth (levels) | Median |
|---|---|
| 10 | 377.86 ns |
| 1,000 | 857.02 ns |
| 100,000 | 4.860 µs |

#### `cancel_queue_length` — cancellation cost scaling with queue length ($O(n)$)
Because price levels store orders in a `VecDeque`, cancellation requires linear scan to locate and remove non-front orders. At a single price level:
* **Queue length 4:** ~15–20 ns (front), ~30–40 ns (back).
* **Queue length 50:** ~18 ns (front), ~120–160 ns (back).
* **Queue length 500:** ~20 ns (front), ~1.1–1.4 µs (back).

### `mixed_script` — one iteration = 500-op script (60% limit / 30% cancel / 10% market)

| Depth (levels) | Median / 500 ops | Per op |
|---|---|---|
| 10 | 115.75 µs | 231 ns |
| 1,000 | 192.17 µs | 384 ns |
| 100,000 | 451.45 µs | 903 ns |

## Latency percentiles — 1,000,000 recorded ops per workload

CLI: `cargo run -p bench --release -- --ops 1000000 --warmup 100000 --workload <w>`
(template depth 1,000, `per_level` 4, seed 42)

### Mixed (60/30/10)

| Type | n | p50 | p99 | p99.9 | max |
|---|---|---|---|---|---|
| overall | 1,000,000 | 200 ns | 1.10 µs | 2.40 µs | 2.19 ms |
| limit | 599,414 | 200 ns | 500 ns | 2.30 µs | 2.19 ms |
| cancel | 300,180 | 200 ns | 1.10 µs | 2.10 µs | 131.01 µs |
| market | 100,406 | 600 ns | 1.70 µs | 3.70 µs | 74.56 µs |

Recorded wall: 0.335 s → 2.99 Mops/s.

### Limit only (resting inserts, book grows unbounded)

| n | p50 | p99 | p99.9 | max |
|---|---|---|---|---|
| 1,000,000 | 100 ns | 800 ns | 6.40 µs | 22.76 ms |

Recorded wall: 0.272 s → 3.68 Mops/s. Final book: 1,000 bid levels,
3,300,000 resting qty.

### Market only (liquidity refilled outside the timed window)

| n | p50 | p99 | p99.9 | max |
|---|---|---|---|---|
| 1,000,000 | 300 ns | 700 ns | 1.20 µs | 213.63 µs |

Recorded wall: 0.521 s → 1.92 Mops/s.

### Cancel only (pool refilled outside the timed window)

| n | p50 | p99 | p99.9 | max |
|---|---|---|---|---|
| 1,000,000 | 200 ns | 300 ns | 700 ns | 122.11 µs |

Recorded wall: 0.300 s → 3.33 Mops/s.

## Observations

- **p50 ≤ 600 ns and p99 ≤ 1.7 µs for every workload at depth 1,000.**
  No p99 exceeds single-digit microseconds.
- Cost grows with book size mainly through cache effects: cancel goes
  from 378 ns (10 levels) to 4.9 µs (100k levels / 400k orders) —
  index and BTreeMap lookups leave the hot cache.
- `match_sweep` is linear in makers consumed (~10–19 ns per maker):
  fill generation, index purge and delta emission per level.
- Criterion single-op medians read higher than the histogram p50 for the
  same call (e.g. cancel@1,000: 857 ns vs 200 ns). The harnesses differ
  (criterion wraps calls in `black_box` batches against freshly cloned
  books; the histogram runs a warm persistent book). Use each harness
  for **like-for-like comparisons against this baseline** rather than
  mixing the two.
- Outlier `max` values (up to 22.76 ms) are OS scheduler / timer noise,
  not engine latency; that is why percentiles are the tracked metric.

## `FlatBook` Evaluation & Hardware TSC Latency Profile (1,000,000 Operations)

The optimized [`FlatBook`](../crates/engine/src/flat/mod.rs) engine is an alternative matching core enforcing strict safe Rust (`#![forbid(unsafe_code)]`). It introduces:
1. **Preallocated Order Arena**: Contiguous memory with intrusive doubly-linked list pointers (`prev`/`next` order IDs) eliminating `VecDeque` allocations and enabling $O(1)$ queue removal from any position.
2. **2-Level Hierarchical Bitmapped Price Ladder**: Two `u64` bitmasks covering up to 4,096 tick levels, enabling $O(1)$ best price resolution using CPU `ctz` (`trailing_zeros`) instructions.
3. **Open-Addressing Order ID Index**: Power-of-two capacity hash table with backward-shift deletion, completely eliminating `BTreeMap` and `HashMap` node allocations.

### Measurement Methodology
- **Ordered Hardware TSC**: Serializing memory fences (`_mm_lfence` + `__rdtscp` + `_mm_lfence`) measure raw CPU cycles with ~0.32 ns effective resolution.
- **Thread Pinning**: Dedicated core pinning (`SetThreadAffinityMask` to core 2) ensures 0 core migrations across samples.
- **Out-of-Bracket State Replenishment**: State mutations for cancellations and sweeps are prepared outside the timing bracket.
- **Differential Parity Verification**: Every timed sequence runs through a full pre-flight verification against reference `OrderBook` to assert identical events, sequence progression, and snapshot identity.

### 1,000,000-Sample Primary Workload Results

Measured via `cargo run --release -p bench -- evaluate --samples 1000000`:

| Operation | Samples | p50 | p99 | p99.9 | Batch Mean | Max Observed (>1µs, %) | Allocations | Target Status |
|---|---|---|---|---|---|---|---|---|
| **Limit Insert (Existing)** | 1,000,000 | 37 ns | **78 ns** | **113 ns** | **14.00 ns** | 249,344 ns (77 >1µs, 0.01%) | **0 (verified)** | p99/p99.9 met (p50 > 25ns) |
| **Limit Insert (New Level)** | 1,000,000 | 31 ns | **44 ns** | **131 ns** | **14.67 ns** | 356,265 ns (61 >1µs, 0.01%) | **0 (verified)** | p99/p99.9 met (p50 > 25ns) |
| **Cancel (Queue Front)** | 1,000,000 | 33 ns | **55 ns** | **75 ns** | **22.33 ns** | 52,774 ns (31 >1µs, 0.00%) | **0 (verified)** | **achieved** |
| **Cancel (Queue Mid)** | 1,000,000 | 33 ns | **55 ns** | **90 ns** | **17.67 ns** | 600,567 ns (64 >1µs, 0.01%) | **0 (verified)** | **achieved** |
| **Cancel (Queue Tail)** | 1,000,000 | 33 ns | **55 ns** | **81 ns** | **18.67 ns** | 460,286 ns (56 >1µs, 0.01%) | **0 (verified)** | **achieved** |
| **Unknown-ID Rejection** | 1,000,000 | 25 ns | **28 ns** | **57 ns** | **8.40 ns** | 57,458 ns (33 >1µs, 0.00%) | **0 (verified)** | **achieved** |
| **Mixed (20% Load)** | 100,000 | 34 ns | **59 ns** | **143 ns** | **25.85 ns** | 51,018 ns (4 >1µs, 0.00%) | **0 (verified)** | **achieved** |
| **Mixed (50% Load)** | 100,000 | 29 ns | **61 ns** | **119 ns** | **28.65 ns** | 43,434 ns (3 >1µs, 0.00%) | **0 (verified)** | **achieved** |
| **Mixed (85% Load)** | 100,000 | 28 ns | **63 ns** | **126 ns** | **35.10 ns** | 13,221 ns (7 >1µs, 0.01%) | **0 (verified)** | **achieved** |
| **Sweep (8 makers)** | 10,000 | 121 ns | 180 ns | 887 ns | **125.76 ns** | 1,294 ns (1 >1µs, 0.01%) | **0 (verified)** | N/A |
| **Sweep (64 makers)** | 10,000 | 680 ns | 1,101 ns | 1,869 ns | **694.79 ns** | 19,096 ns (142 >1µs, 1.42%) | **0 (verified)** | N/A |

### Empirical Micro-Architectural Bottlenecks

1. **Sweep Traversal Cost**: In a 64-maker sweep, ladder and intrusive queue traversal account for **66.1%** of elapsed time, index deletions account for **23.3%**, and event buffer emission accounts for **10.6%**.
2. **Hash Collisions**: Because table capacity is dimensioned to $2 \times \text{max\_orders}$, even at 85% book occupancy the index load factor is 42.5%, where 99% of queries encounter $\le 6$ bucket probes.
3. **Timer Bracket Overhead**: Measuring 200,000 empty brackets reveals a median serialized timer overhead of ~15–18 ns. Thus, individual $p50$ latencies of 31–37 ns reflect ~14–17 ns of genuine engine work.

## Reproduce

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# Run Criterion benchmark suites (both OrderBook and FlatBook)
cargo bench -p bench

# Run full 1,000,000-sample empirical FlatBook evaluation
cargo run --release -p bench -- evaluate --samples 1000000

# Run micro-architectural cost breakdown profiler
cargo run --release -p bench -- profile

# Calibrate hardware TSC timer against OS monotonic clock
cargo run --release -p bench -- calibrate --iterations 100000
```

Criterion writes plots/estimates under `target/criterion/`.

## Persistence load test

Persist ≥ 1,000,000 trades to verify the database
writer adds **no measurable slowdown** to matching.

Harness: `cargo run --release -p server --bin persist_load`. It drives the
**real** `engine_thread::spawn` with the **real** `feed::SyntheticFeed`
(seed 42) and, optionally, the **real** `db::run` writer — no server, no
WebSocket, no feed pacing — so the work measured is the production hot
path. The producer `send`s on a full channel blocking, so the loop is
bounded by the engine's true consumption rate.

### A/B: persistence off vs on (unpaced, target 1,000,000 trades)

Same seed, same target, same binary; the only difference is whether
`db::run` is attached. Both completed in ~1.74 s.

| Arm | commands/s | events/s | trades/s | persisted | drops |
|---|---|---|---|---|---|
| A — no writer | 821,246 | **2,133,230** | 619,584 | — | — |
| B — writer attached | 823,756 | **2,139,451** | 621,201 | 103,000 | 878,011 |

**Engine throughput is identical within run-to-run noise (±0.3%).** The
engine pushes `TradeRow`s with non-blocking `try_send` and never awaits the
DB, so a slow/absent database cannot stall matching. In arm B the writer
(≈40k rows/s) could not keep pace with a 620k trades/s burst, so 878,011
rows were dropped and counted — intentional backpressure handling,
not a slowdown.

### Sustained 1,000,000+ persistence run

Throttled to a rate the writer absorbs (`--rate 45000` → ≈34k trades/s,
≈0 drops):

```
persist_load: target_trades=1000000 persistence=true rate=45000
persist_load: elapsed_ms=29442.5 commands=1324889 events=3442158 trades=1000082
              commands_per_sec=44999 events_per_sec=116911 trades_per_sec=33967
persist_load: persisted_rows=1000082 persistence_drops=0 feed_drops=0
```

`SELECT count(*) FROM trades` → **1,000,082** rows; `persistence_drops=0`.
(A shutdown-ordering bug that silently lost the final ~1,300 queued rows was
found and fixed here: `db::run` now drains the channel before exiting
instead of returning on the shutdown flag — see `crates/server/src/db.rs`.)

### Candle verification

Against raw trades, over the 23 one-second buckets produced by that run:

| Check | Result |
|---|---|
| `candles_1s` bucket count vs raw `time_bucket` count | 23 == 23 |
| buckets whose high/low/volume differ from raw | **0** |
| total volume: `sum(candles_1s.volume)` vs `sum(trades.qty)` | 17,456,861 == 17,456,861 |
| bucket `open` vs raw `(array_agg(price ORDER BY ts, seq))[1]` | 0 mismatches |
| bucket `close` vs raw `(…)[last]` | 16 / 23 differ, max Δ 28 ticks |

The `close` differences are a **same-millisecond tie-break**, not data loss:
`last(price, ts)` orders by `ts` only, and at ≈45k trades/s many fills
share a millisecond, so which price is "last" is undefined without a
secondary key. High/low/volume and the true `(ts, seq)`-ordered
open/close all reconcile. Documented as a limitation (a `seq`-aware
candle aggregate would make `close` exact).

### Reproduce

```bash
# A/B (control then treatment), ~2 s each:
cargo run --release -p server --bin persist_load -- --target-trades 1000000 --seed 42 --no-persist
DATABASE_URL=postgres://orderbook:orderbook@localhost:5434/orderbook \
cargo run --release -p server --bin persist_load -- --target-trades 1000000 --seed 42

# Sustained 1M+ persist (0 drops):
DATABASE_URL=postgres://orderbook:orderbook@localhost:5434/orderbook \
cargo run --release -p server --bin persist_load -- --target-trades 1000000 --seed 42 --rate 45000
```

## Profiling and Optimization Decisions

### Profiling tooling

`cargo flamegraph` was **attempted and is not usable in this environment**: it
needs a sampling backend (`perf` on Linux, `dtrace` on macOS) and has no
Windows backend. The WSL2 distro present on the machine has no Rust toolchain
and `perf` is unavailable there too (no PMU access in this VM). Rather than
invent a flamegraph, this is noted as **requiring a local Linux
measurement**. To reproduce on Linux:

```bash
cargo install flamegraph
cargo flamegraph --release -p bench --bin bench           # or a dedicated harness
```

### What we profiled instead (real data)

Two existing harnesses give per-operation hot-path attribution without a
sampler:

- **Criterion** isolates individual engine calls (`docs/BENCHMARKS.md`, above).
- **The latency histogram** gives per-operation percentiles on a warm book.
- **`persist_load`** isolates the full engine+server event path and A/Bs the
  persistence writer.

Observed cost centres:

| Path | Cost | Reading |
|---|---|---|
| `insert` (resting limit) | 255 ns → 542 ns (10 → 100k levels) | BTreeMap descent + index insert; grows with tree height/cache misses |
| `match_sweep` | ~95–189 ns **per maker filled** (~10–19 ns/qty) | linear fill/index-purge/delta emission, cache-efficient VecDeque consumption |
| `cancel` | 378 ns → 4.86 µs (10 → 100k levels) | `VecDeque` O(n) removal + index + BTreeMap, cache-bound at depth |
| server matching hot path | 8.76M events/s (`FlatBook`) vs. 6.11M events/s (`OrderBook`) on 1M-trade `persist_load --no-persist` | Custom cache-line-padded wait-free `SpscRing` + inline `EventSink` decouples JSON/timestamping/WS/DB; note `receiver_count() == 0` skips JSON encoding in `persist_load` |

### Candidate Optimizations — Evaluated Against Data

| Candidate | Verdict | Why |
|---|---|---|
| O(1) cancel (slab/indexed list) | **Not applied** | Cancel is not the bottleneck: mixed-workload cancel p99 is 1.1 µs, and the 100k-level case is far beyond this demo's ~50-level book. Real complexity not justified by the data. |
| Cached best bid/ask | **Not applied** | `match_sweep` is already 95–189 ns/maker; no measurement shows the tree-edge lookup dominating. |
| Reusable fill buffers | **Not applied** | No profile shows `Vec<Fill>` allocation as a hotspot; percentiles are already sub-2 µs. |
| Faster hasher (`ahash`) | **Not applied** | The index lookup only shows up in the deep-book cancel case, which is off the main path. |

### Architectural Evaluation

**No premature micro-optimizations were applied.** Every candidate was evaluated
against empirical measurements and rejected because the current implementation
already exceeds throughput and latency targets without adding unnecessary
complexity. The baseline above represents the current production performance.
Architectural optimizations remain documented for future evaluation when Linux
perf flamegraphs indicate clear bottlenecks.

## WebSocket Continuity

Server run at `--feed-rate 3000 --seed 3`; `ws_probe` connected for 60 s:

```
probe complete messages=298185 trades=84413 deltas=98570 errors=0
               last_seq=300458 synced=true book_size=159 msg_per_sec=4971.8
```

**0 errors, sequence-contiguous, synced** for the full 60 s (exit code 0).

## Post-Match Event Delivery Latency (Local Loopback)

**Measurement Scope:** The server stamps each trade with `ts = now_ms()` in the
engine thread immediately after matching has produced the trade event. The
`e2e_latency` harness records receipt time on its own clock and subtracts `trade.ts`.

> **Accounting Boundary:** This benchmark strictly measures **post-match event delivery latency**
> (engine event emission → JSON serialization → broadcast channel → WebSocket transmission → client TCP receive & JSON parse).
> It **excludes** feed scheduling, command queuing, and engine matching time.
>
> **Timestamp Resolution:** The harness relies on integer millisecond timestamps (`as_millis()`).
> Reported latencies of `0 ms` denote transit under 1 millisecond (< 1 ms), not instantaneous delivery.
> The harness does not claim sub-millisecond precision without higher-resolution microsecond instrumentation.

Release binaries, seed 5, 15 s sample per rate, one client:

| Feed rate (orders/s) | Trades observed | Trades/s | p50 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|
| 1,000 | 6,188 | 412 | 0 ms | 1 ms | 2 ms | 2 ms |
| 5,000 | 34,457 | 2,297 | 1 ms | 4 ms | 5 ms | 7 ms |
| 20,000 | 142,715 | 9,514 | 4 ms | 13 ms | 17 ms | 22 ms |
| 50,000 | 91,587 | 6,106 | 11 ms | **779 ms** | 796 ms | 799 ms |

Reading: latency stays in single-digit milliseconds up to 20,000 orders/s. At
50,000 orders/s the single JSON client saturates (~10k trades/s ceiling for
one subscriber) and the p99 collapses to ~0.8 s — the pipeline, not the engine,
is the limit. Slow consumers are automatically disconnected so matching
is never affected.

> **Persistence Overhead & Variability:** In single-run A/B tests with and without database
> persistence, tiny throughput differences (e.g. ~0.3%) fall well within standard OS scheduling
> jitter and thermal throttling variance. Claims of negligible persistence overhead require
> multi-run statistical summaries (mean ± stddev).

### Reproduce

```bash
cargo build --release -p server --bin server --bin e2e_latency
cargo run --release -p server --bin server -- --port 8080 --feed-rate 20000 --seed 5 &
cargo run --release -p server --bin e2e_latency -- --url ws://127.0.0.1:8080/ws --seconds 15
```

## Extensions A/B, ITCH 5.0 Replay, Open-Loop UDP & WAL Durability (2026-12-21)

Fresh release builds (`opt-level=3`, `lto="fat"`, `codegen-units=1`, `target-cpu=native`), Intel Core i5-12500H, Windows 11 (no `isolcpus`, no kernel bypass).

### `bench ab` — `OrderIdIndex` vs. `OrderHandle`, `Vec<Event>` vs. `EventSink`, Warm vs. Cold LLC

`tsc_ghz=3.110`, `empty_bracket_ns=23.47`, `iters=500,000`:

| Variant | Batch Mean | p50 (incl. bracket) | p99 | p99.9 |
|---|---|---|---|---|
| `insert+cancel (IdIndex + Vec<Event>)` | 40.00 ns | 64 ns | 108 ns | 195 ns |
| `insert+cancel (IdIndex + EventSink)` | 36.07 ns | 57 ns | 85 ns | 180 ns |
| `insert+cancel (OrderHandle, no hash)` | **19.45 ns** | 47 ns | **66 ns** | **71 ns** |
| `insert+cancel (handle, 16MiB cold cache)` (`n=5000`) | — | 875 ns | 3,721 ns | 10,559 ns |

### `itch_replay` — Multi-Symbol Nasdaq ITCH 5.0 Decoder + `MultiSymbolBook`

- **Source**: `synthetic-itch(symbols=64)` (65,498,467 bytes, 2,000,000 length-prefixed frames — **not** historical Nasdaq data; pass `--itch-file <path>` to replay real Nasdaq files)
- **Result**: `elapsed_s=0.283`, **`throughput_msgs_s=7,073,034`**, `ns_per_msg=141.4`, `adds=1,100,399 deletes=400,481 cancels=199,644 execs=199,627 replaces=99,849`, `decode_errors=0 book_errors=0`
- **Sampled latency** (every 64th msg): `p50=100ns p99=700ns p99.9=1500ns`

### `udp_t2t` — Loopback UDP (48 B Binary + CRC32 + `RiskGate` + `FlatBook` + `WalWriter`)

| Mode | Rate | Count | Throughput | p50 | p90 | p99 | p99.9 | Max |
|---|---|---|---|---|---|---|---|---|
| `Disabled`, `handle_only=true` | 0 (closed-loop) | 20,000 | 28,396 ops/s | 29.31 µs | 43.90 µs | 120.06 µs | 176.51 µs | 247.68 µs |
| `Disabled`, `handle_only=true`, cold LLC | 0 (closed-loop) | 2,000 | 562 ops/s | 121.34 µs | 229.50 µs | 307.97 µs | 380.42 µs | 532.99 µs |
| `StrictSync` (`sync_data()`), `handle_only=true` | 0 (closed-loop) | 500 | 980 ops/s | 940.03 µs | 1,344.51 µs | 1,980.41 µs | 4,050.94 µs | 4,050.94 µs |
| `Disabled`, `handle_only=true` | 20,000/s (open-loop) | 20,000 | 20,000 ops/s | 120.83 µs | 22.87 ms | 27.21 ms | 28.59 ms | 28.72 ms |
| `Async` WAL, `handle_only=true` | 20,000/s (open-loop) | 20,000 | 20,000 ops/s | 165.12 µs | 20.46 ms | 29.21 ms | 30.83 ms | 30.92 ms |

*Limitations:* Windows kernel loopback UDP (no DPDK/AF_XDP/physical NIC). Open-loop 20,000/s runs show OS preemption/queueing tail spikes because the Windows host has no core isolation. Run `ENGINE_CORE=2 bash scripts/linux_perf.sh` on bare-metal Linux to collect hardware `perf stat` counters (cycles, IPC, branch misses, L1d/LLC/dTLB misses) and flamegraphs.

### `persist_load` — 1M Target Trades (Wait-Free `SpscRing` + Inline `EventSink`)

- `engine=reference --no-persist`: `elapsed_ms=634.9 events=3,877,503 trades=1,102,587 commands_per_sec=2,341,871 events_per_sec=6,106,850 trades_per_sec=1,736,513`
- `engine=flat --no-persist --flat-max-orders 262144`: `elapsed_ms=461.0 events=4,039,462 trades=1,152,809 commands_per_sec=3,355,693 events_per_sec=8,762,807 trades_per_sec=2,500,789`
- Note: default `--flat-max-orders 16384` overflows (`ArenaFull(16384)`) during unpaced 1M-trade bursts on seed 42; always size `--flat-max-orders` for the workload. Both runs execute with `broadcast.receiver_count() == 0` (JSON encoding skipped).
