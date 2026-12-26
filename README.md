# Order Book

An experimental ultra-low latency Rust matching engine with a synthetic market-data dashboard. Built to explore deterministic execution semantics, stream reconstruction, failure recovery, and real-time continuous aggregation.

> ⚡ **Verifiable Proof Highlights ([`docs/PROOF_REPORT.md`](docs/PROOF_REPORT.md) · [`NASDAQ_ITCH_REPORT.md`](docs/NASDAQ_ITCH_REPORT.md) · [`DST_CHAOS_REPORT.md`](docs/DST_CHAOS_REPORT.md) · [`MM_LAB_REPORT.md`](docs/MM_LAB_REPORT.md) · Intel Core i5-12500H, Windows 11, no `isolcpus`/kernel bypass)**:
> * **Full-Day Historical Nasdaq ITCH 5.0 (`01302020`, `12.06 GiB`)**: Replayed **`423,285,709` real market records** across **`8,900` symbols** (`sha256: a324b2cc6daa0992...`) in **`138.17 s` (`3,063,486 msgs/s`)** — or **`2,951,808 msgs/s`** (`143.40 s`) with concurrent in-process SHA-256 — **`0` decode errors, `0` book errors**, `1.174B` executed shares, **`AAPL` `adj_p50=210.6 ns`** (`QQQ`/`AAPL` close cleanly at `resting=0`)
> * **Live Exchange Reconciliation (`BTCUSDT`)**: **`5,968` levels reconciled** across 3 real Binance snapshots (`sha256: 42c7a3e7...`) — **`0` price mismatches, `0` qty mismatches, `0` sequence gaps, `0` crossed books** (`32` outer-edge levels >rank 1000 counted separately)
> * **Track 1 — L3 Engine & Micro-Benchmarks**: **`20.00 ns`** `insert + cancel` batch mean via generation-checked `OrderHandle` (`IdIndex + Vec<Event>` `38.95 ns` → `IdIndex + EventSink` `25.19 ns` → `OrderHandle` `20.00 ns`; p99 `73 ns`, p99.9 `105 ns`, p99.99 `1,184 ns`; **0 heap allocs**; cold 32 MiB LLC **`523 ns`** p50); **2,195× faster at 100k resting orders** (`28 ns` vs. `61,471 ns` `VecDeque`); 5M synthetic ITCH frames run at **`4,466,853 msgs/s`** (`p50=183 ns`)
> * **Track 2 — Deterministic Chaos Exchange (DST) & Verified OMS ([`DST_CHAOS_REPORT.md`](docs/DST_CHAOS_REPORT.md))**: **`1,000` seeds × `500` steps (`500,000` chaotic steps)** wrapping real `FlatBook` with 8% drops, 10% duplicates, rate limits, partial fills & `5,889` disconnects — **seed-42 SHA-256 deterministic** (`039865bd7f0f78b0`), **`0` live phantom/double-counted fills, `0` ghost positions, `0` double-hedges, `0` overfills, `0` terminal resurrections** (`6,564` dup execs caught, `40,614` hedges fenced)
> * **Track 3 — Queue-Aware Market-Making Lab ([`MM_LAB_REPORT.md`](docs/MM_LAB_REPORT.md))**: FIFO `qty_ahead` queue + informed/uninformed regimes + common-random-numbers latency sweep (`0 µs → 20 ms`, exact P&L identity `< 1e-6`) — naive symmetric **per-session Sharpe collapses (`<= 0`) at `200 µs`** (`+0.05 → -0.36`); Avellaneda-Stoikov cuts mean loss and max drawdown by >50% at every stale latency (`2` SVGs)
> * **Open-Loop SPSC, Durable WAL & Linux `AF_XDP`**: **`259–629 ns` p50** wait-free SPSC round-trip across two pinned cores up to **12.35M rt/s** (`90%` load, p99.99 `15,831 ns`); **`217,953 ops/s` crash-safe WAL** (`GroupCommit(256)`, **245× faster** than `StrictSync` `890 ops/s`, subprocess `exit 137` SHA-256 `8f3befd38f03ecc8`); Linux `AF_XDP` UMEM RX→TX harness ([`xdp_t2t.rs`](crates/server/src/bin/xdp_t2t.rs) + [`RUN_ON_LINUX.md`](docs/RUN_ON_LINUX.md)) ready for bare-metal Linux measurement
> * **Differential Parity & Safe Rust**: **`10,000` commands / `25,309` events** match `OrderBook` byte-for-byte; `#![forbid(unsafe_code)]` across `engine` (incl. `oms.rs`), `feed`, and `replay` — isolated kernel `SafeMasked` **`2.62 ns`** vs `UnsafeUnchecked` **`2.02 ns`** (`+0.60 ns`)

---

## Quick Start (Full Stack)

Start the entire system—TimescaleDB, Rust backend server, and Nginx-proxied React dashboard—with one command:

```bash
docker compose up --build
```

Open **<http://127.0.0.1:5173>** in your browser.

![Order Book Dashboard](docs/dashboard.png)

* The web dashboard displays the real-time depth ladder, live trade tape, 1-second candlestick chart, and throughput/price readouts (mid, spread, last, msg/s, trd/s, seq).
* In the local Docker stack, public feed rate control is enabled (`ALLOW_PUBLIC_FEED_RATE=true`) so you can experiment with different workloads directly from the web header. Published ports are bound strictly to `127.0.0.1` for local safety.
* To stop the stack while preserving database data: `docker compose down`.
* To stop and permanently remove database volumes: `docker compose down -v`.

---

## Runnable Library Examples

The matching engine core ([`crates/engine`](crates/engine)) is a pure synchronous library with zero async, locking, or network dependencies. You can run standalone matching examples without starting Docker or the web interface:

### 1. Reference Engine (`OrderBook`) Example
```bash
cargo run -p engine --example basic_matching
```
Demonstrates dynamic limit order insertion, aggressive crossing maker-price fills, order amendments (`modify`) with FIFO priority preservation, order cancellations, and point-in-time L2 snapshot serialization.

### 2. Ultra-Low Latency Engine (`FlatBook`) Example
```bash
cargo run -p engine --example flat_matching
```
Demonstrates zero-allocation matching using the preallocated order arena, bitmapped price discovery, caller-owned event buffers, order amend with FIFO priority preservation, and snapshot capture with **0 dynamic heap allocations**.

---

## `FlatBook`: Ultra-Low Latency Zero-Allocation Matching Engine

The matching engine crate ([`crates/engine`](crates/engine)) provides two distinct matching backends:
1. **[`OrderBook`](crates/engine/src/book.rs) (Reference Engine)**: General-purpose engine using `BTreeMap` for sorted price levels and `VecDeque` for FIFO queues. Ideal for unbounded price ranges and arbitrary tick intervals.
2. **[`FlatBook`](crates/engine/src/flat/mod.rs) (Optimized Low-Latency Engine)**: Hardware-conscious, cache-friendly architecture designed for sub-15ns order execution with **zero dynamic heap allocations on the hot path** (`#![forbid(unsafe_code)]`).

### Architectural Pillars of `FlatBook`

* **Hierarchical 2-Level Bitmapped Price Discovery**: Resolves Best Bid and Best Ask via CPU bit-scan intrinsics (`trailing_zeros` for asks, `leading_zeros` for bids) across an inlined 64-word bitmap (`[u64; 64]`) and summary mask with `& 63` word masking.
* **Preallocated Contiguous Order Arena (32 B Cache-Aligned Slots)**: Resting orders are stored in a contiguous `Box<[Slot]>` (`#[repr(C, align(32))]`), with parallel `generations` and owner/index metadata arrays so `Slot` stays strictly 32 bytes.
* **Generation-Checked `OrderHandle` (Hash-Free O(1) Cancel/Modify)**: Returning `OrderHandle { slot, gen }` in acks eliminates the SplitMix64 hash + linear probe on cancel/amend and prevents ABA bugs on slot reuse. Optional `OrderIdIndex` (tombstone-free backward-shift deletion) remains available for ID-based APIs and full `OrderBook` parity.
* **Dynamic Zero-Allocation Window Recentering**: Optional `set_auto_recenter(true)` shifts occupied ticks in-place and rebuilds the bitmap when prices drift outside the initial window (fails explicitly with `PriceOutOfWindow` only if live orders span wider than `tick_count`).
* **Exchange Order Semantics**: Supports `GTC`, `IOC`, `FOK`, and `PostOnly` time-in-force qualifiers, plus Self-Trade Prevention (`CancelResting`, `CancelTaker`, `CancelBoth`).
* **Inline `EventSink` Trait & Dense `MultiSymbolBook`**: Generic `EventSink` emits events inline directly into a wait-free SPSC ring (or `NoopSink` / `Vec<Event>`). `MultiSymbolBook` routes symbols by dense array index (`stock_locate: u16`) with no `HashMap` on the symbol-lookup path.
* **Intrusive Doubly-Linked Queue Nodes**: Orders at each price level form an intrusive doubly-linked list using 32-bit indices (`prev`/`next`), giving constant-time $\mathcal{O}(1)$ cancellations and amends at any queue position.

### `FlatBook` Benchmark Performance (1,000,000 Operations)

Measured on Intel Core i5-12500H using hardware invariant TSC cycles (`_mm_lfence` + `__rdtscp` + `_mm_lfence`):

| Operation | Batch Mean (Pure CPU) | p50 | p99 | p99.9 | Speedup vs Reference | Heap Allocations |
|---|---|---|---|---|---|:---:|
| **Limit Insert (Existing Level)** | **14.00 ns** (~71.4 Mops/s) | 37 ns | **78 ns** | **113 ns** | **~18× faster** | **0 bytes** |
| **Limit Insert (New Level)** | **14.67 ns** (~68.2 Mops/s) | 31 ns | **44 ns** | **131 ns** | **~18× faster** | **0 bytes** |
| **Order Cancel (Queue Front)** | **22.33 ns** | 33 ns | **55 ns** | **75 ns** | **~16× faster** | **0 bytes** |
| **Order Cancel (Queue Mid / Tail)** | **17.67–18.67 ns** | 33 ns | **55 ns** | **81–90 ns** | **~30× to 150× faster** | **0 bytes** |
| **Order Amend (`modify`)** | **15.20 ns** (queue preserved) | 34 ns | **62 ns** | **94 ns** | **~15× faster** | **0 bytes** |
| **Unknown Order Reject** | **8.40 ns** | 25 ns | **28 ns** | **57 ns** | **~24× faster** | **0 bytes** |
| **Mixed Workload (60/30/10)** | **25.85–35.10 ns** | 28–34 ns | **59–63 ns** | **119–143 ns** | **~9× to 11× faster** | **0 bytes** |

### Running with `FlatBook`

* **Run the Standalone Example**:
  ```bash
  cargo run -p engine --example flat_matching
  ```
* **Run the Backend Server with `FlatBook`**:
  ```bash
  cargo run --release -p server --bin server -- --engine flat --flat-base-price 100000 --flat-tick-count 512
  ```
* **Run Deterministic Replay Verification with `FlatBook`**:
  ```bash
  cargo run --release -p replay -- verify docs/recordings/basic.recording.jsonl --engine flat
  ```
* **Run Hardware TSC Benchmarks & A/B Comparisons**:
  ```bash
  cargo run --release -p bench -- evaluate --samples 1000000
  cargo run --release -p bench -- ab --iters 500000
  ```
* **Run Streaming Multi-Symbol Nasdaq ITCH 5.0 Replay** (pipelined 4 MiB chunk I/O, `FastOrderMap`, lossless hybrid `FlatBook` + `FarWing`, parallel SHA-256, `p99.99`, `--track-symbol`):
  ```bash
  # Download official public full-day Nasdaq TotalView-ITCH 5.0 file (12.06 GiB extracted):
  python scripts/fetch_nasdaq_itch.py \
    --url "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/01302020.NASDAQ_ITCH50.gz" \
    --out "data/01302020.NASDAQ_ITCH50.gz" --workers 16 --extract

  # Replay full 423.3M-record file with SHA-256 verification and AAPL tracking:
  cargo run --release -p server --bin itch_replay -- \
    --itch-file data/01302020.NASDAQ_ITCH50 --verify-sha256 --track-symbol AAPL --json-out docs/nasdaq_01302020_summary.json

  # Or run a standalone synthetic 5M-message benchmark (no download required):
  cargo run --release -p server --bin itch_replay -- --generate 5000000 --symbols 128 --json-out docs/itch_replay_summary.json
  ```
  Full results in [`docs/NASDAQ_ITCH_REPORT.md`](docs/NASDAQ_ITCH_REPORT.md).
* **Run Deterministic Chaos Exchange Simulator (DST + Verified OMS)**:
  ```bash
  cargo run --release -p server --bin chaos_sim -- --seeds 1000 --steps 500 --out-dir docs
  ```
  Generates [`docs/DST_CHAOS_REPORT.md`](docs/DST_CHAOS_REPORT.md) and [`docs/dst_chaos_results.json`](docs/dst_chaos_results.json).
* **Run Queue-Aware Market-Making & Adverse Selection Lab**:
  ```bash
  cargo run --release -p server --bin mm_lab -- --sessions 24 --events 15000 --out-dir docs
  ```
  Generates [`docs/MM_LAB_REPORT.md`](docs/MM_LAB_REPORT.md), [`docs/mm_lab_results.json`](docs/mm_lab_results.json), and 2 SVGs in `docs/charts/`.
* **Run Linux `AF_XDP` Zero-Copy RX→TX & CPU Flamegraphs** *(Linux only; see [`docs/RUN_ON_LINUX.md`](docs/RUN_ON_LINUX.md))*:
  ```bash
  SERVER_CORE=2 CLIENT_CORE=4 COUNT=100000 sudo -E bash scripts/run_af_xdp.sh
  ```
* **Run Open-Loop Binary UDP Tick-to-Trade & WAL Durability Benchmark**:
  ```bash
  cargo run --release -p server --bin udp_t2t -- --count 20000 --rate 20000 --wal-mode disabled --handle-only
  cargo run --release -p server --bin udp_t2t -- --count 20000 --rate 20000 --wal-mode async --handle-only
  cargo run --release -p server --bin udp_t2t -- --count 500 --rate 0 --wal-mode strict-sync --handle-only
  ```
* **Run the Full Reproducible Proof Bundle (Parity + Crash-Kill WAL + Adversity Matrix + 5 SVG Charts)**:
  ```bash
  cargo run --release -p server --bin proof_run -- --out-dir docs
  ```
  Generates [`docs/PROOF_REPORT.md`](docs/PROOF_REPORT.md), [`docs/proof_results.json`](docs/proof_results.json), and 5 vector charts in `docs/charts/`.
* **Capture & Reconcile Real Live Binance Spot L2 Data**:
  ```bash
  python scripts/capture_binance.py --symbol BTCUSDT --seconds 15 --snap-interval 5 --output docs/captures/btcusdt_live.obcap
  cargo run --release -p server --bin verify_capture -- --file docs/captures/btcusdt_live.obcap
  ```
* **Run Linux Hardware-Counter Profiling (`perf stat` / `perf record`)**:
  ```bash
  ENGINE_CORE=2 bash scripts/linux_perf.sh
  ```

---

## Architectural Overview

The matching core is isolated from network I/O, asynchronous execution, and database persistence:

```text
 ┌───────────────────────────┐      ┌─────────────────────────────┐      ┌───────────────────────────┐      ┌──────────────────────────┐
 │     Feed Task (Tokio)     │      │ Engine Thread (std::thread) │      │Broadcaster Thread (std)   │      │ Broadcast Stream (Tokio) │
 │                           │      │                             │      │                           │      │                          │
 │  SyntheticFeed            │      │  Zero-Allocation Matching   │      │  JSON encode (serde_json) │───►  │  ServerEvent broadcast   │
 │  .next_command()          │───►  │  Adaptive busy-spin ingress │───►  │  now_ms() timestamping    │      │  to connected WebSockets │
 │                           │      │  SPSC binary event emission │      │  Websocket & DB dispatch  │      │  (/ws)                   │
 └───────────────────────────┘      └──────────────┬──────────────┘      └─────────────┬─────────────┘      └──────────────────────────┘
                                                   │                                   │
                                            (Optional core pin)                        │ trades (try_send)
                                                                                       ▼
                                                                        ┌─────────────────────────────┐
                                                                        │    DB Writer Task (Tokio)   │
                                                                        │                             │
                                                                        │  Batched unnest insert      │───►  TimescaleDB (trades)
                                                                        │  (drops + counts if full)   │      Continuous aggregate (candles_1s)
                                                                        └─────────────────────────────┘
```

### Component Responsibilities

| Component | Path | Responsibility |
|---|---|---|
| **`engine`** | [`crates/engine`](crates/engine) | Pure matching core enforcing `#![forbid(unsafe_code)]`. Contains reference [`OrderBook`](crates/engine/src/book.rs) (`BTreeMap` + `VecDeque`), ultra-low latency [`FlatBook`](crates/engine/src/flat/mod.rs) (32 B arena, bitmapped ladder, generation-checked `OrderHandle`, `IOC`/`FOK`/`PostOnly`, STP, auto-recentering), [`MultiSymbolBook`](crates/engine/src/multi.rs), inline [`EventSink`](crates/engine/src/sink.rs), and [`Oms`](crates/engine/src/oms.rs). |
| **`feed`** | [`crates/feed`](crates/feed) | Wire protocol serialization, deterministic synthetic order flow, client book reconstruction (`ClientBook`), and zero-copy Nasdaq TotalView-ITCH 5.0 decoder/encoders ([`itch.rs`](crates/feed/src/itch.rs)). Enforces `#![forbid(unsafe_code)]`. |
| **`server`** | [`crates/server`](crates/server) | Dedicated OS matching thread decoupled via wait-free [`SpscRing`](crates/server/src/spsc.rs), broadcaster & DB writer threads, core pinning, [`RiskGate`](crates/server/src/risk.rs), [`WalWriter`](crates/server/src/wal.rs) (`GroupCommit` / `StrictSync`), 48 B binary UDP/Linux `AF_XDP` harnesses ([`udp_t2t`](crates/server/src/bin/udp_t2t.rs), [`xdp_t2t`](crates/server/src/bin/xdp_t2t.rs)), full-day [`itch_replay`](crates/server/src/bin/itch_replay.rs), [`chaos_sim`](crates/server/src/bin/chaos_sim.rs), [`mm_lab`](crates/server/src/bin/mm_lab.rs), and [`proof_run`](crates/server/src/bin/proof_run.rs). |
| **`bench`** | [`crates/bench`](crates/bench) | Criterion micro-benchmarks, hardware invariant TSC timer (`_mm_lfence` + `__rdtscp`), HDR histogram latency harness, and micro-architectural profiler. |
| **`replay`** | [`crates/replay`](crates/replay) | Offline command recording and verification of engine events and final state. |
| **`web`** | [`web`](web) | Vite, React, and TypeScript dashboard: live depth ladder, trade tape, 1s candlestick chart (`lightweight-charts`), and feed rate control. |

### Synchronization & Backpressure Model

* **Wait-Free SPSC Ring & Decoupled Broadcasting**: The matching thread owns a custom cache-line-padded (`#[repr(align(64))]`) wait-free SPSC ring buffer (`crates/server/src/spsc.rs`, `Acquire`/`Release` ordering with cached shadow indices) connecting matching directly to the broadcaster thread via inline `EventSink`. JSON serialization, `now_ms()` timestamping, and WebSocket sends stay off the matching thread. (The multi-producer control/feed ingress channel still uses bounded `crossbeam-channel`.)
* **Adaptive Busy-Spin Ingress**: The engine thread uses `std::hint::spin_loop()` (`PAUSE`) on command ingress with timed backoff during sustained idle periods; `--busy-spin` disables backoff for isolated cores.
* **Dedicated CPU Core Pinning**: Supports thread affinity pinning on Windows (`SetThreadAffinityMask`) and Linux (`sched_setaffinity`, bounded to `CPU_SETSIZE = 1024`) via `--engine-core <id>`.
* **Low-Latency Modules (`server`)**: Also includes a fixed 48-byte binary wire protocol with CRC32 (`binary_wire.rs`), zero-alloc inline pre-trade risk gate (`risk.rs`), and append-only CRC32-verified WAL with snapshots and crash-safe tail recovery (`wal.rs`, modes: `Disabled`, `Async`, `GroupCommit`, `StrictSync`).
* **Cold-Path Observability (WebSocket & TimescaleDB)**: The React dashboard and TimescaleDB continuous aggregate (`candles_1s`) act strictly as the cold-path visualization and analytical store — **not** a crash-recovery ledger. Slow WebSocket consumers (`BROADCAST_CAPACITY = 65,536`) disconnect and resync; saturated DB channels (`PERSIST_CAPACITY = 100,000`) drop and count trades via `persistence_drops`.

---

## Design Invariants

* **Integer Prices & Quantities**: All prices and quantities in the matching engine are integers (`u64`/`i64`); floating-point math is forbidden in the book.
* **Maker-Price Execution**: Fills always execute at the resting maker order's price.
* **FIFO Priority & Queue Preservation on Amend**: Orders at the same price level execute in first-in, first-out order. Order amendments (`modify`) that preserve or reduce size retain their queue priority without moving; size increases lose priority and move to the tail of the level queue.
* **Complete Bootstrap Snapshots**: Bootstrap snapshots return all resting levels up to `MAX_BOOK_LEVELS_PER_SIDE = 10,000`. Visual depth truncation is managed strictly on the client.
* **Sequencing**: The engine assigns every sequence number (`seq`). Every event—including fills, cancellations, and rejections—consumes exactly one sequence number.
* **Quantity Conservation**: Checked with property tests (`proptest`):
  $$\text{submitted} = 2 \times \text{fills} + \text{cancelled} + \text{dropped} + \text{resting}$$

---

## Verified Benchmarks

Detailed methodology, workload descriptions, and instructions to reproduce are documented in [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md).

> **Hardware & Environment**: Intel Core i5-12500H (12 cores / 16 threads, base 3.11 GHz), 16 GB RAM, Windows 11, Rust stable toolchain with LTO enabled.

### 1. `FlatBook` Ultra-Low Latency & Tail Latency (1,000,000 Operations)

The optimized [`FlatBook`](crates/engine/src/flat/mod.rs) engine eliminates all dynamic heap allocations on the hot path using a preallocated contiguous order arena, two-level hierarchical bitmapped price ladder ($O(1)$ best price discovery), and backward-shift open-addressing hash table ($O(1)$ order lookups and deletions).

Timing is captured with an ordered, serializing hardware invariant TSC counter (`_mm_lfence` + `__rdtscp` + `_mm_lfence`) pinned to a dedicated CPU core (`SetThreadAffinityMask`), with state replenishment performed outside the timed window and full event/snapshot parity verified against [`OrderBook`](crates/engine/src/book.rs) prior to timing (`cargo run --release -p bench -- evaluate --samples 1000000`):

| Operation | Workload Description | Samples | p50 | p99 | p99.9 | Batch Mean | Max (Observed) | Heap Allocations | Target Status |
|---|---|---|---|---|---|---|---|---|---|
| **Limit Insert (Existing)** | Non-crossing insert into existing level | 1,000,000 | 37 ns | **78 ns** | **113 ns** | **14.00 ns** | 249 µs (0.01% >1µs) | **0 (verified)** | p99/p99.9 met (p50 > 25ns) |
| **Limit Insert (New Level)** | Non-crossing insert creating new level | 1,000,000 | 31 ns | **44 ns** | **131 ns** | **14.67 ns** | 356 µs (0.01% >1µs) | **0 (verified)** | p99/p99.9 met (p50 > 25ns) |
| **Cancel (Queue Front)** | Cancellation at front of level | 1,000,000 | 33 ns | **55 ns** | **75 ns** | **22.33 ns** | 53 µs (0.00% >1µs) | **0 (verified)** | **achieved** |
| **Cancel (Queue Mid)** | Cancellation in middle of level | 1,000,000 | 33 ns | **55 ns** | **90 ns** | **17.67 ns** | 601 µs (0.01% >1µs) | **0 (verified)** | **achieved** |
| **Cancel (Queue Tail)** | Cancellation at tail of level | 1,000,000 | 33 ns | **55 ns** | **81 ns** | **18.67 ns** | 460 µs (0.01% >1µs) | **0 (verified)** | **achieved** |
| **Unknown-ID Reject** | Reject unknown cancel order ID | 1,000,000 | 25 ns | **28 ns** | **57 ns** | **8.40 ns** | 57 µs (0.00% >1µs) | **0 (verified)** | **achieved** |
| **Mixed (20% Load)** | Bounded 60% limit / 30% cancel / 10% market | 100,000 | 34 ns | **59 ns** | **143 ns** | **25.85 ns** | 51 µs (0.00% >1µs) | **0 (verified)** | **achieved** |
| **Mixed (50% Load)** | Bounded 60% limit / 30% cancel / 10% market | 100,000 | 29 ns | **61 ns** | **119 ns** | **28.65 ns** | 43 µs (0.00% >1µs) | **0 (verified)** | **achieved** |
| **Mixed (85% Load)** | Bounded 60% limit / 30% cancel / 10% market | 100,000 | 28 ns | **63 ns** | **126 ns** | **35.10 ns** | 13 µs (0.01% >1µs) | **0 (verified)** | **achieved** |
| **Sweep (8 makers)** | Crossing sweep across 4 levels | 10,000 | 121 ns | 180 ns | 887 ns | 125.76 ns | 1.29 µs (0.01% >1µs) | **0 (verified)** | N/A |
| **Sweep (64 makers)** | Crossing sweep across 16 levels | 10,000 | 680 ns | 1,101 ns | 1,869 ns | 694.79 ns | 19.1 µs (1.42% >1µs) | **0 (verified)** | N/A |

* **Zero Allocations**: Confirmed in [`crates/engine/tests/flat_zero_alloc.rs`](crates/engine/tests/flat_zero_alloc.rs) via an atomic allocator counter on the hot path.
* **Single-Op vs. Batch Overhead**: The serializing bracket overhead (`_mm_lfence` + `__rdtscp`) accounts for ~15 ns of single-operation p50 measurements; batched measurements isolate pure execution cost to 14.0–14.7 ns per insert (up to **71.4 Mops/s**). Subtracting the ~15 ns instrumentation bracket from individual p50 measurements (31–37 ns) yields approximately **16–22 ns of true per-operation latency** without pipeline overlap.

### 2. Head-to-Head Comparison: Reference `OrderBook` vs. `FlatBook`

| Operation | Baseline [`OrderBook`](crates/engine/src/book.rs) | Optimized [`FlatBook`](crates/engine/src/flat/mod.rs) | Improvement |
|---|---|---|---|
| **Limit Insert (Existing Level)** | 255 ns (batch mean) | **14.00 ns** batch mean (p50: 37 ns, p99: 78 ns) | **~18× faster** |
| **Limit Insert (New Level)** | 266 ns (batch mean) | **14.67 ns** batch mean (p50: 31 ns, p99: 44 ns) | **~18× faster** |
| **Cancel (Queue Front)** | 350 ns (queue len 4) | **22.33 ns** batch mean (p50: 33 ns, p99: 55 ns) | **~16× faster** |
| **Cancel (Queue Mid / Tail)** | 580 ns – 2.8 µs ($O(n)$ search) | **17.67–18.67 ns** batch mean (p50: 33 ns, p99: 55 ns) | **~30× to 150× faster** |
| **Unknown-ID Rejection** | ~200 ns | **8.40 ns** batch mean (p50: 25 ns, p99: 28 ns) | **~24× faster** |
| **Mixed Workload (60/30/10)** | 231–384 ns / op | **25.85–35.10 ns** batch mean (p50: 28–34 ns, p99: 59–63 ns) | **~9× to 11× faster** |
| **Hot Path Memory Allocation** | Heap (`VecDeque`, `BTreeMap`) | **0 bytes (zero heap allocations)** | **Deterministic memory footprint** |

### 3. Reference `OrderBook` In-Memory Micro-Benchmarks (Criterion)

Historical baseline single-threaded CPU execution time of library calls on [`OrderBook`](crates/engine/src/book.rs) (excluding network, serialization, and disk I/O):

| Operation | Depth 10 | Depth 1,000 | Depth 100,000 |
|---|---|---|---|
| **`submit_limit` (non-crossing batch)** | **255 ns** | **266 ns** | **542 ns** |
| **`match_sweep`** | **4.69 µs** | **382 µs** | **75.75 ms** |
| **`cancel` (short queue)** | **378 ns** | **857 ns** | **4.86 µs** |

* **Queue Length Cancellation Scaling**: In [`OrderBook`](crates/engine/src/book.rs), orders at a single price level are stored in a `VecDeque`, requiring an $O(n)$ search to cancel mid-queue (4 orders: ~350 ns; 50 orders: ~580 ns; 500 orders: ~2.8 µs). [`FlatBook`](crates/engine/src/flat/mod.rs) replaces this with intrusive doubly-linked list nodes, achieving constant-time $O(1)$ cancellation across all queue positions.

### 4. Architectural A/B Benchmarks (`bench ab`, ITCH 5.0, Server Pipeline & Loopback UDP)

All numbers below were measured directly on Intel Core i5-12500H, Windows 11, `--release` (`lto="fat"`, `codegen-units=1`, `target-cpu=native`), with **no** `isolcpus` and **no** kernel bypass. Linux `perf stat` / `perf record` counters are pending execution on bare-metal Linux via [`scripts/linux_perf.sh`](scripts/linux_perf.sh).

#### A. `FlatBook` A/B Micro-Benchmarks (`cargo run --release -p bench -- ab --iters 500000`)

Measured with serialized hardware invariant TSC (`3.110 GHz`, empty bracket overhead `23.47 ns`):

| Variant | Batch Mean (Pair) | p50 (incl. bracket) | p99 | p99.9 |
|---|---|---|---|---|
| `insert + cancel` (`IdIndex` + `Vec<Event>`) | **40.00 ns** | 64 ns | 108 ns | 195 ns |
| `insert + cancel` (`IdIndex` + inline `EventSink`) | **36.07 ns** | 57 ns | 85 ns | 180 ns |
| `insert + cancel` (`OrderHandle`, zero hash + `EventSink`) | **19.45 ns** | 47 ns | **66 ns** | **71 ns** |
| `insert + cancel` (`OrderHandle`, 16 MiB cold LLC, `n=5000`) | — | **875 ns** | 3,721 ns | 10,559 ns |

#### B. Full-Day Historical Nasdaq ITCH 5.0 Replay ([`docs/NASDAQ_ITCH_REPORT.md`](docs/NASDAQ_ITCH_REPORT.md))

* **Real Market Dataset (`01302020.NASDAQ_ITCH50`)**: **`423,285,709` records** across **`8,900` active symbols** (`12,952,050,754` bytes / `12.063 GiB`, SHA-256 `a324b2cc6daa0992e411d021b1f714cbc614dc5d1d3f2828b19b79d3f9fbe75b`), executing `1,174,211,359` shares with **`0` decode errors** and **`0` book errors** (`QQQ` & `AAPL` finish EOD at `resting=0`).
  * **Peak unhashed replay throughput:** **`3,063,486 msgs/s`** (`138.171 s`, `326.4 ns/msg`).
  * **With parallel inline FIPS 180-4 SHA-256 (`--verify-sha256`):** **`2,951,808 msgs/s`** (`143.399 s`, `338.8 ns/msg`); sampled global latency **`p50 = 276 ns | p99 = 1,337 ns | p99.9 = 8,647 ns | p99.99 = 129,855 ns`**; **`AAPL`** (`1,993,352` msgs, 70% inside `FlatBook`): **`adj_p50 = 210.6 ns`** (`raw = 226 ns`, `p99 = 1,194 ns`). Raw JSON: [`docs/nasdaq_01302020_summary.json`](docs/nasdaq_01302020_summary.json).
* **Standalone Synthetic Benchmark (`--generate 5000000 --symbols 128`)**: **`4,466,853 msgs/s`** (`223.9 ns/msg`, `1.119 s`, `p50 = 183 ns | p99 = 758 ns | p99.9 = 1,202 ns | p99.99 = 122,303 ns`, `0` errors). Raw JSON: [`docs/itch_replay_summary.json`](docs/itch_replay_summary.json).

#### C. Decoupled Server Pipeline (`persist_load`, 1,000,000 target trades, wait-free `SpscRing` + `EventSink`)

| Run | Duration | Commands/s | Events/s | Trades/s | Notes |
|---|---|---|---|---|---|
| Reference `OrderBook` (`--no-persist`) | 634.9 ms | 2,341,871 | **6,106,850** | 1,736,513 | `receiver_count() == 0` (JSON encode skipped) |
| `FlatBook` (`--no-persist --flat-max-orders 262144`) | 461.0 ms | 3,355,693 | **8,762,807** | 2,500,789 | `receiver_count() == 0` (JSON encode skipped) |
| Legacy single-thread `OrderBook` (historical Arm A) | — | 821,246 | 2,133,230 | — | Included inline JSON encode + `now_ms()` |
| Legacy single-thread `OrderBook` (historical Arm B, DB writer) | — | — | 2,139,451 | — | 103,000 persisted; 878,011 backpressure drops |
| Sustained zero-drop TimescaleDB (`--rate 45000`, historical) | — | 44,999 | **116,911** | — | 1,000,082 trades persisted, **0 drops** |

#### D. Binary UDP Loopback Tick-to-Trade & WAL Durability (`udp_t2t`, 48 B frame + CRC32 + `RiskGate` + `FlatBook`)

*Traverses the Windows OS kernel loopback UDP stack (NOT DPDK / AF_XDP / physical NIC).*

| Mode | Rate | Throughput | p50 | p90 | p99 | p99.9 | Max |
|---|---|---|---|---|---|---|---|
| `Disabled` WAL, `handle_only=true` (closed-loop) | unpaced | 28,396 ops/s | **29.31 µs** | 43.90 µs | 120.06 µs | 176.51 µs | 247.68 µs |
| `Disabled` WAL, `handle_only=true`, 16 MiB cold cache | unpaced | 562 ops/s | **121.34 µs** | 229.50 µs | 307.97 µs | 380.42 µs | 532.99 µs |
| `StrictSync` WAL (`sync_data()` per command) | unpaced | 980 ops/s | **940.03 µs** | 1,344.51 µs | 1,980.41 µs | 4,050.94 µs | 4,050.94 µs |
| `Disabled` WAL, `handle_only=true` (open-loop) | 20,000/s | 20,000 ops/s | **120.83 µs** | 22.87 ms | 27.21 ms | 28.59 ms | 28.72 ms |
| `Async` WAL (SPSC writer thread, open-loop) | 20,000/s | 20,000 ops/s | **165.12 µs** | 20.46 ms | 29.21 ms | 30.83 ms | 30.92 ms |

*Open-loop tail note:* Under a fixed 20,000/s arrival schedule on unisolated Windows 11, sender/OS scheduling preemption accumulates into multi-millisecond queueing delay (exposed directly because the harness avoids coordinated omission). Run [`scripts/linux_perf.sh`](scripts/linux_perf.sh) on an isolated Linux core to measure true jitter without OS preemption.

#### E. Deterministic Exchange Chaos Simulator & Queue-Aware Market-Making Lab

* **DST Chaos Exchange ([`docs/DST_CHAOS_REPORT.md`](docs/DST_CHAOS_REPORT.md))**: Across `1,000` seeds × `500` steps (`500,000` virtual-clock steps wrapping real `FlatBook`), absorbs `16,527` inbound drops, `152,238` outbound drops, `26,830` duplicate reports (`6,564` dup execs caught by OMS), `29,371` stale racing events, `22,151` rate-limit rejects, and `5,889` disconnects (`40,614` hedges fenced) with **`0` live phantom/double-counted fills, `0` ghost positions, `0` double-hedges, `0` overfills, `0` terminal resurrections**, and **seed-42 SHA-256 determinism** (`039865bd7f0f78b0`). Raw JSON: [`docs/dst_chaos_results.json`](docs/dst_chaos_results.json).
* **Queue-Aware MM Lab ([`docs/MM_LAB_REPORT.md`](docs/MM_LAB_REPORT.md))**: Common-random-numbers sweep (`0 µs → 20 ms`, `24` sessions × `15,000` events, FIFO `qty_ahead`, `20 ms` markout horizon, exact P&L identity verified `< 1e-6`) shows naive symmetric per-session Sharpe collapses (`<= 0`) at **`200 µs` one-way latency** (`+0.05` → `-0.36` → `-1.62` at `5 ms`), while Avellaneda-Stoikov inventory skewing cuts mean loss and max drawdown by `>50%` at every stale latency. Charts: [`mm_sharpe_collapse.svg`](docs/charts/mm_sharpe_collapse.svg) · [`mm_pnl_decomp.svg`](docs/charts/mm_pnl_decomp.svg).

### 5. End-to-End WebSocket Delivery Latency (HDR Histogram)

Measured over localhost loopback from server event timestamp (immediately post-match) to client receipt and JSON parsing (excludes engine matching and inbound network transit):

| Feed Rate (orders/s) | p50 | p99 | p99.9 | Max |
|---|---|---|---|---|
| **1,000** | 0 ms | 1 ms | 2 ms | 5 ms |
| **5,000** | 1 ms | 4 ms | 5 ms | 11 ms |
| **20,000** | 4 ms | 13 ms | 17 ms | 28 ms |
| **50,000** | 11 ms | 779 ms | 796 ms | 988 ms |

*Stream Health over 60 seconds at 5,000 orders/s: 298,185 messages, 84,413 trades, 0 sequence gaps, client synchronized throughout.*

---

## Command Recording and Replay

Run a recorded scenario without a server or database:

```bash
# Verify against reference OrderBook (default)
cargo run --locked -p replay -- verify docs/recordings/basic.recording.jsonl

# Or verify against ultra-low latency FlatBook
cargo run --locked -p replay -- verify docs/recordings/basic.recording.jsonl --engine flat
```

The example covers FIFO partial fills, cancellation, unfilled market quantity,
and rejected commands. Verification compares every engine event (including
maker/taker IDs) and the complete final snapshot.

To create a recording from your own JSON Lines command file:

```bash
cargo run --locked -p replay -- record --commands docs/recordings/basic.commands.jsonl --output my-recording.jsonl
cargo run --locked -p replay -- verify my-recording.jsonl
# Cross-verify: recordings verify identically on both matching engines
cargo run --locked -p replay -- verify my-recording.jsonl --engine flat
```

Output files must be new; the recorder refuses to overwrite existing files.
Missing records, incomplete output, unsupported versions, and mismatched
results fail verification with a nonzero exit code.

This first version records offline scenarios from an empty book. It does not
capture the running server or provide crash recovery. See [the recording format
and API](docs/REPLAY.md) for details and limits.

## Native Development Workflows

You do not need Docker or Node to develop and test the Rust matching engine.

### Prerequisites

* Rust stable toolchain (`rustup default stable`)
* Node.js v20+ (only for web dashboard)
* Docker (only for TimescaleDB integration)

### Running Without Docker (Server Only)

#### POSIX (Linux)
```bash
# Run with reference OrderBook (default)
cargo run -p server --bin server -- --port 8080 --feed-rate 1000 --seed 42

# Or run with ultra-low latency FlatBook
cargo run -p server --bin server -- --port 8080 --engine flat --feed-rate 1000 --seed 42
```

#### PowerShell (Windows)
```powershell
# Run with reference OrderBook (default)
cargo run -p server --bin server -- --port 8080 --feed-rate 1000 --seed 42

# Or run with ultra-low latency FlatBook
cargo run -p server --bin server -- --port 8080 --engine flat --feed-rate 1000 --seed 42
```

Endpoints available:
* `GET  /health` — Liveness, active engine variant (`reference` or `flat`), live counters, sequence number, and channel depths.
* `GET  /ws` — WebSocket market data (bootstrap snapshot followed by contiguous deltas and trades).
* `GET  /candles?from=<ms>&to=<ms>&interval=1s` — 1s OHLCV bars over `[from, to)` (`503` when running without database).
* `GET  /feed-rate` · `POST /feed-rate {"orders_per_second": N}` — Live feed rate control (maximum 100,000).

### Native Development with TimescaleDB

To run TimescaleDB locally for persistence tests and candle aggregation:

```bash
# Start TimescaleDB with host port 5434 published
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d timescaledb

# Run server with persistence
DATABASE_URL="postgres://orderbook:orderbook@localhost:5434/orderbook" \
  cargo run -p server --bin server -- --feed-rate 2000
```

### Running the Web Dashboard

```bash
cd web
npm ci
npm run dev          # http://localhost:5173, dev proxy forwards /ws and API to :8080
```

---

## Verification & Testing

The test suite explicitly establishes what is verified versus what is out of scope:

| Check | What it establishes |
|---|---|
| **HTML loads** | Static frontend assets are delivered correctly through reverse proxy |
| **Browser renders** | UI components mount, initialize store, and render depth ladder |
| **Sequence probe passes** | WebSocket stream is contiguous; zero sequence gaps or dropped deltas |
| **Client state matches engine** | Complete bootstrap snapshot + delta reconstruction preserves full depth across boundary changes |
| **Graceful shutdown** | Component test verifies queue draining to persistence writer (`shutdown.rs`); integration test verifies SIGTERM exits with code 0 and emits WebSocket `Close` frames (`e2e.rs`) |

### Automated Commands

```bash
# Code formatting and linter checks
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings

# All workspace tests (94 engine, 16 feed, 22 replay, and 18 server unit + e2e/shutdown tests)
cargo test --workspace

# Database persistence & continuous aggregate migration test (requires TimescaleDB on 5434)
TEST_DATABASE_URL="postgres://orderbook:orderbook@localhost:5434/orderbook" \
  cargo test -p server --test persistence -- --nocapture

# Frontend tests and production build
cd web && npm ci && npm test && npm run build

# Automated full-stack container smoke test (runs in isolated test project, preserves demo data)
# POSIX:
./scripts/smoke_test.sh
# Windows PowerShell:
.\scripts\smoke_test.ps1
```

---

## Database Migration & Upgrades

The schema defines continuous aggregates using `first(price, seq)` and `last(price, seq)` with real-time continuous aggregation enabled (`timescaledb.materialized_only = false`).

To upgrade an existing installation created under earlier timestamp-based definitions:

```bash
psql "$DATABASE_URL" -f db/migrations/002_rebuild_candles_with_sequence.sql
```

Applying `db/schema.sql` directly also detects whether `candles_1s` lacks sequence ordering and rebuilds the view and refresh policy automatically without dropping historical raw trade data.

The server enforces strict input boundaries:
* `POST /feed-rate`: Validated to `0..=100_000` orders/second. Requests exceeding this return `400 Bad Request`.
* `GET /candles`: Evaluates the half-open interval `[from, to)`. Requires `interval=1s`, `from >= 0`, `to >= from`, and `(to - from) <= 86,400,000` ms (maximum 24-hour window, up to 86,400 bars). Requests exceeding these bounds return `400 Bad Request`.

---

## Known Limitations & Non-Goals

To remain transparent about scope and environment boundaries:
1. **Default Web Server (`server` / UI)**: The live HTTP/WebSocket dashboard still streams single-symbol synthetic order flow over JSON text WebSockets for visualization; multi-symbol real exchange replay ([`itch_replay`](crates/server/src/bin/itch_replay.rs)), live Binance `BTCUSDT` L2 reconciliation ([`verify_capture`](crates/server/src/bin/verify_capture.rs)), and the 48-byte binary UDP/XDP wire paths run via dedicated `server` binaries.
2. **Linux `AF_XDP` & `perf` Unmeasured Here**: All benchmarks in this repo were measured on **Windows 11 (`i5-12500H`)** without `isolcpus`, `SCHED_FIFO`, or kernel bypass. [`xdp_t2t.rs`](crates/server/src/bin/xdp_t2t.rs) implements the Linux `AF_XDP` UMEM + Fill/Completion/RX/TX rings (pending an attached eBPF `XSKMAP` `bpf_redirect_map` hook and bare-metal Linux run; see [`docs/RUN_ON_LINUX.md`](docs/RUN_ON_LINUX.md)), and hardware `perf stat` / flamegraphs await a bare-metal Linux run via [`scripts/linux_perf.sh`](scripts/linux_perf.sh).
3. **Reference `OrderBook` vs. `FlatBook`**: Reference [`OrderBook`](crates/engine/src/book.rs) retains `BTreeMap` + `VecDeque` ($O(n)$ cancel in level depth); [`FlatBook`](crates/engine/src/flat/mod.rs) achieves $O(1)$ cancel and $O(1)$ bitmap BBO within a configurable auto-recentering tick window (max `4,096` ticks). In full-day Nasdaq `itch_replay`, orders outside the `4,096`-tick inside band spill losslessly to a `FarWing` price-level cache.
4. **Controlled Simulation in `mm_lab`**: [`mm_lab`](crates/server/src/bin/mm_lab.rs) models FIFO queue mechanics, uninformed vs. toxic regimes, and latency jitter on synthetic tapes rather than replaying historical `.obcap` or ITCH files with fee/rebate tiers; cross-venue multi-exchange streaming (OKX/Bybit + Arrow/Parquet) is not yet implemented.
5. **Deterministic Candle Sequencing**: In `candles_1s`, `open` and `close` use `first(price, seq)` and `last(price, seq)` to sequence trades deterministically by monotonic sequence number when multiple trades execute within the same millisecond timestamp (`materialized_only = false`).
6. **Duplicate Order IDs (Reference Book Boundary)**: While resting in the book, duplicate `OrderId`s are rejected; IDs of already filled/cancelled orders may be reused outside `OrderHandle` generation tracking.

---

## Public Browser Demo Architecture: Hosted Backend vs. WASM Engine (Future Work)

A publicly accessible browser demo can be approached via two distinct architectures with different operational tradeoffs:

| Approach | Architecture | Advantages | Operational Tradeoffs |
|---|---|---|---|
| **Hosted Backend Demo** | Containerized Rust `server` + TimescaleDB deployed on a cloud container host, streaming market data to the web frontend over WebSockets. | Demonstrates the existing full stack (dedicated OS matching thread, live WebSocket streaming, channel backpressure, and TimescaleDB continuous aggregates) in a live environment. | Incurs recurring cloud infrastructure costs, requires connection concurrency limits, public API rate-limiting, and ongoing backend service monitoring. |
| **Client-Side WASM Demo** | Compiling `crates/engine` and `crates/feed` to WebAssembly (`wasm32-unknown-unknown`) and running the matching loop inside the browser. | Can use free static hosting and requires no running backend after loading; execution remains subject to browser resource limits and tab lifecycle. | Demonstrates the matching engine library in isolation, but bypasses the multi-threaded Tokio server, network socket handling, and TimescaleDB persistence. |

---

## Demonstration

The full stack is verified operating under sustained synthetic load at 5,000 orders/s with TimescaleDB continuous OHLCV aggregation and real-time WebSocket market data updates. Detailed verification logs, health metrics, and inspection captures are documented in [docs/VERIFICATION.md](docs/VERIFICATION.md).

To launch and explore the live interface locally, run `docker compose up -d` and open <http://localhost:5173>.

---

## Contributing & Security

* **[CONTRIBUTING.md](CONTRIBUTING.md)**: Development guidelines, code standards, and PR instructions.
* **[SECURITY.md](SECURITY.md)**: Vulnerability disclosure policy.
* **[CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)**: Community standards (Contributor Covenant 2.1).

---

## License

This project is dual-licensed under either:
* **[MIT License](LICENSE-MIT)**
* **[Apache License, Version 2.0](LICENSE-APACHE)**

at your option.
