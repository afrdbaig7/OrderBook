# Full-Day Historical Nasdaq TotalView-ITCH 5.0 Replay Report (`01302020`)

> **Dataset:** Real historical **Nasdaq TotalView-ITCH 5.0** (`01302020.NASDAQ_ITCH50`, 2020-01-30 full trading day, `12,952,050,754` bytes / `12.063 GiB`)  
> **SHA-256:** `a324b2cc6daa0992e411d021b1f714cbc614dc5d1d3f2828b19b79d3f9fbe75b`  
> **Host:** Intel Core i5-12500H, Windows 11, `--release` (`lto = "fat"`, `codegen-units = 1`, `target-cpu = native`)  
> **Raw JSON:** [`nasdaq_01302020_summary.json`](nasdaq_01302020_summary.json)

## 1. Headline Numbers & Pulse-Order V2 Comparison

| Metric | OrderBook (`itch_replay`, Windows 11) | Pulse-Order V2 (Linux, reported) | Comparison |
|---|---:|---:|---|
| **Dataset scale (real Nasdaq ITCH 5.0)** | **423,285,709 records** (`12.06 GiB`) | 268.7M records | **1.58× larger** |
| **Active symbols reconstructed** | **8,900** (`8,916` directory entries) | 8,906 | Full-market equivalent |
| **End-to-end replay throughput** | **3,063,486 msgs/s** (`138.17 s`) / **2,951,808 msgs/s** (with inline SHA-256, `143.40 s`) | 1.429M events/s | **2.07×–2.14× faster** |
| **`AAPL` per-message median (`adj_p50`)** | **210.6 ns** (`raw 226 ns`, incl. `FastOrderMap` + `FarWing` + crossed check) | **160 ns** | Pulse-Order V2 is ~50 ns faster here |
| **In-memory SPSC tick-to-ack (`proof_run`)** | **259–629 ns p50** (2 pinned cores) | 2.915 µs tick-to-first-fill | **4.6×–11× faster** (diff workload: L1 SPSC vs fill) |
| **Kernel-bypass RX→TX (`AF_XDP`)** | Implemented in [`xdp_t2t.rs`](../crates/server/src/bin/xdp_t2t.rs), **pending Linux run** | **3.807 µs** | Pending bare-metal Linux measurement |

## 2. Reproducible Commands

```bash
# Re-fetch public historical Nasdaq TotalView-ITCH 5.0 file (12.06 GiB extracted):
python scripts/fetch_nasdaq_itch.py \
  --url "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/01302020.NASDAQ_ITCH50.gz" \
  --out "D:/Order Book/data/01302020.NASDAQ_ITCH50.gz" --workers 16 --extract

# Full-day replay with parallel FIPS 180-4 SHA-256 verification:
cargo run --release -p server --bin itch_replay -- \
  --itch-file "D:/Order Book/data/01302020.NASDAQ_ITCH50" \
  --verify-sha256 --track-symbol AAPL --json-out docs/nasdaq_01302020_summary.json

# Peak unhashed throughput mode (138.171 s):
cargo run --release -p server --bin itch_replay -- \
  --itch-file "D:/Order Book/data/01302020.NASDAQ_ITCH50" \
  --track-symbol AAPL
```

## 3. Full-Day Event & Verification Breakdown (`--verify-sha256`)

| Metric | Measured Value |
|---|---:|
| Bytes read & SHA-256 hashed | `12,952,050,754` (`12.063 GiB`) |
| Messages decoded | **`423,285,709`** |
| Decode errors | **`0`** |
| Book errors | **`0`** |
| Add Orders (`'A'` / `'F'`) | `186,610,705` |
| Order Deletes (`'D'`) | `180,285,101` |
| Order Replaces (`'U'`) | `36,777,372` |
| Order Executed (`'E'` / `'C'`) | `8,555,084` |
| Partial Cancels (`'X'`) | `4,990,972` |
| Non-cross Trades (`'P'`) | `1,779,727` |
| Total executed shares (`'E'` + `'C'` + `'P'`) | **`1,174,211,359`** |
| System / Directory / Other (`'H'`, `'I'`, etc.) | `6` / `8,916` / `4,277,826` |
| Peak simultaneous resting orders | `1,925,638` |
| Extended-hours indicative crosses (pre-`'Q'` / post-`'M'`) | `23` |
| Regular-hours crossed states (`09:30`–`16:00` ET) | `2,780` (0.0015% of adds: IPO/LULD halt auctions & wide-wing quotes; `AAPL` & `QQQ` close with `0` resting orders) |

## 4. Latency Histograms (Hardware Invariant TSC, Empty Bracket `15.43 ns`)

| Scope | Messages | Inside Book Share | Raw p50 | Bracket-Adj p50 | p99 | p99.9 | p99.99 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **All 8,900 symbols (1/128 sampled)** | `423,285,709` | 84.4% (`357.5M` flat vs `65.8M` wing) | `276 ns` | `~261 ns` | `1,337 ns` | `8,647 ns` | `129,855 ns` | `12.88 ms` |
| **`AAPL` (`locate=13`, `flat-4k+far(0)`)** | `1,993,352` | **70.0%** (`1,499,366` flat / `645,311` far ops) | `226 ns` | **`210.6 ns`** | `1,194 ns` | `9,111 ns` | `933,887 ns` | `12.70 ms` |
| **`QQQ` (top symbol, `locate=6562`)** | `4,750,091` | **87.2%** (`4,327,778` flat / `635,748` far ops) | — | — | — | — | — | — |

### Architecture Notes

- **Bounded Laptop RAM (< ~2 GB total across all 8,900 stocks)**: Each symbol begins with a 2,048-tick / 1,024-slot `FlatBook` (~200 KiB), automatically promotes hot symbols on capacity (`tier2_promotions = 5`) to 4,096 ticks / 32,768 slots, and parks outlier deep GTC/stub quotes outside the $0.41 window in a compact `FarWing` (`BTreeMap` price-level cache) with clustered-miss re-homing so near-touch updates stay on `FlatBook` without losing far orders.
- **Zero SipHash on order lookup**: `FastOrderMap` stores `order_ref -> (OrderHandle, price, shares_and_side, sym)` in a 32-byte open-addressing table with tombstone-free backward-shift deletion.
- **Pipelined 4 MiB reader thread**: Overlaps Windows file reads and parallel FIPS 180-4 SHA-256 verification with the matching thread over a bounded buffer pool.
