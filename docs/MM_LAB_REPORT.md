# Queue-Aware Market-Making & Adverse Selection Lab

> **Command:** `cargo run --release -p server --bin mm_lab -- --sessions 24 --events 15000`  
> **Raw JSON:** [`mm_lab_results.json`](mm_lab_results.json)  
> **Methodology:** Common random numbers (identical market tape across every latency point; separate jitter PRNG), `100 µs` event step (`10k events/s`), `20 ms` markout horizon, unannualized **per-session Sharpe** (`mean / std` across independent sessions).  
> **Disclaimer:** Controlled microstructure simulation (FIFO queue + informed/uninformed regimes + latency jitter). Does not represent live trading profitability.

> **Naïve Strategy Sharpe Collapse Point:** crosses `<= 0` at **`200 µs` one-way latency**.

![Sharpe Collapse](charts/mm_sharpe_collapse.svg)

![PnL Decomposition](charts/mm_pnl_decomp.svg)

## Full Latency Sweep (Ticks / Session, Exact Identity Verified)

| Latency | Naïve PnL | Naïve Sharpe | Spread Cap | Adv. Sel. (20ms) | Carry | Naïve Fills | Skewed PnL | Skewed Sharpe | Skewed MaxDD |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 µs | 430.7 | **0.05** | 7258.5 | -6996.3 | 168.5 | 4730 | 1304.9 | **3.18** | 787.0 |
| 200 µs | -3357.4 | **-0.36** | 3928.9 | -6629.3 | -657.0 | 4757 | -1481.0 | **-1.88** | 3047.0 |
| 500 µs | -5968.4 | **-0.62** | 601.6 | -5976.8 | -593.2 | 4984 | -2891.3 | **-3.50** | 4513.0 |
| 1 ms | -8934.2 | **-0.88** | -3345.2 | -4247.3 | -1341.8 | 5055 | -4562.1 | **-5.64** | 6057.0 |
| 5 ms | -18300.8 | **-1.62** | -15087.9 | -950.6 | -2262.2 | 3949 | -8271.2 | **-8.77** | 9747.0 |
| 20 ms | -15257.3 | **-1.44** | -12541.0 | -249.9 | -2466.3 | 1329 | -6033.3 | **-7.60** | 7558.0 |
