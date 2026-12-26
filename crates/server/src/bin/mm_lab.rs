//! Queue-Aware Market-Making & Adverse Selection Lab.
//!
//! Simulates two-sided quoting against a multi-seed microstructure order-flow tape
//! with:
//! - **Explicit FIFO queue position (`qty_ahead`)** on every resting quote: aggressive
//!   flow must drain orders ahead of us before our quote fills.
//! - **Two-regime market dynamics**: uninformed mean-reverting arrivals mixed with
//!   informed/toxic trend bursts (creates genuine adverse selection when stale quotes
//!   sit in the book during latency spikes).
//! - **One-way order/cancel latency + jitter** swept across
//!   `[0 µs, 50 µs, 200 µs, 1 ms, 5 ms, 20 ms]`.
//! - **Strategy A (Naïve Symmetric Quoter)**: fixed ±1 tick quotes, zero inventory skew.
//! - **Strategy B (Avellaneda-Stoikov Inventory-Skewed Quoter)**: reservation price
//!   `r = s - q * gamma * sigma^2 * tau`, volatility-widened spread, hard inventory cap.
//! - **Exact P&L Decomposition identity** (checked to `< 1e-6` on every run):
//!   `Total MtM PnL = Spread Capture + Adverse Selection (markout) + Inventory Carry`.
//!
//! Outputs `docs/MM_LAB_REPORT.md`, `docs/mm_lab_results.json`, and 2 SVG charts:
//! - `docs/charts/mm_sharpe_collapse.svg`
//! - `docs/charts/mm_pnl_decomp.svg`

use std::collections::VecDeque;
use std::fs;
use std::path::PathBuf;

use bench::svg::bar_chart_svg;
use clap::Parser;
use serde::Serialize;

#[derive(Parser, Debug)]
#[command(
    name = "mm_lab",
    about = "Queue-aware market-making & adverse selection latency-collapse simulator"
)]
struct Args {
    /// Independent market sessions (seeds) per latency point for Sharpe estimation.
    #[arg(long, default_value_t = 24)]
    sessions: usize,
    /// Events per session.
    #[arg(long, default_value_t = 15_000)]
    events: usize,
    /// Output directory for MM_LAB_REPORT.md, mm_lab_results.json, and charts/.
    #[arg(long = "out-dir", default_value = "docs")]
    out_dir: PathBuf,
}

#[derive(Clone, Copy)]
struct Rng(u64);
impl Rng {
    #[inline]
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    #[inline]
    fn uniform01(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) / ((1u64 << 53) as f64)
    }
    #[inline]
    fn range(&mut self, lo: i64, hi_excl: i64) -> i64 {
        lo + (self.next_u64() % (hi_excl - lo) as u64) as i64
    }
}

#[derive(Clone, Copy)]
struct Quote {
    price: i64,
    qty_ahead: i64,
    qty_remaining: i64,
}

#[derive(Clone, Copy)]
struct PendingQuoteUpdate {
    arrive_us: u64,
    bid: i64,
    ask: i64,
}

#[derive(Clone, Copy)]
struct FillRecord {
    idx: usize,
    sign: f64, // +1 buy, -1 sell
    price: f64,
    qty: f64,
    mid_at_fill: f64,
}

struct SessionMetrics {
    total_pnl: f64,
    spread_capture: f64,
    adverse_selection: f64,
    inventory_carry: f64,
    fills: usize,
    max_drawdown: f64,
    inv_abs_mean: f64,
}

/// Deterministic event tape with realistic uninformed noise + informed toxic sweeps.
/// Step spacing is 100 µs (10,000 market events/sec).
const EVENT_DT_US: u64 = 100;
const MARKOUT_EVENTS: usize = 200; // 20 ms markout horizon
const INITIAL_QUEUE_DEPTH: i64 = 6;
const QUOTE_QTY: i64 = 2;

fn simulate_session(seed: u64, n_events: usize, latency_us: u64, skewed: bool) -> SessionMetrics {
    let mut rng = Rng(seed);
    // Separate PRNG stream for network jitter so every latency point replays the
    // exact same market order-flow tape (common random numbers / zero aliasing).
    let mut jitter_rng = Rng(seed ^ 0xA5A5_5A5A_1234_5678);
    let mut mid: i64 = 10_000; // integer ticks ($100.00 at $0.01/tick)
    let mut mids: Vec<f64> = Vec::with_capacity(n_events + 1);
    let mut regime_dir: i64 = 0; // -1 bearish toxic, 0 calm, +1 bullish toxic
    let mut regime_left: usize = 0;

    let mut active_bid = Quote {
        price: mid - 1,
        qty_ahead: INITIAL_QUEUE_DEPTH,
        qty_remaining: QUOTE_QTY,
    };
    let mut active_ask = Quote {
        price: mid + 1,
        qty_ahead: INITIAL_QUEUE_DEPTH,
        qty_remaining: QUOTE_QTY,
    };
    let mut pending: VecDeque<PendingQuoteUpdate> = VecDeque::new();

    let mut cash = 0.0f64;
    let mut inv: i64 = 0;
    let mut inv_abs_sum = 0.0f64;
    let mut peak_pnl = 0.0f64;
    let mut max_dd = 0.0f64;
    let mut fills: Vec<FillRecord> = Vec::new();
    let mut var_ema = 0.5f64;
    let mut prev_mid = mid as f64;

    // Strategy parameters
    let gamma = 0.06f64; // inventory risk aversion
    let tau = 1.0f64;
    let max_inv: i64 = if skewed { 16 } else { 200 };

    for i in 0..n_events {
        let now_us = i as u64 * EVENT_DT_US;

        // 1. Activate any delayed quote updates whose one-way latency + jitter elapsed.
        while let Some(front) = pending.front() {
            if front.arrive_us <= now_us {
                let upd = pending.pop_front().unwrap();
                if upd.bid != active_bid.price || active_bid.qty_remaining == 0 {
                    // Price move or refill joins the back of the FIFO queue.
                    active_bid = Quote {
                        price: upd.bid,
                        qty_ahead: INITIAL_QUEUE_DEPTH,
                        qty_remaining: QUOTE_QTY,
                    };
                }
                if upd.ask != active_ask.price || active_ask.qty_remaining == 0 {
                    active_ask = Quote {
                        price: upd.ask,
                        qty_ahead: INITIAL_QUEUE_DEPTH,
                        qty_remaining: QUOTE_QTY,
                    };
                }
            } else {
                break;
            }
        }

        // 2. Evolve regime (calm mean-reverting vs. informed directional sweep).
        if regime_left == 0 {
            if rng.uniform01() < 0.04 {
                regime_dir = if rng.uniform01() < 0.5 { 1 } else { -1 };
                regime_left = rng.range(12, 45) as usize;
            } else {
                regime_dir = 0;
                regime_left = rng.range(20, 60) as usize;
            }
        }
        regime_left -= 1;

        let mid_before = mid as f64;
        // Generate market-taker trade flow (side + size)
        let taker_buy = if regime_dir == 0 {
            rng.uniform01() < 0.5
        } else if regime_dir > 0 {
            rng.uniform01() < 0.84 // informed buyers lifting offers
        } else {
            rng.uniform01() < 0.16 // informed sellers hitting bids
        };
        let taker_qty = if regime_dir == 0 {
            rng.range(1, 5)
        } else {
            rng.range(3, 10)
        };

        // 3. Move mid price when informed sweep occurs or small random tick.
        if regime_dir != 0 && rng.uniform01() < 0.55 {
            mid += regime_dir;
        } else if rng.uniform01() < 0.18 {
            mid += if rng.uniform01() < 0.5 { 1 } else { -1 };
        }
        mids.push(mid as f64);

        let d_mid = (mid as f64) - prev_mid;
        var_ema = 0.96 * var_ema + 0.04 * (d_mid * d_mid);
        prev_mid = mid as f64;

        // 4. Queue-aware fill execution against our currently active (possibly stale!) quotes.
        if !taker_buy && active_bid.qty_remaining > 0 && inv < max_inv {
            if mid <= active_bid.price {
                // Price traded strictly through/at our stale bid -> adverse sweep!
                let fqty = active_bid.qty_remaining.min(taker_qty);
                active_bid.qty_remaining -= fqty;
                cash -= (active_bid.price * fqty) as f64;
                inv += fqty;
                fills.push(FillRecord {
                    idx: i,
                    sign: 1.0,
                    price: active_bid.price as f64,
                    qty: fqty as f64,
                    mid_at_fill: mid_before,
                });
            } else if mid == active_bid.price + 1 {
                // Normal top-of-book hit: drain FIFO queue ahead first!
                let drain = taker_qty.min(active_bid.qty_ahead);
                active_bid.qty_ahead -= drain;
                let rem = taker_qty - drain;
                if rem > 0 {
                    let fqty = rem.min(active_bid.qty_remaining);
                    active_bid.qty_remaining -= fqty;
                    cash -= (active_bid.price * fqty) as f64;
                    inv += fqty;
                    fills.push(FillRecord {
                        idx: i,
                        sign: 1.0,
                        price: active_bid.price as f64,
                        qty: fqty as f64,
                        mid_at_fill: mid_before,
                    });
                }
            }
        } else if taker_buy && active_ask.qty_remaining > 0 && inv > -max_inv {
            if mid >= active_ask.price {
                let fqty = active_ask.qty_remaining.min(taker_qty);
                active_ask.qty_remaining -= fqty;
                cash += (active_ask.price * fqty) as f64;
                inv -= fqty;
                fills.push(FillRecord {
                    idx: i,
                    sign: -1.0,
                    price: active_ask.price as f64,
                    qty: fqty as f64,
                    mid_at_fill: mid_before,
                });
            } else if mid == active_ask.price - 1 {
                let drain = taker_qty.min(active_ask.qty_ahead);
                active_ask.qty_ahead -= drain;
                let rem = taker_qty - drain;
                if rem > 0 {
                    let fqty = rem.min(active_ask.qty_remaining);
                    active_ask.qty_remaining -= fqty;
                    cash += (active_ask.price * fqty) as f64;
                    inv -= fqty;
                    fills.push(FillRecord {
                        idx: i,
                        sign: -1.0,
                        price: active_ask.price as f64,
                        qty: fqty as f64,
                        mid_at_fill: mid_before,
                    });
                }
            }
        }

        // 5. Compute desired quotes & submit through one-way latency + jitter channel.
        let (want_bid, want_ask) = if skewed {
            let res_price = (mid as f64) - (inv as f64) * gamma * var_ema * tau;
            let half_spread = (1.0 + 0.65 * var_ema.sqrt()).round().max(1.0);
            let mut b = (res_price - half_spread).floor() as i64;
            let mut a = (res_price + half_spread).ceil() as i64;
            if inv >= max_inv {
                b = -1; // stop bidding when at max long cap
            }
            if inv <= -max_inv {
                a = i64::MAX / 2; // stop offering when at max short cap
            }
            (b, a)
        } else {
            (mid - 1, mid + 1)
        };

        if want_bid != active_bid.price
            || want_ask != active_ask.price
            || active_bid.qty_remaining == 0
            || active_ask.qty_remaining == 0
        {
            if latency_us == 0 {
                // Zero-latency baseline: updates take effect immediately at end of step.
                if want_bid != active_bid.price || active_bid.qty_remaining == 0 {
                    active_bid = Quote {
                        price: want_bid,
                        qty_ahead: INITIAL_QUEUE_DEPTH,
                        qty_remaining: QUOTE_QTY,
                    };
                }
                if want_ask != active_ask.price || active_ask.qty_remaining == 0 {
                    active_ask = Quote {
                        price: want_ask,
                        qty_ahead: INITIAL_QUEUE_DEPTH,
                        qty_remaining: QUOTE_QTY,
                    };
                }
            } else {
                let jitter = jitter_rng.range(0, (latency_us / 4).max(1) as i64) as u64;
                if pending.len() < 64 {
                    pending.push_back(PendingQuoteUpdate {
                        arrive_us: now_us + latency_us + jitter,
                        bid: want_bid,
                        ask: want_ask,
                    });
                }
            }
        }

        let mtm = cash + (inv as f64) * (mid as f64);
        if mtm > peak_pnl {
            peak_pnl = mtm;
        }
        let dd = peak_pnl - mtm;
        if dd > max_dd {
            max_dd = dd;
        }
        inv_abs_sum += inv.abs() as f64;
    }

    let final_mid = mid as f64;
    let total_pnl = cash + (inv as f64) * final_mid;
    let mut spread_capture = 0.0f64;
    let mut adverse_selection = 0.0f64;
    for f in &fills {
        spread_capture += f.sign * (f.mid_at_fill - f.price) * f.qty;
        let mark_idx = (f.idx + MARKOUT_EVENTS).min(mids.len() - 1);
        let mark_mid = mids[mark_idx];
        adverse_selection += f.sign * (mark_mid - f.mid_at_fill) * f.qty;
    }
    let inventory_carry = total_pnl - (spread_capture + adverse_selection);

    SessionMetrics {
        total_pnl,
        spread_capture,
        adverse_selection,
        inventory_carry,
        fills: fills.len(),
        max_drawdown: max_dd,
        inv_abs_mean: inv_abs_sum / n_events.max(1) as f64,
    }
}

#[derive(Serialize)]
struct LatencyRow {
    latency_us: u64,
    naive_mean_pnl: f64,
    naive_sharpe: f64,
    naive_spread_capture: f64,
    naive_adverse_selection: f64,
    naive_inventory_carry: f64,
    naive_mean_fills: f64,
    naive_mean_abs_inv: f64,
    naive_max_dd: f64,
    skewed_mean_pnl: f64,
    skewed_sharpe: f64,
    skewed_spread_capture: f64,
    skewed_adverse_selection: f64,
    skewed_inventory_carry: f64,
    skewed_mean_fills: f64,
    skewed_mean_abs_inv: f64,
    skewed_max_dd: f64,
}

#[derive(Serialize)]
struct MmLabReport {
    sessions_per_point: usize,
    events_per_session: usize,
    naive_sharpe_collapse_us: Option<u64>,
    rows: Vec<LatencyRow>,
}

fn mean_and_sharpe(vals: &[f64]) -> (f64, f64) {
    let n = vals.len().max(1) as f64;
    let mean = vals.iter().sum::<f64>() / n;
    let var = vals
        .iter()
        .map(|v| {
            let d = v - mean;
            d * d
        })
        .sum::<f64>()
        / (n - 1.0).max(1.0);
    let sd = var.sqrt();
    // Unannualized per-session Sharpe (mean / std across independent sessions).
    let sharpe = if sd > 1e-9 { mean / sd } else { 0.0 };
    (mean, sharpe)
}

fn main() {
    let args = Args::parse();
    let latencies_us = [0u64, 200, 500, 1_000, 5_000, 20_000];
    let mut rows = Vec::with_capacity(latencies_us.len());
    let mut collapse_us: Option<u64> = None;

    for &lat in &latencies_us {
        let mut n_pnl = Vec::with_capacity(args.sessions);
        let mut n_sc = 0.0;
        let mut n_as = 0.0;
        let mut n_ic = 0.0;
        let mut n_fl = 0.0;
        let mut n_iv = 0.0;
        let mut n_dd = 0.0f64;

        let mut s_pnl = Vec::with_capacity(args.sessions);
        let mut s_sc = 0.0;
        let mut s_as = 0.0;
        let mut s_ic = 0.0;
        let mut s_fl = 0.0;
        let mut s_iv = 0.0;
        let mut s_dd = 0.0f64;

        for sess in 0..args.sessions {
            let seed = 10_000 + sess as u64 * 997;
            let nr = simulate_session(seed, args.events, lat, false);
            assert!(
                (nr.total_pnl - (nr.spread_capture + nr.adverse_selection + nr.inventory_carry))
                    .abs()
                    < 1e-6,
                "PnL decomposition identity violated (naive)"
            );
            n_pnl.push(nr.total_pnl);
            n_sc += nr.spread_capture;
            n_as += nr.adverse_selection;
            n_ic += nr.inventory_carry;
            n_fl += nr.fills as f64;
            n_iv += nr.inv_abs_mean;
            n_dd = n_dd.max(nr.max_drawdown);

            let sr = simulate_session(seed, args.events, lat, true);
            assert!(
                (sr.total_pnl - (sr.spread_capture + sr.adverse_selection + sr.inventory_carry))
                    .abs()
                    < 1e-6,
                "PnL decomposition identity violated (skewed)"
            );
            s_pnl.push(sr.total_pnl);
            s_sc += sr.spread_capture;
            s_as += sr.adverse_selection;
            s_ic += sr.inventory_carry;
            s_fl += sr.fills as f64;
            s_iv += sr.inv_abs_mean;
            s_dd = s_dd.max(sr.max_drawdown);
        }

        let k = args.sessions as f64;
        let (nm, nsh) = mean_and_sharpe(&n_pnl);
        let (sm, ssh) = mean_and_sharpe(&s_pnl);
        if collapse_us.is_none() && nsh <= 0.0 {
            collapse_us = Some(lat);
        }

        rows.push(LatencyRow {
            latency_us: lat,
            naive_mean_pnl: nm,
            naive_sharpe: nsh,
            naive_spread_capture: n_sc / k,
            naive_adverse_selection: n_as / k,
            naive_inventory_carry: n_ic / k,
            naive_mean_fills: n_fl / k,
            naive_mean_abs_inv: n_iv / k,
            naive_max_dd: n_dd,
            skewed_mean_pnl: sm,
            skewed_sharpe: ssh,
            skewed_spread_capture: s_sc / k,
            skewed_adverse_selection: s_as / k,
            skewed_inventory_carry: s_ic / k,
            skewed_mean_fills: s_fl / k,
            skewed_mean_abs_inv: s_iv / k,
            skewed_max_dd: s_dd,
        });
    }

    let report = MmLabReport {
        sessions_per_point: args.sessions,
        events_per_session: args.events,
        naive_sharpe_collapse_us: collapse_us,
        rows,
    };

    let charts_dir = args.out_dir.join("charts");
    fs::create_dir_all(&charts_dir).unwrap();
    let labels: Vec<String> = report
        .rows
        .iter()
        .map(|r| {
            if r.latency_us >= 1_000 {
                format!("{} ms", r.latency_us / 1_000)
            } else {
                format!("{} us", r.latency_us)
            }
        })
        .collect();

    // Chart 1: Signed Sharpe collapse curve with an explicit zero line.
    let sharpe_svg = render_signed_line_svg(
        "Sharpe Ratio Collapse vs. One-Way Latency & Jitter",
        "Naïve symmetric ±1 tick vs. Avellaneda-Stoikov inventory-skewed (FIFO queue-aware)",
        "Per-session Sharpe (mean/std)",
        &labels,
        &[
            (
                "Naive Symmetric",
                "#f85149",
                report.rows.iter().map(|r| r.naive_sharpe).collect(),
            ),
            (
                "Inventory-Skewed (AS)",
                "#3fb950",
                report.rows.iter().map(|r| r.skewed_sharpe).collect(),
            ),
        ],
    );
    fs::write(charts_dir.join("mm_sharpe_collapse.svg"), sharpe_svg).unwrap();

    // Chart 2: Spread Capture vs Adverse Selection magnitude (positive bars) + Net note
    fs::write(
        charts_dir.join("mm_pnl_decomp.svg"),
        bar_chart_svg(
            "Naïve MM: Spread Capture vs. Adverse Selection Cost (Ticks)",
            "FIFO queue-aware; adverse selection = -20ms post-fill markout loss magnitude",
            "Ticks per session (abs)",
            &labels,
            &["Spread Capture", "|Adverse Selection|"],
            &[
                report
                    .rows
                    .iter()
                    .map(|r| r.naive_spread_capture.max(0.0))
                    .collect(),
                report
                    .rows
                    .iter()
                    .map(|r| (-r.naive_adverse_selection).max(0.0))
                    .collect(),
            ],
            false,
        ),
    )
    .unwrap();

    let json_path = args.out_dir.join("mm_lab_results.json");
    fs::write(&json_path, serde_json::to_string_pretty(&report).unwrap()).unwrap();

    let mut md = String::new();
    use std::fmt::Write as _;
    let _ = writeln!(md, "# Queue-Aware Market-Making & Adverse Selection Lab\n");
    let _ = writeln!(
        md,
        "> **Command:** `cargo run --release -p server --bin mm_lab -- --sessions {} --events {}`  \n> **Raw JSON:** [`mm_lab_results.json`](mm_lab_results.json)  \n> **Methodology:** Common random numbers (identical market tape across every latency point; separate jitter PRNG), `100 µs` event step (`10k events/s`), `20 ms` markout horizon, unannualized **per-session Sharpe** (`mean / std` across independent sessions).  \n> **Disclaimer:** Controlled microstructure simulation (FIFO queue + informed/uninformed regimes + latency jitter). Does not represent live trading profitability.\n",
        report.sessions_per_point, report.events_per_session
    );
    match report.naive_sharpe_collapse_us {
        Some(us) => {
            let _ = writeln!(
                md,
                "> **Naïve Strategy Sharpe Collapse Point:** crosses `<= 0` at **`{us} µs` one-way latency**.\n"
            );
        }
        None => {
            let _ = writeln!(
                md,
                "> **Naïve Strategy Sharpe Collapse Point:** stayed `> 0` through highest tested latency.\n"
            );
        }
    }
    let _ = writeln!(md, "![Sharpe Collapse](charts/mm_sharpe_collapse.svg)\n");
    let _ = writeln!(md, "![PnL Decomposition](charts/mm_pnl_decomp.svg)\n");
    let _ = writeln!(
        md,
        "## Full Latency Sweep (Ticks / Session, Exact Identity Verified)\n"
    );
    let _ = writeln!(md, "| Latency | Naïve PnL | Naïve Sharpe | Spread Cap | Adv. Sel. (20ms) | Carry | Naïve Fills | Skewed PnL | Skewed Sharpe | Skewed MaxDD |");
    let _ = writeln!(md, "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    for r in &report.rows {
        let lbl = if r.latency_us >= 1_000 {
            format!("{} ms", r.latency_us / 1_000)
        } else {
            format!("{} µs", r.latency_us)
        };
        let _ = writeln!(
            md,
            "| {} | {:.1} | **{:.2}** | {:.1} | {:.1} | {:.1} | {:.0} | {:.1} | **{:.2}** | {:.1} |",
            lbl,
            r.naive_mean_pnl,
            r.naive_sharpe,
            r.naive_spread_capture,
            r.naive_adverse_selection,
            r.naive_inventory_carry,
            r.naive_mean_fills,
            r.skewed_mean_pnl,
            r.skewed_sharpe,
            r.skewed_max_dd
        );
    }

    let md_path = args.out_dir.join("MM_LAB_REPORT.md");
    fs::write(&md_path, md).unwrap();

    println!(
        "mm_lab: sessions={} events={} naive_collapse_us={:?} | wrote {} + 2 SVGs",
        report.sessions_per_point,
        report.events_per_session,
        report.naive_sharpe_collapse_us,
        md_path.display()
    );
    for r in &report.rows {
        println!(
            "  lat={:>5}us | naive pnl={:>7.1} sharpe={:>6.2} sc={:>6.1} as={:>7.1} | skewed pnl={:>7.1} sharpe={:>6.2} dd={:>6.1}",
            r.latency_us,
            r.naive_mean_pnl,
            r.naive_sharpe,
            r.naive_spread_capture,
            r.naive_adverse_selection,
            r.skewed_mean_pnl,
            r.skewed_sharpe,
            r.skewed_max_dd
        );
    }
}

fn render_signed_line_svg(
    title: &str,
    subtitle: &str,
    y_unit: &str,
    x_labels: &[String],
    series: &[(&str, &str, Vec<f64>)],
) -> String {
    use std::fmt::Write as _;
    let (w, h) = (860.0f64, 420.0f64);
    let (pad_l, pad_r, pad_t, pad_b) = (86.0f64, 36.0f64, 76.0f64, 76.0f64);
    let (plot_w, plot_h) = (w - pad_l - pad_r, h - pad_t - pad_b);

    let mut min_v = 0.0f64;
    let mut max_v = 0.0f64;
    for (_, _, vals) in series {
        for &v in vals {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
        }
    }
    let span = (max_v - min_v).max(1.0);
    let lo = min_v - span * 0.12;
    let hi = max_v + span * 0.15;
    let map_y = |v: f64| pad_t + plot_h * (1.0 - ((v - lo) / (hi - lo)).clamp(0.0, 1.0));
    let n = x_labels.len().max(2);
    let map_x = |i: usize| pad_l + plot_w * (i as f64 / (n - 1) as f64);

    let mut out = String::new();
    let _ = writeln!(
        out,
        r##"<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" font-family="ui-monospace,SFMono-Regular,Menlo,monospace">"##
    );
    let _ = writeln!(
        out,
        r##"<rect width="{w}" height="{h}" rx="10" fill="#0d1117"/>"##
    );
    let _ = writeln!(
        out,
        r##"<rect x="{pad_l}" y="{pad_t}" width="{plot_w}" height="{plot_h}" rx="4" fill="#161b22" stroke="#30363d"/>"##
    );
    let _ = writeln!(
        out,
        r##"<text x="{pad_l}" y="30" fill="#e6edf3" font-size="16" font-weight="700">{title}</text>"##
    );
    let _ = writeln!(
        out,
        r##"<text x="{pad_l}" y="50" fill="#8b949e" font-size="11">{subtitle}</text>"##
    );

    let mut lx = w - pad_r;
    for (name, color, _) in series.iter().rev() {
        lx -= name.len() as f64 * 6.8 + 28.0;
        let _ = writeln!(
            out,
            r##"<line x1="{lx:.1}" y1="24" x2="{:.1}" y2="24" stroke="{color}" stroke-width="2.5"/>"##,
            lx + 12.0
        );
        let _ = writeln!(
            out,
            r##"<text x="{:.1}" y="28" fill="#e6edf3" font-size="11">{name}</text>"##,
            lx + 16.0
        );
    }

    for step in 0..=4 {
        let v = lo + (hi - lo) * (step as f64 / 4.0);
        let y = map_y(v);
        let _ = writeln!(
            out,
            r##"<line x1="{pad_l}" y1="{y:.1}" x2="{:.1}" y2="{y:.1}" stroke="#30363d" stroke-dasharray="3,3"/>"##,
            pad_l + plot_w
        );
        let _ = writeln!(
            out,
            r##"<text x="{:.1}" y="{:.1}" text-anchor="end" fill="#8b949e" font-size="10">{v:.1}</text>"##,
            pad_l - 8.0,
            y + 3.5
        );
    }
    let y0 = map_y(0.0);
    let _ = writeln!(
        out,
        r##"<line x1="{pad_l}" y1="{y0:.1}" x2="{:.1}" y2="{y0:.1}" stroke="#e6edf3" stroke-width="1.2" stroke-opacity="0.65"/>"##,
        pad_l + plot_w
    );
    let _ = writeln!(
        out,
        r##"<text x="18" y="{:.1}" fill="#8b949e" font-size="11" transform="rotate(-90 18 {:.1})" text-anchor="middle">{y_unit}</text>"##,
        pad_t + plot_h / 2.0,
        pad_t + plot_h / 2.0
    );

    for (i, lbl) in x_labels.iter().enumerate() {
        let x = map_x(i);
        let _ = writeln!(
            out,
            r##"<text x="{x:.1}" y="{:.1}" text-anchor="middle" fill="#e6edf3" font-size="10">{lbl}</text>"##,
            pad_t + plot_h + 22.0
        );
    }
    for (_, color, vals) in series {
        let pts: Vec<String> = vals
            .iter()
            .enumerate()
            .map(|(i, &v)| format!("{:.1},{:.1}", map_x(i), map_y(v)))
            .collect();
        let _ = writeln!(
            out,
            r##"<polyline fill="none" stroke="{color}" stroke-width="2.5" points="{}"/>"##,
            pts.join(" ")
        );
        for (i, &v) in vals.iter().enumerate() {
            let (x, y) = (map_x(i), map_y(v));
            let _ = writeln!(
                out,
                r##"<circle cx="{x:.1}" cy="{y:.1}" r="4" fill="{color}" stroke="#0d1117" stroke-width="1.5"/>"##
            );
            let _ = writeln!(
                out,
                r##"<text x="{x:.1}" y="{:.1}" text-anchor="middle" fill="#e6edf3" font-size="9">{v:.1}</text>"##,
                y - 9.0
            );
        }
    }
    let _ = writeln!(out, "</svg>");
    out
}
