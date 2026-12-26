//! One-command reproducible Proof Bundle generator for `OrderBook`.
//!
//! Executes every verification and adversity benchmark live from the current build
//! (zero hardcoded numbers), then writes:
//! - `docs/PROOF_REPORT.md`
//! - `docs/proof_results.json`
//! - `docs/charts/depth_scaling.svg`
//! - `docs/charts/cache_ladder.svg`
//! - `docs/charts/durability_ladder.svg`
//! - `docs/charts/open_loop_load.svg`
//! - `docs/charts/safe_vs_unsafe.svg`
//!
//! Proofs executed:
//! 1. **Differential Parity**: `FlatBook` vs. reference `OrderBook` across 10,000
//!    seeded commands (exact event-by-event + snapshot SHA-256 equality).
//! 2. **Real Subprocess Crash-Kill WAL Recovery**: spawns `--crash-child`, commits
//!    500 records via `GroupCommit` WAL (`sync_data()`), appends a torn/corrupt tail,
//!    abruptly exits with code 137, recovers in parent, and verifies **identical
//!    32-byte canonical FIFO order-level SHA-256** against an uninterrupted reference.
//! 3. **O(1) vs. O(n) Depth Scaling Curve**: mid-queue cancel from 10 to 100,000 resting
//!    orders (`OrderBook` VecDeque vs. `FlatBook` IdIndex vs. `FlatBook` OrderHandle).
//! 4. **Cache-Temperature Ladder**: warm L1 -> 512 KiB L2 -> 4 MiB L3 -> 32 MiB cold LLC.
//! 5. **Open-Loop SPSC Load Curve ("Hockey Stick")**: wait-free SPSC ring pipeline
//!    across 10% -> 25% -> 50% -> 75% -> 90% of measured peak sustainable capacity.
//! 6. **Durability Trade-Off Ladder**: Disabled vs. Async vs. GroupCommit(1/16/64/256)
//!    vs. StrictSync (`sync_data()` per order).
//! 7. **Safe Rust vs. `unsafe` A/B** + `OrderHandle` vs. `IdIndex` vs. `EventSink`.

use std::fs::{self, OpenOptions};
use std::hint::black_box;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command as ProcCommand;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bench::safe_vs_unsafe::run_safe_vs_unsafe;
use bench::svg::{bar_chart_svg, line_chart_svg};
use bench::timer::{calibrate_tsc, start_tsc, stop_tsc};
use clap::Parser;
use engine::{
    sha256_hex, Event, FlatBook, FlatBookConfig, NoopSink, Order, OrderBook, OrderHandle, OrderId,
    Price, Sha256, Side, StpMode, TimeInForce,
};
use feed::{Command as FeedCommand, FeedConfig, SyntheticFeed};
use hdrhistogram::Histogram;
use serde::Serialize;
use server::affinity::pin_thread_to_core;
use server::binary_wire::WireCommand;
use server::spsc::spsc_channel;
use server::wal::{apply_wire_command, recover_wal_into_flat, WalMode, WalWriter};

#[derive(Parser, Debug)]
#[command(name = "proof_run", about = "Reproducible HFT proof bundle generator")]
struct Args {
    /// Output directory for PROOF_REPORT.md, proof_results.json, and charts/.
    #[arg(long = "out-dir", default_value = "docs")]
    out_dir: PathBuf,
    /// Optional path to a real verified OBCAP capture SHA-256 summary string.
    #[arg(long = "capture-note")]
    capture_note: Option<String>,
    /// Internal flag used by the crash-recovery proof subprocess.
    #[arg(long = "crash-child", hide = true)]
    crash_child: Option<PathBuf>,
    /// Number of durable commands written before simulated crash exit.
    #[arg(long = "crash-count", default_value_t = 500, hide = true)]
    crash_count: u64,
}

#[derive(Serialize)]
struct ProofBundle {
    git_commit: String,
    os: String,
    arch: String,
    tsc_ghz: f64,
    empty_bracket_ns: f64,
    parity: ParityProof,
    crash_recovery: CrashProof,
    depth_scaling: Vec<DepthRow>,
    cache_ladder: Vec<CacheRow>,
    open_loop_spsc: Vec<OpenLoopRow>,
    durability_ladder: Vec<DurabilityRow>,
    handle_ab: Vec<AbRow>,
    safe_vs_unsafe: SafeVsUnsafeProof,
}

#[derive(Serialize)]
struct ParityProof {
    commands: usize,
    events_matched: usize,
    orderbook_snapshot_sha256: String,
    flatbook_snapshot_sha256: String,
    passed: bool,
}

#[derive(Serialize)]
struct CrashProof {
    durable_commands: u64,
    child_exit_code: i32,
    fsyncs_executed: u64,
    replayed_commands: u64,
    truncated_tail_detected: bool,
    bitflip_tail_detected: bool,
    reference_state_sha256: String,
    recovered_state_sha256: String,
    passed: bool,
}

#[derive(Serialize)]
struct DepthRow {
    depth: usize,
    orderbook_p50_ns: u64,
    flat_id_index_p50_ns: u64,
    flat_handle_p50_ns: u64,
}

#[derive(Serialize)]
struct CacheRow {
    tier: String,
    thrash_bytes: usize,
    samples: usize,
    p50_ns: u64,
    p99_ns: u64,
    p999_ns: u64,
    p9999_ns: u64,
}

#[derive(Serialize)]
struct OpenLoopRow {
    load_pct: u64,
    target_ops_s: u64,
    achieved_ops_s: u64,
    p50_ns: u64,
    p99_ns: u64,
    p999_ns: u64,
    p9999_ns: u64,
}

#[derive(Serialize)]
struct DurabilityRow {
    mode: String,
    batch_size: usize,
    orders: u64,
    fsyncs: u64,
    throughput_ops_s: f64,
    durable_ack_p50_us: f64,
    durable_ack_p99_us: f64,
    crash_safe_on_ack: bool,
}

#[derive(Serialize)]
struct AbRow {
    variant: String,
    batch_mean_ns: f64,
    p50_ns: u64,
    p99_ns: u64,
    p999_ns: u64,
    p9999_ns: u64,
}

#[derive(Serialize)]
struct SafeVsUnsafeProof {
    empty_bracket_ns: f64,
    safe_batch_mean_ns: f64,
    unsafe_batch_mean_ns: f64,
    safe_p50_ns: u64,
    unsafe_p50_ns: u64,
    overhead_ns: f64,
    overhead_pct: f64,
}

fn deterministic_wal_cmd(i: u64) -> WireCommand {
    if i.is_multiple_of(7) && i > 4 {
        WireCommand::CancelById {
            order_id: i - 3,
            symbol_id: 0,
            client_ts_ns: i * 100,
        }
    } else {
        let side = if i.is_multiple_of(2) {
            Side::Bid
        } else {
            Side::Ask
        };
        let price = match side {
            Side::Bid => 100_000 - (i % 15) + (if i.is_multiple_of(11) { 18 } else { 0 }),
            Side::Ask => 100_005 + (i % 15) - (if i.is_multiple_of(13) { 18 } else { 0 }),
        };
        WireCommand::Limit {
            order_id: i,
            price,
            qty: 10 + (i % 50),
            side,
            tif: TimeInForce::Gtc,
            stp: StpMode::None,
            symbol_id: 0,
            owner_id: ((i % 5) + 1) as u32,
            client_ts_ns: i * 100,
        }
    }
}

fn run_crash_child(wal_path: &Path, count: u64) -> ! {
    let mut writer = WalWriter::open(
        wal_path,
        WalMode::GroupCommit {
            batch_size: 32,
            max_wait_us: 1_000,
        },
        4096,
    )
    .expect("child open wal");
    for i in 1..=count {
        let cmd = deterministic_wal_cmd(i);
        writer.append(i, &cmd).expect("child append");
    }
    writer.wait_durable(count).expect("child wait durable");
    let fsyncs = writer.fsync_count();
    let _ = writer.finish().expect("child finish");

    // Append 19 torn bytes directly (simulating mid-write power loss).
    let mut raw = OpenOptions::new()
        .append(true)
        .open(wal_path)
        .expect("child reopen wal");
    raw.write_all(&[
        0xDE, 0xAD, 0xBE, 0xEF, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
    ])
    .expect("child torn write");
    let _ = raw.sync_data();
    let _ = writeln!(std::io::stderr(), "FSYNCS={fsyncs}");
    std::process::exit(137);
}

fn hash_snapshot(snap: &engine::Snapshot) -> String {
    let mut h = Sha256::new();
    h.update_u64(snap.seq);
    h.update_u64(snap.bids.len() as u64);
    for &(p, q) in &snap.bids {
        h.update_u64(p.0);
        h.update_u64(q);
    }
    h.update_u64(snap.asks.len() as u64);
    for &(p, q) in &snap.asks {
        h.update_u64(p.0);
        h.update_u64(q);
    }
    sha256_hex(&h.finalize())
}

fn git_commit() -> String {
    ProcCommand::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|| "unknown".to_string())
}

fn proof_parity() -> ParityProof {
    let commands = 10_000;
    let mut ref_book = OrderBook::new();
    let mut flat = FlatBook::new(FlatBookConfig {
        base_price: 98_000,
        tick_count: 4_096,
        max_orders: 32_768,
    })
    .unwrap();
    let mut feed = SyntheticFeed::new(FeedConfig {
        seed: 2026,
        mid: 100_000,
        spread: 50,
        walk_range: 150,
        max_qty: 100,
        limit_pct: 65,
        cancel_pct: 25,
        max_live_candidates: 8_000,
    });
    let mut flat_events = Vec::with_capacity(flat.worst_case_event_capacity());
    let mut events_matched = 0usize;

    for _ in 0..commands {
        let cmd = feed.next_command();
        let ref_evs: Vec<Event> = cmd.apply(&mut ref_book);
        flat_events.clear();
        match &cmd {
            FeedCommand::Limit(o) => flat.submit_limit_into(o.clone(), &mut flat_events).unwrap(),
            FeedCommand::Market { id, side, qty } => flat
                .submit_market_into(*id, *side, *qty, &mut flat_events)
                .unwrap(),
            FeedCommand::Cancel(id) => flat.cancel_into(*id, &mut flat_events).unwrap(),
            FeedCommand::Modify {
                id,
                new_qty,
                new_price,
            } => flat
                .modify_into(*id, *new_qty, *new_price, &mut flat_events)
                .unwrap(),
        }
        assert_eq!(ref_evs, flat_events, "event stream parity mismatch");
        events_matched += ref_evs.len();
    }

    let r_hash = hash_snapshot(&ref_book.snapshot(0));
    let f_hash = hash_snapshot(&flat.snapshot());
    ParityProof {
        commands,
        events_matched,
        passed: r_hash == f_hash,
        orderbook_snapshot_sha256: r_hash,
        flatbook_snapshot_sha256: f_hash,
    }
}

fn proof_crash_recovery(count: u64) -> CrashProof {
    let dir = std::env::temp_dir().join(format!("ob_proof_crash_{}", std::process::id()));
    let _ = fs::create_dir_all(&dir);
    let wal_path = dir.join("crash.wal");
    let _ = fs::remove_file(&wal_path);

    let exe = std::env::current_exe().expect("current exe");
    let out = ProcCommand::new(exe)
        .args([
            "--crash-child",
            &wal_path.to_string_lossy(),
            "--crash-count",
            &count.to_string(),
        ])
        .output()
        .expect("spawn crash child");
    let exit_code = out.status.code().unwrap_or(-1);
    let stderr = String::from_utf8_lossy(&out.stderr);
    let fsyncs_executed = stderr
        .lines()
        .find_map(|l| l.strip_prefix("FSYNCS="))
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);

    let cfg = FlatBookConfig {
        base_price: 98_000,
        tick_count: 4_096,
        max_orders: 4_096,
    };
    let mut ref_book = FlatBook::new(cfg).unwrap();
    let mut sink = NoopSink;
    for i in 1..=count {
        apply_wire_command(&mut ref_book, &deterministic_wal_cmd(i), &mut sink);
    }
    let ref_sha = sha256_hex(&ref_book.canonical_state_sha256());

    let mut recovered = FlatBook::new(cfg).unwrap();
    let report = recover_wal_into_flat(&wal_path, &mut recovered).expect("recover torn wal");
    let rec_sha = sha256_hex(&recovered.canonical_state_sha256());

    // Also verify bit-flip corruption detection on a separate copy.
    let flip_path = dir.join("flip.wal");
    let mut bytes = fs::read(&wal_path).expect("read wal");
    let last_valid_end = bytes.len() - 19;
    bytes.truncate(last_valid_end);
    // Flip 1 bit in the very last valid record to simulate silent corruption.
    bytes[last_valid_end - 12] ^= 0x04;
    fs::write(&flip_path, &bytes).expect("write flip wal");
    let mut flip_book = FlatBook::new(cfg).unwrap();
    let flip_rep = recover_wal_into_flat(&flip_path, &mut flip_book).expect("recover flip wal");

    let _ = fs::remove_dir_all(&dir);
    let passed = exit_code == 137
        && report.replayed_commands == count
        && report.truncated_tail
        && flip_rep.truncated_tail
        && flip_rep.replayed_commands == count - 1
        && ref_sha == rec_sha;

    CrashProof {
        durable_commands: count,
        child_exit_code: exit_code,
        fsyncs_executed,
        replayed_commands: report.replayed_commands,
        truncated_tail_detected: report.truncated_tail,
        bitflip_tail_detected: flip_rep.truncated_tail,
        reference_state_sha256: ref_sha,
        recovered_state_sha256: rec_sha,
        passed,
    }
}

fn bench_depth_scaling(cycles_per_ns: f64) -> Vec<DepthRow> {
    let depths = [10usize, 100, 1_000, 10_000, 100_000];
    let mut rows = Vec::with_capacity(depths.len());
    const PRICE: u64 = 100_000;

    for &d in &depths {
        let samples = if d >= 100_000 { 200 } else { 2_000 };
        let mid_id = OrderId((d / 2 + 1) as u64);

        // Reference OrderBook (VecDeque O(n) mid-queue cancel + re-insert outside timer).
        let mut ref_book = OrderBook::new();
        for i in 1..=d {
            ref_book.submit_limit(Order {
                id: OrderId(i as u64),
                side: Side::Bid,
                price: Price(PRICE),
                qty: 10,
            });
        }
        let mut h_ref = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3).unwrap();
        for k in 0..samples {
            let s = start_tsc().0;
            black_box(ref_book.cancel(mid_id));
            let e = stop_tsc().0;
            let _ = h_ref.record((((e.saturating_sub(s)) as f64) / cycles_per_ns).max(1.0) as u64);
            // Re-insert so depth stays constant (use fresh ID if we tracked mid, or re-use mid_id).
            let _ = ref_book.submit_limit(Order {
                id: mid_id,
                side: Side::Bid,
                price: Price(PRICE),
                qty: 10,
            });
            let _ = k;
        }

        // FlatBook with IdIndex hash cancel.
        let cfg = FlatBookConfig {
            base_price: PRICE - 10,
            tick_count: 64,
            max_orders: d + 16,
        };
        let mut flat_id = FlatBook::new(cfg).unwrap();
        let mut sink = NoopSink;
        for i in 1..=d {
            flat_id
                .submit_limit_to_sink(
                    Order {
                        id: OrderId(i as u64),
                        side: Side::Bid,
                        price: Price(PRICE),
                        qty: 10,
                    },
                    &mut sink,
                )
                .unwrap();
        }
        let mut h_fid = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3).unwrap();
        for _ in 0..samples {
            let s = start_tsc().0;
            let _ = black_box(flat_id.cancel_to_sink(mid_id, &mut sink));
            let e = stop_tsc().0;
            let _ = h_fid.record((((e.saturating_sub(s)) as f64) / cycles_per_ns).max(1.0) as u64);
            flat_id
                .submit_limit_to_sink(
                    Order {
                        id: mid_id,
                        side: Side::Bid,
                        price: Price(PRICE),
                        qty: 10,
                    },
                    &mut sink,
                )
                .unwrap();
        }

        // FlatBook with generation-checked OrderHandle (zero hash).
        let mut flat_h = FlatBook::new(cfg).unwrap();
        let mut mid_handle = OrderHandle::INVALID;
        for i in 1..=d {
            let h = flat_h
                .submit_limit_ext(
                    Order {
                        id: OrderId(i as u64),
                        side: Side::Bid,
                        price: Price(PRICE),
                        qty: 10,
                    },
                    0,
                    TimeInForce::Gtc,
                    StpMode::None,
                    false,
                    &mut sink,
                )
                .unwrap()
                .unwrap();
            if i == d / 2 + 1 {
                mid_handle = h;
            }
        }
        let mut h_fh = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3).unwrap();
        for _ in 0..samples {
            let s = start_tsc().0;
            black_box(flat_h.cancel_by_handle(mid_handle, &mut sink));
            let e = stop_tsc().0;
            let _ = h_fh.record((((e.saturating_sub(s)) as f64) / cycles_per_ns).max(1.0) as u64);
            mid_handle = flat_h
                .submit_limit_ext(
                    Order {
                        id: mid_id,
                        side: Side::Bid,
                        price: Price(PRICE),
                        qty: 10,
                    },
                    0,
                    TimeInForce::Gtc,
                    StpMode::None,
                    false,
                    &mut sink,
                )
                .unwrap()
                .unwrap();
        }

        rows.push(DepthRow {
            depth: d,
            orderbook_p50_ns: h_ref.value_at_quantile(0.50),
            flat_id_index_p50_ns: h_fid.value_at_quantile(0.50),
            flat_handle_p50_ns: h_fh.value_at_quantile(0.50),
        });
    }
    rows
}

fn bench_cache_ladder(cycles_per_ns: f64) -> Vec<CacheRow> {
    let tiers: [(&str, usize, usize); 4] = [
        ("Warm L1", 0, 50_000),
        ("L2 (512 KiB)", 512 * 1024, 5_000),
        ("L3 (4 MiB)", 4 * 1024 * 1024, 3_000),
        ("Cold LLC (32 MiB)", 32 * 1024 * 1024, 1_500),
    ];
    let cfg = FlatBookConfig {
        base_price: 100_000,
        tick_count: 512,
        max_orders: 4_096,
    };
    let mut rows = Vec::with_capacity(tiers.len());

    for (label, thrash_bytes, iters) in tiers {
        let mut book = FlatBook::new(cfg).unwrap();
        let mut sink = NoopSink;
        let mut thrash = if thrash_bytes > 0 {
            vec![1u8; thrash_bytes]
        } else {
            Vec::new()
        };
        let mut hist = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3).unwrap();
        for i in 0..iters {
            if !thrash.is_empty() {
                let mut acc = 0u8;
                for idx in (0..thrash.len()).step_by(64) {
                    thrash[idx] = thrash[idx].wrapping_add(1);
                    acc = acc.wrapping_add(thrash[idx]);
                }
                black_box(acc);
            }
            let s = start_tsc().0;
            let h = book
                .submit_limit_ext(
                    Order {
                        id: OrderId(i as u64 + 1),
                        side: Side::Bid,
                        price: Price(100_000 + (i as u64 % 256)),
                        qty: 10,
                    },
                    0,
                    TimeInForce::Gtc,
                    StpMode::None,
                    false,
                    &mut sink,
                )
                .unwrap();
            if let Some(handle) = h {
                black_box(book.cancel_by_handle(handle, &mut sink));
            }
            let e = stop_tsc().0;
            let _ = hist.record((((e.saturating_sub(s)) as f64) / cycles_per_ns).max(1.0) as u64);
        }
        rows.push(CacheRow {
            tier: label.to_string(),
            thrash_bytes,
            samples: iters,
            p50_ns: hist.value_at_quantile(0.50),
            p99_ns: hist.value_at_quantile(0.99),
            p999_ns: hist.value_at_quantile(0.999),
            p9999_ns: hist.value_at_quantile(0.9999),
        });
    }
    rows
}

fn bench_open_loop_spsc() -> Vec<OpenLoopRow> {
    #[derive(Clone, Copy)]
    struct Req {
        send_ns: u64,
        seq: u64,
        price: u64,
    }
    #[derive(Clone, Copy)]
    struct Resp {
        send_ns: u64,
    }

    let run_rate = |target_ops_s: u64, count: usize| -> OpenLoopRow {
        let (mut req_tx, mut req_rx) = spsc_channel::<Req>(65_536);
        let (mut resp_tx, mut resp_rx) = spsc_channel::<Resp>(65_536);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_e = stop.clone();
        let ready = Arc::new(AtomicBool::new(false));
        let ready_e = ready.clone();

        // Main thread was pinned to core 2 by calibrate_tsc(); pin engine to core 4
        // (distinct core, avoiding same-core spin-loop preemption!).
        let engine = std::thread::Builder::new()
            .name("spsc-engine".to_string())
            .spawn(move || {
                let _ = pin_thread_to_core(4);
                let mut book = FlatBook::new(FlatBookConfig {
                    base_price: 99_000,
                    tick_count: 2_048,
                    max_orders: 8_192,
                })
                .unwrap();
                let mut sink = NoopSink;
                ready_e.store(true, Ordering::Release);
                loop {
                    if let Some(req) = req_rx.try_pop() {
                        let h = book
                            .submit_limit_ext(
                                Order {
                                    id: OrderId(req.seq),
                                    side: Side::Bid,
                                    price: Price(req.price),
                                    qty: 10,
                                },
                                0,
                                TimeInForce::Gtc,
                                StpMode::None,
                                false,
                                &mut sink,
                            )
                            .unwrap();
                        if let Some(handle) = h {
                            book.cancel_by_handle(handle, &mut sink);
                        }
                        let _ = resp_tx.push_spin(Resp {
                            send_ns: req.send_ns,
                        });
                    } else if stop_e.load(Ordering::Relaxed) && req_rx.is_closed_and_empty() {
                        break;
                    } else {
                        std::hint::spin_loop();
                    }
                }
            })
            .unwrap();

        // Wait until the engine thread is pinned, initialized, and spinning before timing.
        while !ready.load(Ordering::Acquire) {
            std::hint::spin_loop();
        }

        let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
        let warmup = count / 10;
        let total = warmup + count;
        let mut sent = 0usize;
        let mut recvd = 0usize;
        let t0 = Instant::now();

        while recvd < total {
            let now_ns = t0.elapsed().as_nanos() as u64;
            while sent < total {
                let scheduled_ns = if target_ops_s > 0 {
                    (sent as u128 * 1_000_000_000u128 / target_ops_s as u128) as u64
                } else {
                    now_ns
                };
                if target_ops_s > 0 && now_ns < scheduled_ns {
                    break;
                }
                let req = Req {
                    send_ns: scheduled_ns,
                    seq: sent as u64 + 1,
                    price: 100_000 + (sent as u64 % 64),
                };
                if req_tx.try_push(req).is_ok() {
                    sent += 1;
                } else {
                    break;
                }
            }
            let mut drained = false;
            while let Some(r) = resp_rx.try_pop() {
                drained = true;
                let rtt_ns = (t0.elapsed().as_nanos() as u64).saturating_sub(r.send_ns);
                if recvd >= warmup {
                    let _ = hist.record(rtt_ns.max(1));
                }
                recvd += 1;
            }
            if !drained {
                std::hint::spin_loop();
            }
        }
        let elapsed_s = t0.elapsed().as_secs_f64().max(1e-9);
        stop.store(true, Ordering::Relaxed);
        drop(req_tx);
        engine.join().unwrap();

        let achieved = (total as f64 / elapsed_s) as u64;
        OpenLoopRow {
            load_pct: 0,
            target_ops_s,
            achieved_ops_s: achieved,
            p50_ns: hist.value_at_quantile(0.50),
            p99_ns: hist.value_at_quantile(0.99),
            p999_ns: hist.value_at_quantile(0.999),
            p9999_ns: hist.value_at_quantile(0.9999),
        }
    };

    // First measure closed-loop peak sustainable ops/s.
    let peak = run_rate(0, 100_000).achieved_ops_s.max(10_000);
    let pcts = [10u64, 25, 50, 75, 90];
    let mut rows = Vec::with_capacity(pcts.len());
    for pct in pcts {
        let rate = (peak * pct / 100).max(1_000);
        let mut row = run_rate(rate, 50_000);
        row.load_pct = pct;
        rows.push(row);
    }
    rows
}

fn bench_durability_ladder() -> Vec<DurabilityRow> {
    let dir = std::env::temp_dir().join(format!("ob_proof_dur_{}", std::process::id()));
    let _ = fs::create_dir_all(&dir);
    let mut rows = Vec::new();

    let specs: [(&str, WalMode, usize, u64, bool); 7] = [
        ("Disabled", WalMode::Disabled, 1, 20_000, false),
        ("Async SPSC", WalMode::Async, 64, 20_000, false),
        (
            "GroupCommit(1)",
            WalMode::GroupCommit {
                batch_size: 1,
                max_wait_us: 0,
            },
            1,
            256,
            true,
        ),
        (
            "GroupCommit(16)",
            WalMode::GroupCommit {
                batch_size: 16,
                max_wait_us: 2_000,
            },
            16,
            2_048,
            true,
        ),
        (
            "GroupCommit(64)",
            WalMode::GroupCommit {
                batch_size: 64,
                max_wait_us: 2_000,
            },
            64,
            4_096,
            true,
        ),
        (
            "GroupCommit(256)",
            WalMode::GroupCommit {
                batch_size: 256,
                max_wait_us: 2_000,
            },
            256,
            8_192,
            true,
        ),
        ("StrictSync", WalMode::StrictSync, 1, 256, true),
    ];

    for (name, mode, batch_size, orders, crash_safe) in specs {
        let wal_path = dir.join(format!("{}.wal", name.replace([' ', '(', ')'], "_")));
        let _ = fs::remove_file(&wal_path);
        let mut writer = WalWriter::open(&wal_path, mode, 65_536).expect("open wal");
        let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();

        let t_start = Instant::now();
        match mode {
            WalMode::GroupCommit { .. } => {
                let mut seq = 0u64;
                while seq < orders {
                    let b_start = Instant::now();
                    let chunk = (orders - seq).min(batch_size as u64);
                    for _ in 0..chunk {
                        seq += 1;
                        writer.append(seq, &deterministic_wal_cmd(seq)).unwrap();
                    }
                    writer.wait_durable(seq).unwrap();
                    let us = b_start.elapsed().as_micros().max(1) as u64;
                    let _ = hist.record(us);
                }
            }
            _ => {
                for seq in 1..=orders {
                    let s = Instant::now();
                    writer.append(seq, &deterministic_wal_cmd(seq)).unwrap();
                    let _ = hist.record(s.elapsed().as_micros().max(1) as u64);
                }
            }
        }
        let elapsed_s = t_start.elapsed().as_secs_f64().max(1e-9);
        let fsyncs = writer.fsync_count();
        let _ = writer.finish().unwrap();
        let _ = fs::remove_file(&wal_path);

        rows.push(DurabilityRow {
            mode: name.to_string(),
            batch_size,
            orders,
            fsyncs,
            throughput_ops_s: orders as f64 / elapsed_s,
            durable_ack_p50_us: hist.value_at_quantile(0.50) as f64,
            durable_ack_p99_us: hist.value_at_quantile(0.99) as f64,
            crash_safe_on_ack: crash_safe,
        });
    }

    let _ = fs::remove_dir_all(&dir);
    rows
}

fn bench_handle_ab(cycles_per_ns: f64) -> Vec<AbRow> {
    let iters = 500_000usize;
    let cfg = FlatBookConfig {
        base_price: 100_000,
        tick_count: 512,
        max_orders: 4_096,
    };

    let measure = |variant: &str, mode: u8| -> AbRow {
        let mut book = FlatBook::new(cfg).unwrap();
        let mut events = Vec::with_capacity(book.worst_case_event_capacity());
        let mut sink = NoopSink;
        let mut id = 1u64;
        for _ in 0..20_000 {
            let oid = OrderId(id);
            id += 1;
            let h = book
                .submit_limit_ext(
                    Order {
                        id: oid,
                        side: Side::Bid,
                        price: Price(100_200),
                        qty: 10,
                    },
                    0,
                    TimeInForce::Gtc,
                    StpMode::None,
                    mode != 2,
                    &mut sink,
                )
                .unwrap();
            if mode == 2 {
                if let Some(handle) = h {
                    book.cancel_by_handle(handle, &mut sink);
                }
            } else {
                let _ = book.cancel_to_sink(oid, &mut sink);
            }
        }
        let t0 = start_tsc().0;
        for _ in 0..iters {
            let oid = OrderId(id);
            id += 1;
            match mode {
                0 => {
                    events.clear();
                    let _ = black_box(book.submit_limit_into(
                        Order {
                            id: oid,
                            side: Side::Bid,
                            price: Price(100_200),
                            qty: 10,
                        },
                        &mut events,
                    ));
                    let _ = black_box(book.cancel_into(oid, &mut events));
                }
                1 => {
                    let _ = black_box(book.submit_limit_to_sink(
                        Order {
                            id: oid,
                            side: Side::Bid,
                            price: Price(100_200),
                            qty: 10,
                        },
                        &mut sink,
                    ));
                    let _ = black_box(book.cancel_to_sink(oid, &mut sink));
                }
                _ => {
                    if let Some(h) = book
                        .submit_limit_ext(
                            Order {
                                id: oid,
                                side: Side::Bid,
                                price: Price(100_200),
                                qty: 10,
                            },
                            0,
                            TimeInForce::Gtc,
                            StpMode::None,
                            false,
                            &mut sink,
                        )
                        .unwrap()
                    {
                        black_box(book.cancel_by_handle(h, &mut sink));
                    }
                }
            }
        }
        let t1 = stop_tsc().0;
        let mean = ((t1.saturating_sub(t0)) as f64 / iters as f64) / cycles_per_ns;

        let mut hist = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3).unwrap();
        for _ in 0..200_000 {
            let oid = OrderId(id);
            id += 1;
            let s = start_tsc().0;
            match mode {
                0 => {
                    events.clear();
                    let _ = black_box(book.submit_limit_into(
                        Order {
                            id: oid,
                            side: Side::Bid,
                            price: Price(100_200),
                            qty: 10,
                        },
                        &mut events,
                    ));
                    let _ = black_box(book.cancel_into(oid, &mut events));
                }
                1 => {
                    let _ = black_box(book.submit_limit_to_sink(
                        Order {
                            id: oid,
                            side: Side::Bid,
                            price: Price(100_200),
                            qty: 10,
                        },
                        &mut sink,
                    ));
                    let _ = black_box(book.cancel_to_sink(oid, &mut sink));
                }
                _ => {
                    if let Some(h) = book
                        .submit_limit_ext(
                            Order {
                                id: oid,
                                side: Side::Bid,
                                price: Price(100_200),
                                qty: 10,
                            },
                            0,
                            TimeInForce::Gtc,
                            StpMode::None,
                            false,
                            &mut sink,
                        )
                        .unwrap()
                    {
                        black_box(book.cancel_by_handle(h, &mut sink));
                    }
                }
            }
            let e = stop_tsc().0;
            let _ = hist.record((((e.saturating_sub(s)) as f64) / cycles_per_ns).max(1.0) as u64);
        }

        AbRow {
            variant: variant.to_string(),
            batch_mean_ns: mean,
            p50_ns: hist.value_at_quantile(0.50),
            p99_ns: hist.value_at_quantile(0.99),
            p999_ns: hist.value_at_quantile(0.999),
            p9999_ns: hist.value_at_quantile(0.9999),
        }
    };

    vec![
        measure("IdIndex + Vec<Event>", 0),
        measure("IdIndex + EventSink", 1),
        measure("OrderHandle (no hash)", 2),
    ]
}

fn main() {
    let args = Args::parse();
    if let Some(wal_path) = &args.crash_child {
        run_crash_child(wal_path, args.crash_count);
    }

    let cal = calibrate_tsc(Duration::from_millis(200)).expect("x86_64 TSC required");
    let charts_dir = args.out_dir.join("charts");
    fs::create_dir_all(&charts_dir).expect("create charts dir");

    println!("[1/7] Differential parity (FlatBook vs OrderBook)...");
    let parity = proof_parity();
    assert!(parity.passed, "differential parity failed");

    println!("[2/7] Subprocess crash-kill & bit-flip WAL recovery proof...");
    let crash_recovery = proof_crash_recovery(500);
    assert!(crash_recovery.passed, "WAL crash recovery proof failed");

    println!("[3/7] Depth scaling curve (10 -> 100,000 orders)...");
    let depth_scaling = bench_depth_scaling(cal.cycles_per_ns);

    println!("[4/7] Cache-temperature ladder (warm L1 -> 32 MiB cold LLC)...");
    let cache_ladder = bench_cache_ladder(cal.cycles_per_ns);

    println!("[5/7] Open-loop wait-free SPSC pipeline hockey-stick...");
    let open_loop_spsc = bench_open_loop_spsc();

    println!("[6/7] Durability trade-off ladder (Disabled -> GroupCommit -> StrictSync)...");
    let durability_ladder = bench_durability_ladder();

    println!("[7/7] OrderHandle A/B + Safe-vs-Unsafe kernel comparison...");
    let handle_ab = bench_handle_ab(cal.cycles_per_ns);
    let (svu_bracket, safe_st, unsafe_st) = run_safe_vs_unsafe(1_000_000);
    let overhead_ns = safe_st.batch_mean_ns - unsafe_st.batch_mean_ns;
    let overhead_pct = if unsafe_st.batch_mean_ns > 0.0 {
        (overhead_ns / unsafe_st.batch_mean_ns) * 100.0
    } else {
        0.0
    };
    let safe_vs_unsafe = SafeVsUnsafeProof {
        empty_bracket_ns: svu_bracket,
        safe_batch_mean_ns: safe_st.batch_mean_ns,
        unsafe_batch_mean_ns: unsafe_st.batch_mean_ns,
        safe_p50_ns: safe_st.p50_ns,
        unsafe_p50_ns: unsafe_st.p50_ns,
        overhead_ns,
        overhead_pct,
    };

    // Write SVGs
    fs::write(
        charts_dir.join("depth_scaling.svg"),
        line_chart_svg(
            "Mid-Queue Cancel Latency vs. Resting Depth (Log Scale)",
            "Same price level; OrderBook VecDeque O(n) vs. FlatBook O(1) IdIndex & OrderHandle",
            "p50 Cancel Latency (ns, log)",
            &depth_scaling
                .iter()
                .map(|r| format!("{}", r.depth))
                .collect::<Vec<_>>(),
            &[
                "OrderBook (VecDeque)",
                "FlatBook (IdIndex)",
                "FlatBook (OrderHandle)",
            ],
            &[
                depth_scaling
                    .iter()
                    .map(|r| r.orderbook_p50_ns as f64)
                    .collect(),
                depth_scaling
                    .iter()
                    .map(|r| r.flat_id_index_p50_ns as f64)
                    .collect(),
                depth_scaling
                    .iter()
                    .map(|r| r.flat_handle_p50_ns as f64)
                    .collect(),
            ],
            true,
        ),
    )
    .unwrap();

    fs::write(
        charts_dir.join("cache_ladder.svg"),
        bar_chart_svg(
            "FlatBook Insert+Cancel Across Cache Temperatures",
            "Generation-checked OrderHandle; thrashing 0 / 512 KiB / 4 MiB / 32 MiB between ops",
            "Latency (ns, log)",
            &cache_ladder
                .iter()
                .map(|r| r.tier.clone())
                .collect::<Vec<_>>(),
            &["p50", "p99", "p99.9"],
            &[
                cache_ladder.iter().map(|r| r.p50_ns as f64).collect(),
                cache_ladder.iter().map(|r| r.p99_ns as f64).collect(),
                cache_ladder.iter().map(|r| r.p999_ns as f64).collect(),
            ],
            true,
        ),
    )
    .unwrap();

    fs::write(
        charts_dir.join("durability_ladder.svg"),
        bar_chart_svg(
            "WAL Durability Throughput Trade-Off (Log Scale)",
            "Group-Commit coalesces records into one fsync while keeping every ack durable",
            "Throughput (ops/sec, log)",
            &durability_ladder
                .iter()
                .map(|r| r.mode.clone())
                .collect::<Vec<_>>(),
            &["ops/sec"],
            &[durability_ladder
                .iter()
                .map(|r| r.throughput_ops_s)
                .collect()],
            true,
        ),
    )
    .unwrap();

    fs::write(
        charts_dir.join("open_loop_load.svg"),
        line_chart_svg(
            "Open-Loop Wait-Free SPSC Pipeline Load Curve",
            "Coordinated-omission-free arrival schedule (% of measured closed-loop peak)",
            "Round-Trip Latency (ns, log)",
            &open_loop_spsc
                .iter()
                .map(|r| format!("{}% ({:.1}M/s)", r.load_pct, r.target_ops_s as f64 / 1e6))
                .collect::<Vec<_>>(),
            &["p50", "p99", "p99.9"],
            &[
                open_loop_spsc.iter().map(|r| r.p50_ns as f64).collect(),
                open_loop_spsc.iter().map(|r| r.p99_ns as f64).collect(),
                open_loop_spsc.iter().map(|r| r.p999_ns as f64).collect(),
            ],
            true,
        ),
    )
    .unwrap();

    let mut ab_cats: Vec<String> = handle_ab.iter().map(|r| r.variant.clone()).collect();
    ab_cats.push("SafeMasked kernel".to_string());
    ab_cats.push("UnsafeUnchecked kernel".to_string());
    let mut ab_means: Vec<f64> = handle_ab.iter().map(|r| r.batch_mean_ns).collect();
    ab_means.push(safe_vs_unsafe.safe_batch_mean_ns);
    ab_means.push(safe_vs_unsafe.unsafe_batch_mean_ns);
    fs::write(
        charts_dir.join("safe_vs_unsafe.svg"),
        bar_chart_svg(
            "Hot-Path Dispatch & Safe Rust Bounds-Check Cost",
            "Hardware invariant TSC batch mean (ns); crates/engine stays #![forbid(unsafe_code)]",
            "Batch Mean (ns)",
            &ab_cats,
            &["Batch mean (ns)"],
            &[ab_means],
            false,
        ),
    )
    .unwrap();

    let bundle = ProofBundle {
        git_commit: git_commit(),
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        tsc_ghz: cal.tsc_ghz,
        empty_bracket_ns: cal.empty_bracket_ns,
        parity,
        crash_recovery,
        depth_scaling,
        cache_ladder,
        open_loop_spsc,
        durability_ladder,
        handle_ab,
        safe_vs_unsafe,
    };

    let json_path = args.out_dir.join("proof_results.json");
    fs::write(&json_path, serde_json::to_string_pretty(&bundle).unwrap()).unwrap();

    // Render PROOF_REPORT.md directly from the live bundle.
    let mut md = String::new();
    use std::fmt::Write as _;
    let _ = writeln!(
        md,
        "# Verifiable Proof Report — OrderBook (Safe Rust Matching Engine)\n"
    );
    let _ = writeln!(
        md,
        "> **Generated live by:** `cargo run --release -p server --bin proof_run`  \n> **Commit:** `{}` | **Host:** `{} / {}` | **TSC:** `{:.3} GHz` | **Empty bracket:** `{:.2} ns`  \n> **Raw JSON:** [`proof_results.json`](proof_results.json)\n",
        bundle.git_commit, bundle.os, bundle.arch, bundle.tsc_ghz, bundle.empty_bracket_ns
    );
    if let Some(note) = &args.capture_note {
        let _ = writeln!(md, "## 0. Live Exchange Capture Reconciliation\n\n{note}\n");
    }
    let _ = writeln!(md, "## 1. Correctness & Crash-Recovery Proofs\n");
    let _ = writeln!(md, "| Proof | Result | Evidence |");
    let _ = writeln!(md, "|---|---|---|");
    let _ = writeln!(
        md,
        "| **Differential Parity** (`FlatBook` vs. `OrderBook`) | **{}** | {} commands, {} events matched byte-for-byte; snapshot SHA-256 `{}` |",
        if bundle.parity.passed { "PASS" } else { "FAIL" },
        bundle.parity.commands,
        bundle.parity.events_matched,
        &bundle.parity.flatbook_snapshot_sha256[..16]
    );
    let _ = writeln!(
        md,
        "| **Subprocess Crash-Kill WAL Recovery** (exit `{}`) | **{}** | {} durable cmds ({} batched `fsync`s); torn tail detected=`{}`, 1-bit flip detected=`{}`, exact FIFO state SHA-256 `{}` == reference |",
        bundle.crash_recovery.child_exit_code,
        if bundle.crash_recovery.passed { "PASS" } else { "FAIL" },
        bundle.crash_recovery.durable_commands,
        bundle.crash_recovery.fsyncs_executed,
        bundle.crash_recovery.truncated_tail_detected,
        bundle.crash_recovery.bitflip_tail_detected,
        &bundle.crash_recovery.recovered_state_sha256[..16]
    );

    let _ = writeln!(md, "\n## 2. O(1) vs. O(n) Mid-Queue Cancel Scaling\n");
    let _ = writeln!(md, "![Depth Scaling](charts/depth_scaling.svg)\n");
    let _ = writeln!(md, "| Resting Orders (same level) | `OrderBook` (`VecDeque`) p50 | `FlatBook` (`IdIndex`) p50 | `FlatBook` (`OrderHandle`) p50 |");
    let _ = writeln!(md, "|---:|---:|---:|---:|");
    for r in &bundle.depth_scaling {
        let _ = writeln!(
            md,
            "| {} | {} ns | {} ns | **{} ns** |",
            r.depth, r.orderbook_p50_ns, r.flat_id_index_p50_ns, r.flat_handle_p50_ns
        );
    }

    let _ = writeln!(
        md,
        "\n## 3. Cache-Temperature Ladder (Warm L1 → 32 MiB Cold LLC)\n"
    );
    let _ = writeln!(md, "![Cache Ladder](charts/cache_ladder.svg)\n");
    let _ = writeln!(
        md,
        "| Tier | Thrash Size | Samples | p50 | p99 | p99.9 | p99.99 |"
    );
    let _ = writeln!(md, "|---|---:|---:|---:|---:|---:|---:|");
    for r in &bundle.cache_ladder {
        let _ = writeln!(
            md,
            "| {} | {} B | {} | {} ns | {} ns | {} ns | {} ns |",
            r.tier, r.thrash_bytes, r.samples, r.p50_ns, r.p99_ns, r.p999_ns, r.p9999_ns
        );
    }

    let _ = writeln!(md, "\n## 4. Open-Loop Wait-Free SPSC Pipeline Load Curve\n");
    let _ = writeln!(md, "![Open-Loop Load Curve](charts/open_loop_load.svg)\n");
    let _ = writeln!(
        md,
        "| Load % | Target ops/s | Achieved ops/s | p50 | p99 | p99.9 | p99.99 |"
    );
    let _ = writeln!(md, "|---:|---:|---:|---:|---:|---:|---:|");
    for r in &bundle.open_loop_spsc {
        let _ = writeln!(
            md,
            "| {}% | {} | {} | {} ns | {} ns | {} ns | {} ns |",
            r.load_pct, r.target_ops_s, r.achieved_ops_s, r.p50_ns, r.p99_ns, r.p999_ns, r.p9999_ns
        );
    }

    let _ = writeln!(
        md,
        "\n## 5. Durability Trade-Off Ladder (In-Memory → Group-Commit → Strict fsync)\n"
    );
    let _ = writeln!(md, "![Durability Ladder](charts/durability_ladder.svg)\n");
    let _ = writeln!(md, "| Mode | Orders | `fsync`s | Throughput | Batch/Ack p50 | Batch/Ack p99 | Crash-Safe on Ack? |");
    let _ = writeln!(md, "|---|---:|---:|---:|---:|---:|:---:|");
    for r in &bundle.durability_ladder {
        let _ = writeln!(
            md,
            "| {} | {} | {} | **{:.0} ops/s** | {:.0} µs | {:.0} µs | {} |",
            r.mode,
            r.orders,
            r.fsyncs,
            r.throughput_ops_s,
            r.durable_ack_p50_us,
            r.durable_ack_p99_us,
            if r.crash_safe_on_ack { "yes" } else { "no" }
        );
    }

    let _ = writeln!(
        md,
        "\n## 6. `OrderHandle` A/B & Safe Rust vs. `unsafe` Cost\n"
    );
    let _ = writeln!(md, "![Safe vs Unsafe](charts/safe_vs_unsafe.svg)\n");
    let _ = writeln!(
        md,
        "| Variant | Batch Mean | p50 (incl. bracket) | p99 | p99.9 | p99.99 |"
    );
    let _ = writeln!(md, "|---|---:|---:|---:|---:|---:|");
    for r in &bundle.handle_ab {
        let _ = writeln!(
            md,
            "| {} | **{:.2} ns** | {} ns | {} ns | {} ns | {} ns |",
            r.variant, r.batch_mean_ns, r.p50_ns, r.p99_ns, r.p999_ns, r.p9999_ns
        );
    }
    let _ = writeln!(
        md,
        "\nIsolated bitmap+level kernel (`1,000,000` iters, `crates/bench/src/safe_vs_unsafe.rs`): **`SafeMasked` = {:.2} ns** (p50 {} ns) vs. **`UnsafeUnchecked` = {:.2} ns** (p50 {} ns) — delta **`{:+.2} ns` ({:+.1}%)**. `crates/engine` keeps `#![forbid(unsafe_code)]`.\n",
        bundle.safe_vs_unsafe.safe_batch_mean_ns,
        bundle.safe_vs_unsafe.safe_p50_ns,
        bundle.safe_vs_unsafe.unsafe_batch_mean_ns,
        bundle.safe_vs_unsafe.unsafe_p50_ns,
        bundle.safe_vs_unsafe.overhead_ns,
        bundle.safe_vs_unsafe.overhead_pct
    );

    let _ = writeln!(md, "## 7. Honest Environment Limits\n");
    let _ = writeln!(
        md,
        "- Executed on **{} ({})** without Linux `isolcpus`, `nohz_full`, `SCHED_FIFO`, or kernel-bypass NIC (`AF_XDP`/`DPDK`).",
        bundle.os, bundle.arch
    );
    let _ = writeln!(md, "- Run `ENGINE_CORE=2 bash scripts/linux_perf.sh` on bare-metal Linux to attach hardware `perf stat` counters (IPC, branch misses, L1d/LLC/dTLB misses) and flamegraphs.");

    let md_path = args.out_dir.join("PROOF_REPORT.md");
    fs::write(&md_path, md).unwrap();
    println!(
        "proof_run complete: wrote {} and {} + 5 SVGs in {}",
        md_path.display(),
        json_path.display(),
        charts_dir.display()
    );
}
