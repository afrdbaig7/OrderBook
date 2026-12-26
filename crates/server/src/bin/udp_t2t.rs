//! Open-loop binary UDP tick-to-trade latency & durability benchmark harness.
//!
//! Exercises the real low-latency hot path over localhost loopback UDP sockets:
//!   UDP RX -> 48B binary decode (+CRC32) -> RiskGate -> WAL (Disabled/Async/StrictSync)
//!          -> FlatBook (EventSink, optional handle-only zero-hash) -> 48B binary encode -> UDP TX
//!
//! Uses an **open-loop** fixed arrival schedule (measures queueing + processing latency
//! without coordinated omission) and reports HDR Histogram percentiles (p50/p90/p99/p99.9/max).
//!
//! HONEST LIMITATION: Loopback UDP traverses the OS kernel network stack (not DPDK,
//! AF_XDP, or a physical NIC). Treat these numbers as software loopback baselines.

use std::net::UdpSocket;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use engine::{
    Event, EventSink, FlatBook, FlatBookConfig, Order, OrderHandle, OrderId, Price, Side, StpMode,
    TimeInForce,
};
use hdrhistogram::Histogram;
use server::affinity::pin_thread_to_core;
use server::binary_wire::{WireCommand, WireEvent, WIRE_FRAME_SIZE};
use server::risk::{RiskConfig, RiskGate};
use server::wal::{WalMode, WalWriter};

#[derive(Clone, Copy, Debug, ValueEnum)]
enum CliWalMode {
    Disabled,
    Async,
    StrictSync,
}

impl From<CliWalMode> for WalMode {
    fn from(m: CliWalMode) -> Self {
        match m {
            CliWalMode::Disabled => WalMode::Disabled,
            CliWalMode::Async => WalMode::Async,
            CliWalMode::StrictSync => WalMode::StrictSync,
        }
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "udp_t2t",
    about = "Open-loop binary UDP tick-to-trade & WAL durability benchmark"
)]
struct Args {
    /// Total commands to send after warmup.
    #[arg(long, default_value_t = 50_000)]
    count: usize,
    /// Warmup commands excluded from histogram.
    #[arg(long, default_value_t = 2_000)]
    warmup: usize,
    /// Target open-loop send rate (commands/sec). `0` = unpaced closed-loop burst.
    #[arg(long, default_value_t = 20_000)]
    rate: u64,
    /// Durability mode: disabled | async | strict-sync.
    #[arg(long = "wal-mode", value_enum, default_value_t = CliWalMode::Disabled)]
    wal_mode: CliWalMode,
    /// Optional WAL file path (defaults to temp dir).
    #[arg(long = "wal-path")]
    wal_path: Option<PathBuf>,
    /// Verify CRC32 checksums on inbound binary UDP frames.
    #[arg(long = "verify-crc", default_value_t = true)]
    verify_crc: bool,
    /// Optional CPU core to pin engine thread to.
    #[arg(long = "engine-core")]
    engine_core: Option<usize>,
    /// Optional CPU core to pin client generator thread to.
    #[arg(long = "client-core")]
    client_core: Option<usize>,
    /// Run a cancel/replace workload via generation handles (zero hash lookup).
    #[arg(long = "handle-only", default_value_t = false)]
    handle_only: bool,
    /// Pollute a 16 MiB LLC buffer between commands on client side to reduce cache warmth.
    #[arg(long = "cold-cache", default_value_t = false)]
    cold_cache: bool,
}

struct UdpAckSink<'a> {
    sock: &'a UdpSocket,
    peer: std::net::SocketAddr,
    client_ts_ns: u64,
    last_handle: OrderHandle,
    sent_ack: bool,
}

impl EventSink for UdpAckSink<'_> {
    #[inline(always)]
    fn emit(&mut self, event: Event) {
        if self.sent_ack {
            return;
        }
        let wire = WireEvent::from_engine_event(&event, self.last_handle, self.client_ts_ns);
        let bytes = wire.encode();
        let _ = self.sock.send_to(&bytes, self.peer);
        self.sent_ack = true;
    }

    #[inline(always)]
    fn emit_ack(&mut self, seq: u64, id: OrderId, handle: Option<OrderHandle>) {
        self.last_handle = handle.unwrap_or(OrderHandle::INVALID);
        self.emit(Event::Ack { seq, id });
    }
}

fn main() {
    let args = Args::parse();
    let wal_mode: WalMode = args.wal_mode.into();
    let wal_path = args.wal_path.unwrap_or_else(|| {
        std::env::temp_dir().join(format!("udp_t2t_{}.wal", std::process::id()))
    });
    let _ = std::fs::remove_file(&wal_path);

    let engine_sock = UdpSocket::bind("127.0.0.1:0").expect("bind engine udp");
    let engine_addr = engine_sock.local_addr().expect("engine addr");
    engine_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .expect("set engine timeout");

    let client_sock = UdpSocket::bind("127.0.0.1:0").expect("bind client udp");
    client_sock
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("set client timeout");
    let client_addr = client_sock.local_addr().expect("client addr");

    let done = Arc::new(AtomicBool::new(false));
    let done_engine = done.clone();
    let verify_crc = args.verify_crc;
    let engine_core = args.engine_core;
    let wal_path_engine = wal_path.clone();
    let handle_only = args.handle_only;

    let engine_thread = std::thread::Builder::new()
        .name("udp-engine".to_string())
        .spawn(move || {
            if let Some(c) = engine_core {
                let _ = pin_thread_to_core(c);
            }
            let cfg = FlatBookConfig {
                base_price: 98_000,
                tick_count: 4_096,
                max_orders: 131_072,
            };
            let mut book = FlatBook::new(cfg).expect("init FlatBook");
            book.set_auto_recenter(true);
            let mut risk = RiskGate::new(RiskConfig {
                min_price: 1,
                max_price: 1_000_000,
                reference_price: 100_000,
                max_collar_bps: 1_000, // +/- 10%
                max_order_qty: 10_000,
                max_order_notional: 50_000_000_000,
                max_open_orders: 0,
                max_abs_position: 0,
                max_msgs_per_window: 0,
                window_ns: 0,
            });
            let mut wal =
                WalWriter::open(&wal_path_engine, wal_mode, 65_536).expect("open WAL writer");

            let mut buf = [0u8; 64];
            let mut seq = 0u64;
            let mut risk_rejects = 0u64;
            let mut decode_errors = 0u64;

            while !done_engine.load(Ordering::Relaxed) {
                let (n, peer) = match engine_sock.recv_from(&mut buf) {
                    Ok(v) => v,
                    Err(ref e)
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            || e.kind() == std::io::ErrorKind::TimedOut =>
                    {
                        continue;
                    }
                    Err(_) => break,
                };
                if n != WIRE_FRAME_SIZE {
                    decode_errors += 1;
                    continue;
                }
                let frame: &[u8; WIRE_FRAME_SIZE] = buf[..WIRE_FRAME_SIZE].try_into().unwrap();
                let cmd = match WireCommand::decode(frame, verify_crc) {
                    Ok(c) => c,
                    Err(_) => {
                        decode_errors += 1;
                        continue;
                    }
                };
                seq += 1;
                if let Err(err) = wal.append(seq, &cmd) {
                    eprintln!("WAL append error: {err}");
                    break;
                }

                let mut sink = UdpAckSink {
                    sock: &engine_sock,
                    peer,
                    client_ts_ns: 0,
                    last_handle: OrderHandle::INVALID,
                    sent_ack: false,
                };

                match cmd {
                    WireCommand::Limit {
                        order_id,
                        price,
                        qty,
                        side,
                        tif,
                        stp,
                        owner_id,
                        client_ts_ns,
                        ..
                    } => {
                        sink.client_ts_ns = client_ts_ns;
                        if let Err(rej) =
                            risk.check_new_order(side, Some(Price(price)), qty, client_ts_ns)
                        {
                            risk_rejects += 1;
                            let wire = WireEvent::Reject {
                                seq,
                                id: order_id,
                                reason_code: rej as u8,
                                client_ts_ns,
                            };
                            let _ = engine_sock.send_to(&wire.encode(), peer);
                            continue;
                        }
                        let _ = book.submit_limit_ext(
                            Order {
                                id: OrderId(order_id),
                                side,
                                price: Price(price),
                                qty,
                            },
                            owner_id,
                            tif,
                            stp,
                            !handle_only,
                            &mut sink,
                        );
                    }
                    WireCommand::Market {
                        order_id,
                        qty,
                        side,
                        stp,
                        owner_id,
                        client_ts_ns,
                        ..
                    } => {
                        sink.client_ts_ns = client_ts_ns;
                        let _ = book.submit_market_ext(
                            OrderId(order_id),
                            side,
                            qty,
                            owner_id,
                            stp,
                            &mut sink,
                        );
                    }
                    WireCommand::CancelById {
                        order_id,
                        client_ts_ns,
                        ..
                    } => {
                        sink.client_ts_ns = client_ts_ns;
                        let _ = book.cancel_to_sink(OrderId(order_id), &mut sink);
                    }
                    WireCommand::CancelByHandle {
                        handle,
                        client_ts_ns,
                        ..
                    } => {
                        sink.client_ts_ns = client_ts_ns;
                        let _ = book.cancel_by_handle(handle, &mut sink);
                    }
                    WireCommand::ModifyById {
                        order_id,
                        new_price,
                        new_qty,
                        client_ts_ns,
                        ..
                    } => {
                        sink.client_ts_ns = client_ts_ns;
                        let _ = book.modify_to_sink(
                            OrderId(order_id),
                            new_qty,
                            Price(new_price),
                            &mut sink,
                        );
                    }
                    WireCommand::ModifyByHandle {
                        handle,
                        new_price,
                        new_qty,
                        client_ts_ns,
                        ..
                    } => {
                        sink.client_ts_ns = client_ts_ns;
                        let _ = book.modify_by_handle(handle, new_qty, Price(new_price), &mut sink);
                    }
                }
            }

            let wal_written = wal.finish().expect("flush WAL");
            (seq, risk_rejects, decode_errors, wal_written)
        })
        .expect("spawn engine");

    if let Some(c) = args.client_core {
        let _ = pin_thread_to_core(c);
    }

    let mut thrash = if args.cold_cache {
        vec![1u8; 16 * 1024 * 1024]
    } else {
        Vec::new()
    };

    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).expect("histogram");
    let total = args.warmup + args.count;
    let start = Instant::now();
    let mut recv_buf = [0u8; 64];
    let mut last_handle = OrderHandle::INVALID;
    let mut received = 0usize;

    // Drain note: we alternate insert (non-crossing) -> cancel (by handle or ID)
    // so the book stays bounded and every operation gets an exact reply.
    for i in 0..total {
        if args.cold_cache {
            for idx in (0..thrash.len()).step_by(64) {
                thrash[idx] = thrash[idx].wrapping_add(1);
            }
            std::hint::black_box(thrash[0]);
        }

        // Open-loop arrival schedule: scheduled_ns is fixed relative to `start`,
        // so any stall accumulates into real queueing delay (no coordinated omission).
        let scheduled_ns = if args.rate > 0 {
            (i as u128 * 1_000_000_000u128 / args.rate as u128) as u64
        } else {
            start.elapsed().as_nanos() as u64
        };
        if args.rate > 0 {
            // Pure spin wait avoids Windows' default ~15.6 ms timer-tick sleep overshoot
            // skewing the open-loop arrival schedule.
            while (start.elapsed().as_nanos() as u64) < scheduled_ns {
                std::hint::spin_loop();
            }
        }

        let cmd = if i % 2 == 1 && last_handle.is_valid() {
            if handle_only {
                WireCommand::CancelByHandle {
                    handle: last_handle,
                    symbol_id: 0,
                    client_ts_ns: scheduled_ns,
                }
            } else {
                WireCommand::CancelById {
                    order_id: i as u64, // cancels the limit sent at i - 1 (order_id = i)
                    symbol_id: 0,
                    client_ts_ns: scheduled_ns,
                }
            }
        } else {
            let side = if (i / 2) % 2 == 0 {
                Side::Bid
            } else {
                Side::Ask
            };
            let price = match side {
                Side::Bid => 99_950 - ((i as u64 / 4) % 50),
                Side::Ask => 100_050 + ((i as u64 / 4) % 50),
            };
            WireCommand::Limit {
                order_id: (i + 1) as u64,
                price,
                qty: 10,
                side,
                tif: TimeInForce::Gtc,
                stp: StpMode::None,
                symbol_id: 0,
                owner_id: 1,
                client_ts_ns: scheduled_ns,
            }
        };

        let bytes = cmd.encode();
        client_sock
            .send_to(&bytes, engine_addr)
            .expect("send udp command");

        match client_sock.recv_from(&mut recv_buf) {
            Ok((n, _)) if n == WIRE_FRAME_SIZE => {
                let frame: &[u8; WIRE_FRAME_SIZE] = recv_buf[..WIRE_FRAME_SIZE].try_into().unwrap();
                if let Ok(ev) = WireEvent::decode(frame, verify_crc) {
                    let now_ns = start.elapsed().as_nanos() as u64;
                    let rtt_ns = now_ns.saturating_sub(scheduled_ns);
                    if let WireEvent::Ack { handle, .. } = ev {
                        last_handle = handle;
                    }
                    if i >= args.warmup {
                        let _ = hist.record(rtt_ns.max(1));
                    }
                    received += 1;
                }
            }
            _ => {}
        }
        let _ = client_addr;
    }

    let elapsed_s = start.elapsed().as_secs_f64().max(1e-9);
    done.store(true, Ordering::Relaxed);
    let (seq, risk_rejects, decode_errors, wal_written) =
        engine_thread.join().expect("join engine");
    let _ = std::fs::remove_file(&wal_path);

    println!(
        "udp_t2t: mode={:?} handle_only={} verify_crc={} cold_cache={} rate={} count={} received={} elapsed_s={:.3} throughput_ops_s={:.0}",
        wal_mode,
        handle_only,
        verify_crc,
        args.cold_cache,
        args.rate,
        args.count,
        received,
        elapsed_s,
        total as f64 / elapsed_s
    );
    println!(
        "udp_t2t: [rtt_open_loop] p50={:.2}us p90={:.2}us p99={:.2}us p99.9={:.2}us p99.99={:.2}us max={:.2}us | engine_seq={} risk_rejects={} decode_errors={} wal_records={}",
        hist.value_at_quantile(0.50) as f64 / 1_000.0,
        hist.value_at_quantile(0.90) as f64 / 1_000.0,
        hist.value_at_quantile(0.99) as f64 / 1_000.0,
        hist.value_at_quantile(0.999) as f64 / 1_000.0,
        hist.value_at_quantile(0.9999) as f64 / 1_000.0,
        hist.max() as f64 / 1_000.0,
        seq,
        risk_rejects,
        decode_errors,
        wal_written
    );
}
