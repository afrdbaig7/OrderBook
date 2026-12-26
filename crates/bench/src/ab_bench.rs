//! Head-to-head A/B micro-benchmarks for FlatBook architectural improvements:
//! 1. Hash-indexed cancel (`OrderIdIndex`) vs. generation-checked `OrderHandle` (zero hash).
//! 2. `Vec<Event>` buffer vs. inline `NoopSink` (`EventSink` trait).
//! 3. Warm cache vs. 16 MiB LLC-thrash cold cache insert+cancel.

use std::hint::black_box;
use std::time::Duration;

use engine::{
    FlatBook, FlatBookConfig, NoopSink, Order, OrderHandle, OrderId, Price, Side, StpMode,
    TimeInForce,
};
use hdrhistogram::Histogram;

use crate::timer::{calibrate_tsc, start_tsc, stop_tsc};

const BASE_PRICE: u64 = 100_000;

fn run_ab_pair<F>(iters: usize, cycles_per_ns: f64, mut f: F) -> (f64, u64, u64, u64)
where
    F: FnMut(usize),
{
    let mut hist = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3).expect("hist");
    // Warmup
    for i in 0..10_000.min(iters / 10).max(1) {
        f(i);
    }

    let t0 = start_tsc().0;
    for i in 0..iters {
        f(i);
    }
    let t1 = stop_tsc().0;
    let batch_mean_ns = ((t1.saturating_sub(t0)) as f64 / iters as f64) / cycles_per_ns;

    let sample_n = iters.min(200_000);
    for i in 0..sample_n {
        let s = start_tsc().0;
        f(i);
        let e = stop_tsc().0;
        let ns = (((e.saturating_sub(s)) as f64) / cycles_per_ns) as u64;
        let _ = hist.record(ns.max(1));
    }

    (
        batch_mean_ns,
        hist.value_at_quantile(0.50),
        hist.value_at_quantile(0.99),
        hist.value_at_quantile(0.999),
    )
}

/// Runs and prints all A/B comparison tables using hardware invariant TSC.
pub fn run_ab_comparisons(iters: usize) {
    let cal = calibrate_tsc(Duration::from_millis(200)).expect("x86_64 TSC required");
    println!(
        "ab_bench: tsc_ghz={:.3} cycles_per_ns={:.3} empty_bracket_ns={:.2} iters={iters}",
        cal.tsc_ghz, cal.cycles_per_ns, cal.empty_bracket_ns
    );
    println!(
        "{:<42} {:>11} {:>9} {:>9} {:>9}",
        "Benchmark", "BatchMean", "p50", "p99", "p99.9"
    );
    println!("{}", "-".repeat(86));

    let cfg = FlatBookConfig {
        base_price: BASE_PRICE,
        tick_count: 512,
        max_orders: 4_096,
    };

    // 1A. Insert + Cancel via OrderIdIndex (SplitMix64 hash) + Vec<Event>
    {
        let mut book = FlatBook::new(cfg).unwrap();
        let mut events = Vec::with_capacity(book.worst_case_event_capacity());
        let mut id = 1u64;
        let (mean, p50, p99, p999) = run_ab_pair(iters, cal.cycles_per_ns, |_| {
            events.clear();
            let oid = OrderId(id);
            id += 1;
            let _ = black_box(book.submit_limit_into(
                Order {
                    id: oid,
                    side: Side::Bid,
                    price: Price(BASE_PRICE + 200),
                    qty: 10,
                },
                &mut events,
            ));
            let _ = black_box(book.cancel_into(oid, &mut events));
        });
        println!(
            "{:<42} {:>8.2} ns {:>6} ns {:>6} ns {:>6} ns",
            "insert+cancel (IdIndex + Vec<Event>)", mean, p50, p99, p999
        );
    }

    // 1B. Insert + Cancel via OrderIdIndex + inline NoopSink
    {
        let mut book = FlatBook::new(cfg).unwrap();
        let mut sink = NoopSink;
        let mut id = 1u64;
        let (mean, p50, p99, p999) = run_ab_pair(iters, cal.cycles_per_ns, |_| {
            let oid = OrderId(id);
            id += 1;
            let _ = black_box(book.submit_limit_to_sink(
                Order {
                    id: oid,
                    side: Side::Bid,
                    price: Price(BASE_PRICE + 200),
                    qty: 10,
                },
                &mut sink,
            ));
            let _ = black_box(book.cancel_to_sink(oid, &mut sink));
        });
        println!(
            "{:<42} {:>8.2} ns {:>6} ns {:>6} ns {:>6} ns",
            "insert+cancel (IdIndex + EventSink)", mean, p50, p99, p999
        );
    }

    // 1C. Insert + Cancel via OrderHandle (hash-free) + inline NoopSink
    {
        let mut book = FlatBook::new(cfg).unwrap();
        let mut sink = NoopSink;
        let mut id = 1u64;
        let (mean, p50, p99, p999) = run_ab_pair(iters, cal.cycles_per_ns, |_| {
            let oid = OrderId(id);
            id += 1;
            let handle: Option<OrderHandle> = book
                .submit_limit_ext(
                    Order {
                        id: oid,
                        side: Side::Bid,
                        price: Price(BASE_PRICE + 200),
                        qty: 10,
                    },
                    0,
                    TimeInForce::Gtc,
                    StpMode::None,
                    false,
                    &mut sink,
                )
                .unwrap();
            if let Some(h) = handle {
                black_box(book.cancel_by_handle(h, &mut sink));
            }
        });
        println!(
            "{:<42} {:>8.2} ns {:>6} ns {:>6} ns {:>6} ns",
            "insert+cancel (OrderHandle, no hash)", mean, p50, p99, p999
        );
    }

    // 2. Cold-cache (16 MiB LLC thrash between ops) handle-based insert+cancel
    {
        let mut book = FlatBook::new(cfg).unwrap();
        let mut sink = NoopSink;
        let mut thrash = vec![1u8; 16 * 1024 * 1024];
        let mut id = 1u64;
        let cold_iters = 5_000;
        let mut hist = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3).expect("hist");
        for step in 0..cold_iters {
            // Walk across 16 MiB with 64-byte stride to evict hot lines from L1/L2/L3.
            let mut acc = 0u8;
            for idx in (0..thrash.len()).step_by(64) {
                thrash[idx] = thrash[idx].wrapping_add(1);
                acc = acc.wrapping_add(thrash[idx]);
            }
            black_box(acc);

            let oid = OrderId(id);
            id += 1;
            let s = start_tsc().0;
            let handle = book
                .submit_limit_ext(
                    Order {
                        id: oid,
                        side: Side::Bid,
                        price: Price(BASE_PRICE + (step as u64 % 256)),
                        qty: 10,
                    },
                    0,
                    TimeInForce::Gtc,
                    StpMode::None,
                    false,
                    &mut sink,
                )
                .unwrap();
            if let Some(h) = handle {
                black_box(book.cancel_by_handle(h, &mut sink));
            }
            let e = stop_tsc().0;
            let ns = (((e.saturating_sub(s)) as f64) / cal.cycles_per_ns) as u64;
            let _ = hist.record(ns.max(1));
        }
        println!(
            "{:<42} {:>11} {:>6} ns {:>6} ns {:>6} ns",
            "insert+cancel (handle, 16MiB cold cache)",
            format!("n={cold_iters}"),
            hist.value_at_quantile(0.50),
            hist.value_at_quantile(0.99),
            hist.value_at_quantile(0.999)
        );
    }
}
