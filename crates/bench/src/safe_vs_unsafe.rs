//! Isolated empirical benchmark measuring the exact cycle cost of safe Rust
//! bounds checking (`& 63` masked indexing) vs. `unsafe get_unchecked`.
//!
//! `crates/engine` remains 100% `#![forbid(unsafe_code)]`; this comparison lives
//! strictly inside `crates/bench` to quantify the real cost of memory safety on
//! `FlatBook`'s exact hot-path layout (`[Level; 512]`, `[u64; 8]`, `Slot` arena).

use std::hint::black_box;
use std::time::Duration;

use hdrhistogram::Histogram;

use crate::timer::{calibrate_tsc, start_tsc, stop_tsc};

const TICKS: usize = 512;
const WORDS: usize = 8;

#[repr(C, align(32))]
#[derive(Clone, Copy, Default)]
struct BenchLevel {
    total_qty: u64,
    order_count: u32,
    head: u32,
    tail: u32,
    _pad: [u8; 12],
}

#[derive(Clone)]
struct SafeKernel {
    levels: Box<[BenchLevel]>,
    words: [u64; WORDS],
    summary: u64,
}

impl SafeKernel {
    fn new() -> Self {
        Self {
            levels: vec![BenchLevel::default(); TICKS].into_boxed_slice(),
            words: [0u64; WORDS],
            summary: 0,
        }
    }

    #[inline(never)]
    fn step_masked(&mut self, tick: usize, qty: u64) -> usize {
        let t = tick & (TICKS - 1);
        let w = (t >> 6) & (WORDS - 1);
        let b = t & 63;
        self.levels[t].total_qty = self.levels[t].total_qty.wrapping_add(qty);
        self.levels[t].order_count = self.levels[t].order_count.wrapping_add(1);
        self.words[w] |= 1u64 << b;
        self.summary |= 1u64 << w;

        let best_w = (self.summary.trailing_zeros() as usize) & (WORDS - 1);
        let best_b = self.words[best_w].trailing_zeros() as usize;

        self.levels[t].total_qty = self.levels[t].total_qty.wrapping_sub(qty);
        self.levels[t].order_count = self.levels[t].order_count.wrapping_sub(1);
        self.words[w] &= !(1u64 << b);
        if self.words[w] == 0 {
            self.summary &= !(1u64 << w);
        }
        best_w * 64 + best_b
    }

    #[inline(never)]
    fn step_unchecked(&mut self, tick: usize, qty: u64) -> usize {
        // SAFETY: caller masks `tick` into `[0, TICKS)`, so `w < WORDS` and `t < TICKS`.
        unsafe {
            let t = tick & (TICKS - 1);
            let w = t >> 6;
            let b = t & 63;
            let lvl = self.levels.get_unchecked_mut(t);
            lvl.total_qty = lvl.total_qty.wrapping_add(qty);
            lvl.order_count = lvl.order_count.wrapping_add(1);
            *self.words.get_unchecked_mut(w) |= 1u64 << b;
            self.summary |= 1u64 << w;

            let best_w = self.summary.trailing_zeros() as usize;
            let best_b = self.words.get_unchecked(best_w).trailing_zeros() as usize;

            let lvl2 = self.levels.get_unchecked_mut(t);
            lvl2.total_qty = lvl2.total_qty.wrapping_sub(qty);
            lvl2.order_count = lvl2.order_count.wrapping_sub(1);
            let word = self.words.get_unchecked_mut(w);
            *word &= !(1u64 << b);
            if *word == 0 {
                self.summary &= !(1u64 << w);
            }
            best_w * 64 + best_b
        }
    }
}

/// Summary stats for a single kernel variant.
#[derive(Clone, Copy, Debug)]
pub struct KernelStat {
    pub batch_mean_ns: f64,
    pub p50_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
}

/// Measures `SafeMasked` vs. `UnsafeUnchecked` on the exact same instruction loop.
pub fn run_safe_vs_unsafe(iters: usize) -> (f64, KernelStat, KernelStat) {
    let cal = calibrate_tsc(Duration::from_millis(150)).expect("x86_64 TSC required");

    let mut safe_k = SafeKernel::new();
    let mut unsafe_k = SafeKernel::new();

    // Warmup
    for i in 0..50_000 {
        black_box(safe_k.step_masked(i, 10));
        black_box(unsafe_k.step_unchecked(i, 10));
    }

    let measure = |k: &mut SafeKernel, checked: bool| -> KernelStat {
        let t0 = start_tsc().0;
        for i in 0..iters {
            if checked {
                black_box(k.step_masked(i.wrapping_mul(37), 10));
            } else {
                black_box(k.step_unchecked(i.wrapping_mul(37), 10));
            }
        }
        let t1 = stop_tsc().0;
        let batch_mean_ns = ((t1.saturating_sub(t0)) as f64 / iters as f64) / cal.cycles_per_ns;

        let mut hist = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3).expect("hist");
        let samples = iters.min(200_000);
        for i in 0..samples {
            let s = start_tsc().0;
            if checked {
                black_box(k.step_masked(i.wrapping_mul(37), 10));
            } else {
                black_box(k.step_unchecked(i.wrapping_mul(37), 10));
            }
            let e = stop_tsc().0;
            let ns = (((e.saturating_sub(s)) as f64) / cal.cycles_per_ns) as u64;
            let _ = hist.record(ns.max(1));
        }

        KernelStat {
            batch_mean_ns,
            p50_ns: hist.value_at_quantile(0.50),
            p99_ns: hist.value_at_quantile(0.99),
            p999_ns: hist.value_at_quantile(0.999),
        }
    };

    let safe_stat = measure(&mut safe_k, true);
    let unsafe_stat = measure(&mut unsafe_k, false);
    (cal.empty_bracket_ns, safe_stat, unsafe_stat)
}
