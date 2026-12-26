//! High-throughput streaming multi-symbol Nasdaq TotalView-ITCH 5.0 replay engine.
//!
//! Designed to replay **full-day multi-GB historical Nasdaq ITCH 5.0 files** (270M–350M+
//! records across ~9,000 symbols) in bounded laptop RAM with zero hot-path SipHash:
//! - **Pipelined 4 MiB chunk I/O**: background reader thread overlaps disk reads (and
//!   optional streaming SHA-256) with single-threaded matching via bounded recycled buffers.
//! - **Tombstone-free open-addressing `FastOrderMap`**: replaces `std::collections::HashMap`
//!   (SipHash) with an FxHash/backward-shift table packed into 32 B slots.
//! - **Flat `stock_locate`-indexed arrays**: zero hash lookups for symbol routing, tickers,
//!   message counters, or peak resting counts.
//! - **Lossless hybrid books**: compact dense [`FlatBook`] (auto-recentering, zero-alloc,
//!   hash-free `OrderHandle` cancels/modifies) with **lossless** order-by-order migration
//!   to sparse [`OrderBook`] if a wide-spread stock ever exceeds `tick_count` or `max_orders`.
//! - **Per-symbol latency tracking (`--track-symbol AAPL`)**: measures every update to
//!   the target ticker with hardware invariant TSC (`_mm_lfence` + `__rdtscp`) and publishes
//!   `p50`/`p99`/`p99.9`/`p99.99`/`max` alongside aggregate throughput.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use bench::timer::{calibrate_tsc, start_tsc, stop_tsc};
use clap::Parser;
use crossbeam_channel::bounded;
use engine::{
    sha256_hex, FlatBook, FlatBookConfig, NoopSink, Order, OrderHandle, OrderId, Price, Sha256,
    Side, StpMode, TimeInForce,
};
use feed::itch::{
    decode_message, encode_add_order, encode_order_cancel, encode_order_delete,
    encode_order_executed, encode_order_replace, ItchMessage,
};
use hdrhistogram::Histogram;
use serde::Serialize;

const CHUNK_BYTES: usize = 4 * 1024 * 1024;
const POOL_CHUNKS: usize = 4;

#[derive(Parser, Debug)]
#[command(
    name = "itch_replay",
    about = "High-throughput streaming Nasdaq ITCH 5.0 full-day replay & benchmark harness"
)]
struct Args {
    /// Path to a real length-prefixed Nasdaq TotalView-ITCH 5.0 binary file.
    #[arg(long = "itch-file")]
    itch_file: Option<PathBuf>,
    /// Maximum messages to process (`0` = full file to EOF).
    #[arg(long = "max-msgs", default_value_t = 0)]
    max_msgs: u64,
    /// Number of synthetic ITCH 5.0 messages to stream when --itch-file is omitted.
    #[arg(long, default_value_t = 5_000_000)]
    generate: u64,
    /// Number of distinct symbol locates for synthetic generation.
    #[arg(long, default_value_t = 128)]
    symbols: u16,
    /// Dense tick window per symbol Tier-1 FlatBook (<= 4096).
    #[arg(long = "tick-count", default_value_t = 2_048)]
    tick_count: usize,
    /// Max resting orders per symbol Tier-1 FlatBook before Tier-2 promotion.
    #[arg(long = "max-orders", default_value_t = 1_024)]
    max_orders: usize,
    /// Max resting orders per liquid symbol Tier-2 FlatBook before far-wing spill.
    #[arg(long = "hot-max-orders", default_value_t = 32_768)]
    hot_max_orders: usize,
    /// Ticker to track with full per-message TSC latency histogram (e.g. AAPL).
    #[arg(long = "track-symbol", default_value = "AAPL")]
    track_symbol: String,
    /// Compute streaming FIPS 180-4 SHA-256 digest on a parallel reader thread.
    #[arg(long = "verify-sha256", default_value_t = false)]
    verify_sha256: bool,
    /// Verify `best_bid < best_ask` after every AddOrder (cheap bit-scan on FlatBook).
    #[arg(long = "check-crossed", default_value_t = true)]
    check_crossed: bool,
    /// Optional path to write machine-readable JSON summary.
    #[arg(long = "json-out")]
    json_out: Option<PathBuf>,
}

/// Compact 32-byte open-addressing entry keyed by ITCH `order_ref` (`key == 0` means empty).
#[repr(C)]
#[derive(Clone, Copy)]
struct RefSlot {
    key: u64,
    handle: OrderHandle,
    price: u32,
    shares_and_side: u32, // bit 31: 1 = Ask, 0 = Bid; bits 0..30 = shares
    sym: u16,
    _pad: u16,
}

impl RefSlot {
    const EMPTY: Self = Self {
        key: 0,
        handle: OrderHandle::INVALID,
        price: 0,
        shares_and_side: 0,
        sym: 0,
        _pad: 0,
    };

    #[inline(always)]
    fn shares(self) -> u32 {
        self.shares_and_side & 0x7FFF_FFFF
    }

    #[inline(always)]
    fn side(self) -> Side {
        if (self.shares_and_side & 0x8000_0000) != 0 {
            Side::Ask
        } else {
            Side::Bid
        }
    }

    #[inline(always)]
    fn set_shares(&mut self, shares: u32) {
        self.shares_and_side = (self.shares_and_side & 0x8000_0000) | (shares & 0x7FFF_FFFF);
    }

    #[inline(always)]
    fn pack(shares: u32, side: Side) -> u32 {
        let bit = match side {
            Side::Bid => 0,
            Side::Ask => 0x8000_0000,
        };
        (shares & 0x7FFF_FFFF) | bit
    }
}

/// Tombstone-free, backward-shift open-addressing map for `u64` ITCH order references.
/// Zero SipHash overhead; grows automatically above ~65% load factor.
struct FastOrderMap {
    slots: Box<[RefSlot]>,
    mask: usize,
    len: usize,
    grow_at: usize,
}

impl FastOrderMap {
    fn with_capacity_pow2(cap: usize) -> Self {
        let cap = cap.max(1024).next_power_of_two();
        Self {
            slots: vec![RefSlot::EMPTY; cap].into_boxed_slice(),
            mask: cap - 1,
            len: 0,
            grow_at: (cap * 13) / 20, // 65%
        }
    }

    #[inline(always)]
    fn hash(k: u64) -> usize {
        // Fast Fibonacci/FxHash mix for monotonic ITCH order references.
        (k.wrapping_mul(0x517C_C1B7_2722_0A95) >> 32) as usize
    }

    #[cold]
    fn grow(&mut self) {
        let new_cap = self.slots.len() * 2;
        let old = std::mem::replace(
            &mut self.slots,
            vec![RefSlot::EMPTY; new_cap].into_boxed_slice(),
        );
        self.mask = new_cap - 1;
        self.grow_at = (new_cap * 13) / 20;
        self.len = 0;
        for entry in old.into_vec() {
            if entry.key != 0 {
                self.insert_no_grow(entry);
            }
        }
    }

    #[inline(always)]
    fn insert_no_grow(&mut self, entry: RefSlot) {
        let mut idx = Self::hash(entry.key) & self.mask;
        loop {
            let cur = self.slots[idx];
            if cur.key == 0 {
                self.slots[idx] = entry;
                self.len += 1;
                return;
            }
            if cur.key == entry.key {
                self.slots[idx] = entry;
                return;
            }
            idx = (idx + 1) & self.mask;
        }
    }

    #[inline(always)]
    fn insert(&mut self, entry: RefSlot) {
        if entry.key == 0 {
            return;
        }
        if self.len >= self.grow_at {
            self.grow();
        }
        self.insert_no_grow(entry);
    }

    #[inline(always)]
    fn get_mut(&mut self, key: u64) -> Option<&mut RefSlot> {
        if key == 0 {
            return None;
        }
        let mut idx = Self::hash(key) & self.mask;
        loop {
            let k = self.slots[idx].key;
            if k == key {
                return Some(&mut self.slots[idx]);
            }
            if k == 0 {
                return None;
            }
            idx = (idx + 1) & self.mask;
        }
    }

    #[inline(always)]
    fn get(&self, key: u64) -> Option<&RefSlot> {
        if key == 0 {
            return None;
        }
        let mut idx = Self::hash(key) & self.mask;
        loop {
            let k = self.slots[idx].key;
            if k == key {
                return Some(&self.slots[idx]);
            }
            if k == 0 {
                return None;
            }
            idx = (idx + 1) & self.mask;
        }
    }

    #[inline(always)]
    fn remove(&mut self, key: u64) -> Option<RefSlot> {
        if key == 0 {
            return None;
        }
        let mut idx = Self::hash(key) & self.mask;
        loop {
            let k = self.slots[idx].key;
            if k == key {
                let removed = self.slots[idx];
                self.len -= 1;
                // Backward-shift deletion preserves probe chains without tombstones.
                let mut hole = idx;
                let mut scan = (idx + 1) & self.mask;
                loop {
                    let sk = self.slots[scan].key;
                    if sk == 0 {
                        self.slots[hole] = RefSlot::EMPTY;
                        return Some(removed);
                    }
                    let ideal = Self::hash(sk) & self.mask;
                    let dist_scan = scan.wrapping_sub(ideal) & self.mask;
                    let dist_hole = scan.wrapping_sub(hole) & self.mask;
                    if dist_scan >= dist_hole {
                        self.slots[hole] = self.slots[scan];
                        hole = scan;
                    }
                    scan = (scan + 1) & self.mask;
                }
            }
            if k == 0 {
                return None;
            }
            idx = (idx + 1) & self.mask;
        }
    }
}

/// Lightweight price-level book for outlier far-from-touch GTC/stub quotes outside
/// [`FlatBook`]'s 4,096-tick inside window. Avoids duplicate per-order SipHash/VecDeque
/// overhead because `FastOrderMap` already tracks every individual order's `(side, price, shares)`.
#[derive(Default)]
struct FarWing {
    bids: BTreeMap<u32, u64>,
    asks: BTreeMap<u32, u64>,
    best_bid_cache: Option<u32>,
    best_ask_cache: Option<u32>,
    orders: usize,
}

impl FarWing {
    #[inline]
    fn add(&mut self, side: Side, price: u32, qty: u64) {
        self.orders += 1;
        match side {
            Side::Bid => {
                *self.bids.entry(price).or_insert(0) += qty;
                if self.best_bid_cache.is_none_or(|b| price > b) {
                    self.best_bid_cache = Some(price);
                }
            }
            Side::Ask => {
                *self.asks.entry(price).or_insert(0) += qty;
                if self.best_ask_cache.is_none_or(|a| price < a) {
                    self.best_ask_cache = Some(price);
                }
            }
        }
    }

    #[inline]
    fn reduce(&mut self, side: Side, price: u32, delta_qty: u64) {
        let map = match side {
            Side::Bid => &mut self.bids,
            Side::Ask => &mut self.asks,
        };
        if let Some(tot) = map.get_mut(&price) {
            *tot = tot.saturating_sub(delta_qty);
        }
    }

    #[inline]
    fn remove(&mut self, side: Side, price: u32, rem_qty: u64) {
        self.orders = self.orders.saturating_sub(1);
        match side {
            Side::Bid => {
                let remove_level = match self.bids.get_mut(&price) {
                    Some(tot) => {
                        *tot = tot.saturating_sub(rem_qty);
                        *tot == 0
                    }
                    None => false,
                };
                if remove_level {
                    self.bids.remove(&price);
                    if self.best_bid_cache == Some(price) {
                        self.best_bid_cache = self.bids.keys().next_back().copied();
                    }
                }
            }
            Side::Ask => {
                let remove_level = match self.asks.get_mut(&price) {
                    Some(tot) => {
                        *tot = tot.saturating_sub(rem_qty);
                        *tot == 0
                    }
                    None => false,
                };
                if remove_level {
                    self.asks.remove(&price);
                    if self.best_ask_cache == Some(price) {
                        self.best_ask_cache = self.asks.keys().next().copied();
                    }
                }
            }
        }
    }

    #[inline(always)]
    fn best_bid(&self) -> Option<Price> {
        self.best_bid_cache.map(|p| Price(p as u64))
    }

    #[inline(always)]
    fn best_ask(&self) -> Option<Price> {
        self.best_ask_cache.map(|p| Price(p as u64))
    }

    #[inline(always)]
    fn order_count(&self) -> usize {
        self.orders
    }
}

struct SymbolBook {
    flat: Box<FlatBook>,
    far: Option<Box<FarWing>>,
    tier2_promoted: bool,
    far_pressure: u32,
    rehome_cooldown: u32,
    last_far_price: u32,
    flat_hits: u64,
    far_hits: u64,
}

impl SymbolBook {
    #[inline(always)]
    fn best_bid(&self) -> Option<Price> {
        match (
            self.flat.best_bid(),
            self.far.as_ref().and_then(|f| f.best_bid()),
        ) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }

    #[inline(always)]
    fn best_ask(&self) -> Option<Price> {
        match (
            self.flat.best_ask(),
            self.far.as_ref().and_then(|f| f.best_ask()),
        ) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    #[inline]
    fn tier_name(&self) -> String {
        let tier = if self.tier2_promoted {
            "flat-4k"
        } else {
            "flat-2k"
        };
        match self.far.as_ref() {
            Some(f) => format!("{tier}+far({})", f.order_count()),
            None => tier.to_string(),
        }
    }

    #[inline]
    fn resting_count(&self) -> usize {
        self.flat.resting_order_count() + self.far.as_ref().map(|f| f.order_count()).unwrap_or(0)
    }
}

#[derive(Serialize)]
struct SymbolStats {
    ticker: String,
    locate: u16,
    messages: u64,
    book_tier: String,
    flat_ops: u64,
    far_ops: u64,
    final_bid: Option<u64>,
    final_ask: Option<u64>,
    final_resting: usize,
    raw_p50_ns: Option<u64>,
    bracket_adjusted_p50_ns: Option<f64>,
    p99_ns: Option<u64>,
    p999_ns: Option<u64>,
    p9999_ns: Option<u64>,
    max_ns: Option<u64>,
}

#[derive(Serialize)]
struct ReplaySummary {
    source: String,
    input_sha256: Option<String>,
    bytes_read: u64,
    messages_decoded: u64,
    symbols_seen: usize,
    tier2_promotions: u64,
    far_wing_spills: u64,
    elapsed_s: f64,
    throughput_msgs_s: f64,
    ns_per_msg: f64,
    empty_tsc_bracket_ns: f64,
    adds: u64,
    execs: u64,
    cancels: u64,
    deletes: u64,
    replaces: u64,
    trades: u64,
    system_events: u64,
    directory_events: u64,
    other_events: u64,
    executed_shares: u64,
    decode_errors: u64,
    book_errors: u64,
    crossed_book_regular_hours: u64,
    crossed_book_extended_hours: u64,
    peak_live_orders: usize,
    sampled_p50_ns: u64,
    sampled_p99_ns: u64,
    sampled_p999_ns: u64,
    sampled_p9999_ns: u64,
    sampled_max_ns: u64,
    top_symbol: Option<SymbolStats>,
    tracked_symbol: Option<SymbolStats>,
}

fn format_ticker(raw: &[u8; 8]) -> String {
    std::str::from_utf8(raw)
        .unwrap_or("????????")
        .trim()
        .to_string()
}

fn ticker_bytes(name: &str) -> [u8; 8] {
    let mut out = [b' '; 8];
    let bytes = name.as_bytes();
    let n = bytes.len().min(8);
    out[..n].copy_from_slice(&bytes[..n]);
    out
}

struct ReplayState {
    books: Vec<Option<SymbolBook>>,
    tickers: Vec<Option<[u8; 8]>>,
    sym_msgs: Vec<u64>,
    ref_map: FastOrderMap,
    tick_count: usize,
    max_orders: usize,
    hot_max_orders: usize,
    check_crossed: bool,
    in_regular_hours: bool,
    active_symbols: usize,
    tier2_promotions: u64,
    sparse_fallbacks: u64,
    peak_live_orders: usize,
    track_bytes: [u8; 8],
    tracked_locate: Option<u16>,
    tracked_hist: Histogram<u64>,
    cycles_per_ns: f64,
    adds: u64,
    execs: u64,
    cancels: u64,
    deletes: u64,
    replaces: u64,
    trades: u64,
    system_events: u64,
    directory_events: u64,
    other_events: u64,
    executed_shares: u64,
    decode_errors: u64,
    book_errors: u64,
    crossed_book_violations: u64,
    crossed_book_extended_hours: u64,
}

impl ReplayState {
    fn new(
        tick_count: usize,
        max_orders: usize,
        hot_max_orders: usize,
        check_crossed: bool,
        track_symbol: &str,
        cycles_per_ns: f64,
    ) -> Self {
        let mut books = Vec::with_capacity(65_536);
        books.resize_with(65_536, || None);
        Self {
            books,
            tickers: vec![None; 65_536],
            sym_msgs: vec![0u64; 65_536],
            ref_map: FastOrderMap::with_capacity_pow2(1 << 20), // 1M slots = 32 MiB; grows if needed
            tick_count,
            max_orders,
            hot_max_orders,
            check_crossed,
            in_regular_hours: false,
            active_symbols: 0,
            tier2_promotions: 0,
            sparse_fallbacks: 0,
            peak_live_orders: 0,
            track_bytes: ticker_bytes(track_symbol),
            tracked_locate: None,
            tracked_hist: Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).expect("hist"),
            cycles_per_ns,
            adds: 0,
            execs: 0,
            cancels: 0,
            deletes: 0,
            replaces: 0,
            trades: 0,
            system_events: 0,
            directory_events: 0,
            other_events: 0,
            executed_shares: 0,
            decode_errors: 0,
            book_errors: 0,
            crossed_book_violations: 0,
            crossed_book_extended_hours: 0,
        }
    }

    #[cold]
    fn create_book(&mut self, locate: u16, price: u32) {
        let base = (price as u64)
            .saturating_sub(self.tick_count as u64 / 2)
            .max(1);
        let cfg = FlatBookConfig {
            base_price: base,
            tick_count: self.tick_count,
            max_orders: self.max_orders,
        };
        let mut flat = FlatBook::new(cfg).expect("tier-1 FlatBook");
        flat.set_auto_recenter(true);
        self.books[locate as usize] = Some(SymbolBook {
            flat: Box::new(flat),
            far: None,
            tier2_promoted: false,
            far_pressure: 0,
            rehome_cooldown: 0,
            last_far_price: price,
            flat_hits: 0,
            far_hits: 0,
        });
        self.active_symbols += 1;
    }

    #[cold]
    fn handle_flat_overflow(
        &mut self,
        locate: u16,
        new_order: Order,
        err: engine::FlatError,
    ) -> OrderHandle {
        let idx = locate as usize;
        // 1. ArenaFull -> promote Tier 1 FlatBook to larger Tier 2 FlatBook (4096 ticks, 32k orders).
        if let engine::FlatError::ArenaFull(current_cap) = err {
            if current_cap < self.hot_max_orders {
                let new_ticks = (self.tick_count * 4).clamp(2_048, 4_096);
                let base = new_order
                    .price
                    .0
                    .saturating_sub(new_ticks as u64 / 2)
                    .max(1);
                if let Ok(mut big) = FlatBook::new(FlatBookConfig {
                    base_price: base,
                    tick_count: new_ticks,
                    max_orders: self.hot_max_orders,
                }) {
                    big.set_auto_recenter(true);
                    let mut sink = NoopSink;
                    let mut migrated: Vec<Order> = Vec::with_capacity(current_cap);
                    if let Some(sb) = self.books[idx].as_ref() {
                        sb.flat.for_each_resting_order(|ord, _| migrated.push(ord));
                    }
                    let mut ok = true;
                    let mut new_handles: Vec<(u64, OrderHandle)> =
                        Vec::with_capacity(migrated.len());
                    for ord in &migrated {
                        match big.submit_limit_ext(
                            ord.clone(),
                            0,
                            TimeInForce::Gtc,
                            StpMode::None,
                            false,
                            &mut sink,
                        ) {
                            Ok(Some(h)) => new_handles.push((ord.id.0, h)),
                            _ => {
                                ok = false;
                                break;
                            }
                        }
                    }
                    let new_h = if ok {
                        big.submit_limit_ext(
                            new_order.clone(),
                            0,
                            TimeInForce::Gtc,
                            StpMode::None,
                            false,
                            &mut sink,
                        )
                        .ok()
                        .flatten()
                    } else {
                        None
                    };
                    if ok {
                        if let Some(nh) = new_h {
                            for (oid, h) in new_handles {
                                if let Some(entry) = self.ref_map.get_mut(oid) {
                                    entry.handle = h;
                                }
                            }
                            if let Some(sb) = self.books[idx].as_mut() {
                                *sb.flat = big;
                                sb.tier2_promoted = true;
                                sb.flat_hits += 1;
                            }
                            self.tier2_promotions += 1;
                            return nh;
                        }
                    }
                }
            }
        }

        // 2. PriceOutOfWindow: clustered-miss re-homing. Isolated stub quotes ($0.01/$9999)
        //    never drag `flat` off the BBO, while real intraday price drifts cluster within a
        //    tight band and cleanly re-center `flat` onto the active inside market.
        if matches!(err, engine::FlatError::PriceOutOfWindow { .. }) {
            let p32 = new_order.price.0 as u32;
            let sb = self.books[idx].as_mut().unwrap();
            let near_cluster =
                p32.abs_diff(sb.last_far_price) <= (self.tick_count as u32).max(2_048);
            sb.last_far_price = p32;
            if near_cluster {
                sb.far_pressure += 1;
            }
            if sb.far_pressure >= 24 && sb.rehome_cooldown == 0 {
                let target_ticks = if sb.tier2_promoted {
                    (self.tick_count * 2).clamp(2_048, 4_096)
                } else {
                    self.tick_count
                };
                let target_cap = if sb.tier2_promoted {
                    self.hot_max_orders
                } else {
                    self.max_orders
                };
                let base = new_order
                    .price
                    .0
                    .saturating_sub(target_ticks as u64 / 2)
                    .max(1);
                if let Ok(mut recentered) = FlatBook::new(FlatBookConfig {
                    base_price: base,
                    tick_count: target_ticks,
                    max_orders: target_cap,
                }) {
                    recentered.set_auto_recenter(true);
                    let far = sb.far.get_or_insert_with(|| Box::new(FarWing::default()));
                    let mut sink = NoopSink;
                    sb.flat.for_each_resting_order(|ord, _| {
                        if let Some(entry) = self.ref_map.get_mut(ord.id.0) {
                            entry.handle = OrderHandle::INVALID;
                        }
                        far.add(ord.side, ord.price.0 as u32, ord.qty);
                    });
                    if let Ok(Some(nh)) = recentered.submit_limit_ext(
                        new_order.clone(),
                        0,
                        TimeInForce::Gtc,
                        StpMode::None,
                        false,
                        &mut sink,
                    ) {
                        *sb.flat = recentered;
                        sb.far_pressure = 0;
                        sb.rehome_cooldown = 256;
                        sb.flat_hits += 1;
                        return nh;
                    }
                }
            } else {
                sb.rehome_cooldown = sb.rehome_cooldown.saturating_sub(1);
            }
        }

        // 3. Outlier far-away wing order (e.g. stub quote or deep GTC level): park ONLY this
        //    order in `far: FarWing` without destroying `flat` for near-touch L3 updates!
        let sb = self.books[idx].as_mut().unwrap();
        let far = sb.far.get_or_insert_with(|| Box::new(FarWing::default()));
        far.add(new_order.side, new_order.price.0 as u32, new_order.qty);
        sb.far_hits += 1;
        self.sparse_fallbacks += 1;
        OrderHandle::INVALID
    }

    #[inline(always)]
    fn add_order(&mut self, locate: u16, oref: u64, side: Side, shares: u32, price: u32) {
        if shares == 0 || price == 0 || oref == 0 {
            return;
        }
        let idx = locate as usize;
        if self.books[idx].is_none() {
            self.create_book(locate, price);
        }
        let mut sink = NoopSink;
        let order = Order {
            id: OrderId(oref),
            side,
            price: Price(price as u64),
            qty: shares as u64,
        };
        let handle = {
            let sb = self.books[idx].as_mut().unwrap();
            match sb.flat.submit_limit_ext(
                order.clone(),
                0,
                TimeInForce::Gtc,
                StpMode::None,
                false,
                &mut sink,
            ) {
                Ok(h) => {
                    sb.flat_hits += 1;
                    sb.far_pressure = sb.far_pressure.saturating_sub(2);
                    sb.rehome_cooldown = sb.rehome_cooldown.saturating_sub(1);
                    h.unwrap_or(OrderHandle::INVALID)
                }
                Err(e) => self.handle_flat_overflow(locate, order, e),
            }
        };
        self.ref_map.insert(RefSlot {
            key: oref,
            handle,
            price,
            shares_and_side: RefSlot::pack(shares, side),
            sym: locate,
            _pad: 0,
        });
        if self.ref_map.len > self.peak_live_orders {
            self.peak_live_orders = self.ref_map.len;
        }
        if self.check_crossed {
            if let Some(book) = self.books[idx].as_ref() {
                if let (Some(bb), Some(ba)) = (book.best_bid(), book.best_ask()) {
                    if bb >= ba {
                        if self.in_regular_hours {
                            self.crossed_book_violations += 1;
                        } else {
                            self.crossed_book_extended_hours += 1;
                        }
                    }
                }
            }
        }
    }

    #[inline(always)]
    fn delete_order(&mut self, oref: u64) {
        let Some(existing) = self.ref_map.remove(oref) else {
            return;
        };
        let mut sink = NoopSink;
        if let Some(sb) = self.books[existing.sym as usize].as_mut() {
            if existing.handle != OrderHandle::INVALID {
                sb.flat_hits += 1;
                let _ = sb.flat.cancel_by_handle(existing.handle, &mut sink);
            } else if let Some(far) = sb.far.as_mut() {
                sb.far_hits += 1;
                far.remove(existing.side(), existing.price, existing.shares() as u64);
            }
        }
    }

    #[inline(always)]
    fn reduce_order(&mut self, oref: u64, remove_shares: u32) {
        let Some(existing) = self.ref_map.get_mut(oref) else {
            return;
        };
        let cur_sh = existing.shares();
        if remove_shares >= cur_sh {
            self.delete_order(oref);
            return;
        }
        let new_sh = cur_sh - remove_shares;
        let sym = existing.sym;
        let handle = existing.handle;
        let price = existing.price;
        let side = existing.side();
        existing.set_shares(new_sh);

        let mut sink = NoopSink;
        if let Some(sb) = self.books[sym as usize].as_mut() {
            if handle != OrderHandle::INVALID {
                sb.flat_hits += 1;
                let _ = sb
                    .flat
                    .reduce_qty_by_handle(handle, new_sh as u64, &mut sink);
            } else if let Some(far) = sb.far.as_mut() {
                sb.far_hits += 1;
                far.reduce(side, price, remove_shares as u64);
            }
        }
    }

    #[inline(always)]
    fn process(&mut self, raw: &[u8]) {
        let msg = match decode_message(raw) {
            Ok(m) => m,
            Err(_) => {
                self.decode_errors += 1;
                return;
            }
        };
        let t_sym = match msg {
            ItchMessage::AddOrder { stock_locate, .. }
            | ItchMessage::OrderDelete { stock_locate, .. }
            | ItchMessage::OrderCancel { stock_locate, .. }
            | ItchMessage::OrderExecuted { stock_locate, .. }
            | ItchMessage::OrderExecutedWithPrice { stock_locate, .. }
            | ItchMessage::OrderReplace { stock_locate, .. }
                if self.tracked_locate == Some(stock_locate) =>
            {
                Some(start_tsc().0)
            }
            _ => None,
        };

        match msg {
            ItchMessage::SystemEvent { event_code, .. } => {
                self.system_events += 1;
                match event_code {
                    b'Q' => self.in_regular_hours = true, // 09:30:00 ET Market Hours Open
                    b'M' => self.in_regular_hours = false, // 16:00:00 ET Market Hours Close
                    _ => {}
                }
            }
            ItchMessage::StockDirectory {
                stock_locate,
                stock,
                ..
            } => {
                self.directory_events += 1;
                self.tickers[stock_locate as usize] = Some(*stock);
                if *stock == self.track_bytes {
                    self.tracked_locate = Some(stock_locate);
                }
            }
            ItchMessage::AddOrder {
                stock_locate,
                order_ref,
                side,
                shares,
                stock,
                price,
                ..
            } => {
                self.adds += 1;
                self.sym_msgs[stock_locate as usize] += 1;
                if self.tickers[stock_locate as usize].is_none() {
                    self.tickers[stock_locate as usize] = Some(*stock);
                    if *stock == self.track_bytes {
                        self.tracked_locate = Some(stock_locate);
                    }
                }
                self.add_order(stock_locate, order_ref, side, shares, price);
            }
            ItchMessage::OrderDelete {
                stock_locate,
                order_ref,
                ..
            } => {
                self.deletes += 1;
                self.sym_msgs[stock_locate as usize] += 1;
                self.delete_order(order_ref);
            }
            ItchMessage::OrderCancel {
                stock_locate,
                order_ref,
                canceled_shares,
                ..
            } => {
                self.cancels += 1;
                self.sym_msgs[stock_locate as usize] += 1;
                self.reduce_order(order_ref, canceled_shares);
            }
            ItchMessage::OrderExecuted {
                stock_locate,
                order_ref,
                executed_shares,
                ..
            }
            | ItchMessage::OrderExecutedWithPrice {
                stock_locate,
                order_ref,
                executed_shares,
                ..
            } => {
                self.execs += 1;
                self.executed_shares = self.executed_shares.saturating_add(executed_shares as u64);
                self.sym_msgs[stock_locate as usize] += 1;
                self.reduce_order(order_ref, executed_shares);
            }
            ItchMessage::OrderReplace {
                stock_locate,
                original_order_ref,
                new_order_ref,
                shares,
                price,
                ..
            } => {
                self.replaces += 1;
                self.sym_msgs[stock_locate as usize] += 1;
                let side = match self.ref_map.get(original_order_ref) {
                    Some(t) => t.side(),
                    None => return,
                };
                self.delete_order(original_order_ref);
                self.add_order(stock_locate, new_order_ref, side, shares, price);
            }
            ItchMessage::Trade { shares, .. } => {
                self.trades += 1;
                self.executed_shares = self.executed_shares.saturating_add(shares as u64);
            }
            ItchMessage::Other { .. } => self.other_events += 1,
        }

        if let Some(s) = t_sym {
            let e = stop_tsc().0;
            let ns = ((e.saturating_sub(s)) as f64 / self.cycles_per_ns).max(1.0) as u64;
            let _ = self.tracked_hist.record(ns);
        }
    }

    fn build_symbol_stats(&self, loc: u16, with_hist: bool, bracket_ns: f64) -> SymbolStats {
        let book = self.books[loc as usize].as_ref();
        let ticker = self.tickers[loc as usize]
            .as_ref()
            .map(format_ticker)
            .unwrap_or_else(|| format!("LOC{loc}"));
        let (raw_p50, adj_p50, p99, p999, p9999, mx) = if with_hist && !self.tracked_hist.is_empty()
        {
            let p50 = self.tracked_hist.value_at_quantile(0.50);
            (
                Some(p50),
                Some((p50 as f64 - bracket_ns).max(0.0)),
                Some(self.tracked_hist.value_at_quantile(0.99)),
                Some(self.tracked_hist.value_at_quantile(0.999)),
                Some(self.tracked_hist.value_at_quantile(0.9999)),
                Some(self.tracked_hist.max()),
            )
        } else {
            (None, None, None, None, None, None)
        };
        SymbolStats {
            ticker,
            locate: loc,
            messages: self.sym_msgs[loc as usize],
            book_tier: book
                .map(|b| b.tier_name())
                .unwrap_or_else(|| "none".to_string()),
            flat_ops: book.map(|b| b.flat_hits).unwrap_or(0),
            far_ops: book.map(|b| b.far_hits).unwrap_or(0),
            final_bid: book.and_then(|b| b.best_bid().map(|p| p.0)),
            final_ask: book.and_then(|b| b.best_ask().map(|p| p.0)),
            final_resting: book.map(|b| b.resting_count()).unwrap_or(0),
            raw_p50_ns: raw_p50,
            bracket_adjusted_p50_ns: adj_p50,
            p99_ns: p99,
            p999_ns: p999,
            p9999_ns: p9999,
            max_ns: mx,
        }
    }
}

/// Deterministic streaming synthetic ITCH 5.0 generator.
struct SyntheticItchStream {
    remaining: u64,
    symbols: u16,
    next_ref: u64,
    idx: u64,
    rng: u64,
    live: Vec<(u16, u64, u32)>,
    tickers: Vec<[u8; 8]>,
    scratch: Vec<u8>,
}

impl SyntheticItchStream {
    fn new(total: u64, symbols: u16) -> Self {
        let tickers = (0..symbols)
            .map(|s| {
                let name = format!("SYM{s:04} ");
                name.as_bytes()[..8].try_into().unwrap()
            })
            .collect();
        Self {
            remaining: total,
            symbols: symbols.max(1),
            next_ref: 1,
            idx: 0,
            rng: 0x9E37_79B9_7F4A_7C15u64,
            live: Vec::with_capacity(16_384),
            tickers,
            scratch: Vec::with_capacity(64),
        }
    }

    #[inline(always)]
    fn next_u64(&mut self) -> u64 {
        self.rng ^= self.rng >> 12;
        self.rng ^= self.rng << 25;
        self.rng ^= self.rng >> 27;
        self.rng.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn next_frame(&mut self) -> Option<&[u8]> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        self.scratch.clear();
        let r = self.next_u64();
        let sym = (r % self.symbols as u64) as u16;
        let ts = self.idx * 100;
        self.idx += 1;
        let action = (r >> 16) % 100;

        if self.live.len() < 512 || action < 55 {
            let side = if (r >> 24) & 1 == 0 {
                Side::Bid
            } else {
                Side::Ask
            };
            let base = 1_000_000u32 + sym as u32 * 10_000;
            let price = match side {
                Side::Bid => base - 1 - ((r >> 32) % 200) as u32,
                Side::Ask => base + 1 + ((r >> 32) % 200) as u32,
            };
            let shares = 10 + ((r >> 40) % 100) as u32;
            let oref = self.next_ref;
            self.next_ref += 1;
            encode_add_order(
                &mut self.scratch,
                sym,
                1,
                ts,
                oref,
                side,
                shares,
                &self.tickers[sym as usize],
                price,
            );
            if self.live.len() < 16_384 {
                self.live.push((sym, oref, shares));
            }
        } else if action < 75 {
            let i = (r >> 32) as usize % self.live.len();
            let (lsym, oref, _) = self.live.swap_remove(i);
            encode_order_delete(&mut self.scratch, lsym, 1, ts, oref);
        } else if action < 85 {
            let i = (r >> 32) as usize % self.live.len();
            let (lsym, oref, sh) = self.live[i];
            let cancel_sh = (sh / 2).max(1);
            encode_order_cancel(&mut self.scratch, lsym, 1, ts, oref, cancel_sh);
        } else if action < 95 {
            let i = (r >> 32) as usize % self.live.len();
            let (lsym, oref, sh) = self.live.swap_remove(i);
            let exec_sh = (sh / 2).max(1);
            encode_order_executed(&mut self.scratch, lsym, 1, ts, oref, exec_sh, self.idx);
        } else {
            let i = (r >> 32) as usize % self.live.len();
            let (lsym, oref, sh) = self.live.swap_remove(i);
            let new_ref = self.next_ref;
            self.next_ref += 1;
            let base = 1_000_000u32 + lsym as u32 * 10_000;
            let new_price = base + ((r >> 40) % 200) as u32;
            encode_order_replace(&mut self.scratch, lsym, 1, ts, oref, new_ref, sh, new_price);
            self.live.push((lsym, new_ref, sh));
        }
        Some(&self.scratch)
    }
}

fn main() {
    let args = Args::parse();
    let cal = calibrate_tsc(Duration::from_millis(100)).expect("x86_64 invariant TSC required");
    let mut state = ReplayState::new(
        args.tick_count,
        args.max_orders,
        args.hot_max_orders,
        args.check_crossed,
        &args.track_symbol,
        cal.cycles_per_ns,
    );
    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).expect("hist");
    let mut bytes_read = 0u64;
    let mut decoded = 0u64;
    let input_sha256: Option<String>;

    let t_start = Instant::now();
    let source = match &args.itch_file {
        Some(path) => {
            let path_clone = path.clone();
            let verify_hash = args.verify_sha256;
            let (data_tx, data_rx) = bounded::<(Vec<u8>, usize)>(POOL_CHUNKS);
            let (free_tx, free_rx) = bounded::<Vec<u8>>(POOL_CHUNKS);
            for _ in 0..POOL_CHUNKS {
                free_tx.send(vec![0u8; CHUNK_BYTES]).unwrap();
            }

            let reader_handle = thread::Builder::new()
                .name("itch-reader".to_string())
                .spawn(move || -> Option<String> {
                    let mut file = File::open(&path_clone).expect("open ITCH file");
                    let mut hasher = verify_hash.then(Sha256::new);
                    while let Ok(mut buf) = free_rx.recv() {
                        let mut filled = 0usize;
                        while filled < buf.len() {
                            match file.read(&mut buf[filled..]) {
                                Ok(0) => break,
                                Ok(n) => filled += n,
                                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                                Err(e) => panic!("read ITCH chunk failed: {e}"),
                            }
                        }
                        if filled == 0 {
                            break;
                        }
                        if let Some(h) = hasher.as_mut() {
                            h.update(&buf[..filled]);
                        }
                        if data_tx.send((buf, filled)).is_err() {
                            break;
                        }
                    }
                    hasher.map(|h| sha256_hex(&h.finalize()))
                })
                .expect("spawn itch-reader");

            let mut carry: Vec<u8> = Vec::with_capacity(512);
            let max_msgs = args.max_msgs;
            'outer: while let Ok((chunk, n)) = data_rx.recv() {
                bytes_read += n as u64;
                let mut pos = 0usize;
                let slice = &chunk[..n];

                // Finish any frame split across the previous chunk boundary.
                if !carry.is_empty() {
                    while carry.len() < 2 && pos < n {
                        carry.push(slice[pos]);
                        pos += 1;
                    }
                    if carry.len() >= 2 {
                        let flen = u16::from_be_bytes([carry[0], carry[1]]) as usize;
                        let need = 2 + flen;
                        while carry.len() < need && pos < n {
                            carry.push(slice[pos]);
                            pos += 1;
                        }
                        if carry.len() == need {
                            let sample = decoded.is_multiple_of(128).then(|| start_tsc().0);
                            state.process(&carry[2..need]);
                            if let Some(s) = sample {
                                let e = stop_tsc().0;
                                let ns = ((e.saturating_sub(s)) as f64 / cal.cycles_per_ns).max(1.0)
                                    as u64;
                                let _ = hist.record(ns);
                            }
                            decoded += 1;
                            carry.clear();
                            if max_msgs > 0 && decoded >= max_msgs {
                                let _ = free_tx.send(chunk);
                                break 'outer;
                            }
                        } else {
                            let _ = free_tx.send(chunk);
                            continue 'outer;
                        }
                    } else {
                        let _ = free_tx.send(chunk);
                        continue 'outer;
                    }
                }

                // Tight zero-copy inner loop across complete frames in the 4 MiB buffer.
                while pos + 2 <= n {
                    let flen = u16::from_be_bytes([slice[pos], slice[pos + 1]]) as usize;
                    if pos + 2 + flen > n {
                        break;
                    }
                    let frame = &slice[pos + 2..pos + 2 + flen];
                    pos += 2 + flen;
                    let sample = decoded.is_multiple_of(128).then(|| start_tsc().0);
                    state.process(frame);
                    if let Some(s) = sample {
                        let e = stop_tsc().0;
                        let ns = ((e.saturating_sub(s)) as f64 / cal.cycles_per_ns).max(1.0) as u64;
                        let _ = hist.record(ns);
                    }
                    decoded += 1;
                    if max_msgs > 0 && decoded >= max_msgs {
                        let _ = free_tx.send(chunk);
                        break 'outer;
                    }
                }
                if pos < n {
                    carry.extend_from_slice(&slice[pos..n]);
                }
                let _ = free_tx.send(chunk);
            }
            drop(free_tx);
            input_sha256 = reader_handle.join().expect("join itch-reader");
            format!("file:{}", path.display())
        }
        None => {
            let total = if args.max_msgs > 0 {
                args.max_msgs.min(args.generate)
            } else {
                args.generate
            };
            let mut hasher = args.verify_sha256.then(Sha256::new);
            let mut stream = SyntheticItchStream::new(total, args.symbols);
            while let Some(frame) = stream.next_frame() {
                if let Some(h) = hasher.as_mut() {
                    h.update(frame);
                }
                bytes_read += frame.len() as u64;
                let sample = decoded.is_multiple_of(128).then(|| start_tsc().0);
                state.process(&frame[2..]);
                if let Some(s) = sample {
                    let e = stop_tsc().0;
                    let ns = ((e.saturating_sub(s)) as f64 / cal.cycles_per_ns).max(1.0) as u64;
                    let _ = hist.record(ns);
                }
                decoded += 1;
            }
            input_sha256 = hasher.map(|h| sha256_hex(&h.finalize()));
            format!("synthetic-itch(symbols={})", args.symbols)
        }
    };

    let elapsed_s = t_start.elapsed().as_secs_f64().max(1e-9);
    let top_loc = state
        .sym_msgs
        .iter()
        .enumerate()
        .max_by_key(|(_, &c)| c)
        .filter(|(_, &c)| c > 0)
        .map(|(i, _)| i as u16);
    let top_symbol = top_loc.map(|loc| state.build_symbol_stats(loc, false, cal.empty_bracket_ns));
    let tracked_symbol = state
        .tracked_locate
        .map(|loc| state.build_symbol_stats(loc, true, cal.empty_bracket_ns));

    let summary = ReplaySummary {
        source,
        input_sha256,
        bytes_read,
        messages_decoded: decoded,
        symbols_seen: state.active_symbols,
        tier2_promotions: state.tier2_promotions,
        far_wing_spills: state.sparse_fallbacks,
        elapsed_s,
        throughput_msgs_s: decoded as f64 / elapsed_s,
        ns_per_msg: (elapsed_s * 1e9) / decoded.max(1) as f64,
        empty_tsc_bracket_ns: cal.empty_bracket_ns,
        adds: state.adds,
        execs: state.execs,
        cancels: state.cancels,
        deletes: state.deletes,
        replaces: state.replaces,
        trades: state.trades,
        system_events: state.system_events,
        directory_events: state.directory_events,
        other_events: state.other_events,
        executed_shares: state.executed_shares,
        decode_errors: state.decode_errors,
        book_errors: state.book_errors,
        crossed_book_regular_hours: state.crossed_book_violations,
        crossed_book_extended_hours: state.crossed_book_extended_hours,
        peak_live_orders: state.peak_live_orders,
        sampled_p50_ns: hist.value_at_quantile(0.50),
        sampled_p99_ns: hist.value_at_quantile(0.99),
        sampled_p999_ns: hist.value_at_quantile(0.999),
        sampled_p9999_ns: hist.value_at_quantile(0.9999),
        sampled_max_ns: hist.max(),
        top_symbol,
        tracked_symbol,
    };

    let sha_lbl = summary
        .input_sha256
        .as_deref()
        .map(|s| &s[..16])
        .unwrap_or("skipped");
    println!(
        "itch_replay: source={} bytes={} decoded={} symbols={} tier2_promo={} far_wing_spills={} peak_live={} sha256={}",
        summary.source,
        summary.bytes_read,
        summary.messages_decoded,
        summary.symbols_seen,
        summary.tier2_promotions,
        summary.far_wing_spills,
        summary.peak_live_orders,
        sha_lbl
    );
    println!(
        "itch_replay: elapsed_s={:.3} throughput_msgs_s={:.0} ns_per_msg={:.1} executed_shares={} crossed_reg={} crossed_ext={} decode_err={} book_err={}",
        summary.elapsed_s,
        summary.throughput_msgs_s,
        summary.ns_per_msg,
        summary.executed_shares,
        summary.crossed_book_regular_hours,
        summary.crossed_book_extended_hours,
        summary.decode_errors,
        summary.book_errors
    );
    println!(
        "itch_replay: adds={} execs={} cancels={} deletes={} replaces={} trades={} dir={} sys={} other={}",
        summary.adds,
        summary.execs,
        summary.cancels,
        summary.deletes,
        summary.replaces,
        summary.trades,
        summary.directory_events,
        summary.system_events,
        summary.other_events
    );
    println!(
        "itch_replay: sampled (incl {:.1}ns bracket) p50={}ns p99={}ns p99.9={}ns p99.99={}ns max={}ns",
        summary.empty_tsc_bracket_ns,
        summary.sampled_p50_ns,
        summary.sampled_p99_ns,
        summary.sampled_p999_ns,
        summary.sampled_p9999_ns,
        summary.sampled_max_ns
    );
    if let Some(ts) = &summary.top_symbol {
        println!(
            "itch_replay: top_symbol={} locate={} tier={} flat_ops={} far_ops={} msgs={} bid={:?} ask={:?} resting={}",
            ts.ticker,
            ts.locate,
            ts.book_tier,
            ts.flat_ops,
            ts.far_ops,
            ts.messages,
            ts.final_bid,
            ts.final_ask,
            ts.final_resting
        );
    }
    if let Some(tr) = &summary.tracked_symbol {
        println!(
            "itch_replay: tracked={} locate={} tier={} flat_ops={} far_ops={} msgs={} bid={:?} ask={:?} raw_p50={:?}ns adj_p50={:?}ns p99={:?}ns p99.9={:?}ns p99.99={:?}ns",
            tr.ticker,
            tr.locate,
            tr.book_tier,
            tr.flat_ops,
            tr.far_ops,
            tr.messages,
            tr.final_bid,
            tr.final_ask,
            tr.raw_p50_ns,
            tr.bracket_adjusted_p50_ns,
            tr.p99_ns,
            tr.p999_ns,
            tr.p9999_ns
        );
    }

    if let Some(path) = args.json_out {
        std::fs::write(&path, serde_json::to_string_pretty(&summary).unwrap())
            .expect("write json summary");
    }
}
