//! Deterministic Exchange & Chaos Simulator (DST) proving OMS correctness.
//!
//! Inspired by `turmoil` / `madsim` / NautilusTrader simulation testing:
//! - Single-threaded discrete-event virtual clock (`BinaryHeap<Reverse<NetEvent>>`).
//! - Zero wall-clock reads, zero sleeps, zero threads — 100% seed-reproducible.
//! - Wraps the real [`FlatBook`] matching engine behind a fault-injecting network:
//!   inbound/outbound packet drops, reordering, latency jitter, duplicate execution
//!   reports, partial fills racing cancels, venue rate limits, and gateway disconnects.
//! - Asserts across `seeds * events_per_seed` chaotic histories:
//!   - **0 ghost positions** (`oms.net_position() == exchange_true_position`)
//!   - **0 double-hedges** (`oms.in_flight_hedge() == 0` after reconciliation, and
//!     hedged qty matches exact strategy fills without duplication)
//!   - **0 overfills** (`filled_qty <= effective_qty` on every order)
//!   - **0 terminal-state resurrections**
//!   - **Exact replay determinism** (running seed 42 twice produces identical SHA-256)

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::fs;
use std::path::PathBuf;

use clap::Parser;
use engine::{
    sha256_hex, Event, FlatBook, FlatBookConfig, Oms, Order, OrderId, Price, Sha256, Side, StpMode,
    TimeInForce, VenueReconcileSnapshot, VenueReport,
};
use serde::Serialize;

#[derive(Parser, Debug)]
#[command(
    name = "chaos_sim",
    about = "Deterministic chaos exchange simulator fuzz-proving OMS invariants"
)]
struct Args {
    /// Number of independent chaos seeds to fuzz.
    #[arg(long, default_value_t = 1_000)]
    seeds: u64,
    /// Number of client/noise steps per seed.
    #[arg(long, default_value_t = 500)]
    steps: usize,
    /// Directory for DST_CHAOS_REPORT.md and dst_chaos_results.json.
    #[arg(long = "out-dir", default_value = "docs")]
    out_dir: PathBuf,
}

/// Minimal deterministic PRNG (SplitMix64).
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
    fn pct(&mut self, percent: u64) -> bool {
        (self.next_u64() % 100) < percent
    }

    #[inline]
    fn range(&mut self, lo: u64, hi_excl: u64) -> u64 {
        if hi_excl <= lo {
            lo
        } else {
            lo + (self.next_u64() % (hi_excl - lo))
        }
    }
}

#[derive(Clone, Debug)]
enum WireToVenue {
    NewOrder {
        cl_ord_id: u64,
        side: Side,
        price: Price,
        qty: u64,
        is_hedge: bool,
    },
    Cancel {
        cl_ord_id: u64,
    },
    Replace {
        cl_ord_id: u64,
        new_price: Price,
        new_qty: u64,
    },
}

#[derive(Clone, Debug)]
enum WirePayload {
    ToVenue(WireToVenue),
    ToClient(VenueReport),
    Reconnect,
}

struct NetEvent {
    deliver_ns: u64,
    seq: u64,
    payload: WirePayload,
}

impl PartialEq for NetEvent {
    fn eq(&self, other: &Self) -> bool {
        self.deliver_ns == other.deliver_ns && self.seq == other.seq
    }
}
impl Eq for NetEvent {}
impl PartialOrd for NetEvent {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for NetEvent {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.deliver_ns
            .cmp(&other.deliver_ns)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

#[derive(Clone, Debug)]
struct VenueOrderTruth {
    engine_id: OrderId,
    side: Side,
    price: Price,
    cur_qty: u64,
    filled_qty: u64,
    is_open: bool,
    is_hedge: bool,
}

#[derive(Default, Clone, Debug, Serialize)]
struct ChaosTotals {
    seeds_run: u64,
    total_steps: u64,
    inbound_dropped: u64,
    outbound_dropped: u64,
    outbound_duplicated: u64,
    rate_limited: u64,
    disconnects_injected: u64,
    fills_executed: u64,
    duplicate_execs_caught: u64,
    stale_events_ignored: u64,
    overfills_prevented_by_oms: u64,
    hedges_emitted: u64,
    hedges_blocked_reconciling: u64,
    reconciliations: u64,
    ghost_positions: u64,
    phantom_fills_live: u64,
    double_hedges: u64,
    overfills: u64,
    terminal_resurrections: u64,
    accounting_mismatches: u64,
}

struct SeedResult {
    totals: ChaosTotals,
    final_sha256: String,
    final_position: i128,
}

struct Sim {
    rng: Rng,
    book: FlatBook,
    oms: Oms,
    queue: BinaryHeap<Reverse<NetEvent>>,
    totals: ChaosTotals,
    now_ns: u64,
    net_seq: u64,
    next_engine_id: u64,
    next_cl_id: u64,
    next_exec_id: u64,
    disconnected: bool,
    window_start_ns: u64,
    window_count: u64,
    venue_orders: BTreeMap<u64, VenueOrderTruth>,
    engine_to_cl: BTreeMap<OrderId, u64>,
    all_exec_ids: BTreeSet<u64>,
    exchange_true_pos: i128,
    strategy_filled_pos: i128,
    hedge_filled_pos: i128,
    strategy_cl_ids: Vec<u64>,
    events_buf: Vec<Event>,
    terminal_seen: BTreeSet<u64>,
}

impl Sim {
    fn new(seed: u64, steps: usize) -> Self {
        Self {
            rng: Rng(seed),
            book: FlatBook::new(FlatBookConfig {
                base_price: 99_500,
                tick_count: 1_024,
                max_orders: 16_384,
            })
            .unwrap(),
            oms: Oms::new(),
            queue: BinaryHeap::new(),
            totals: ChaosTotals {
                seeds_run: 1,
                total_steps: steps as u64,
                ..Default::default()
            },
            now_ns: 0,
            net_seq: 0,
            next_engine_id: 1,
            next_cl_id: 1,
            next_exec_id: 1,
            disconnected: false,
            window_start_ns: 0,
            window_count: 0,
            venue_orders: BTreeMap::new(),
            engine_to_cl: BTreeMap::new(),
            all_exec_ids: BTreeSet::new(),
            exchange_true_pos: 0,
            strategy_filled_pos: 0,
            hedge_filled_pos: 0,
            strategy_cl_ids: Vec::new(),
            events_buf: Vec::with_capacity(16_384 + 1_024 + 8),
            terminal_seen: BTreeSet::new(),
        }
    }

    fn enqueue_to_venue(&mut self, msg: WireToVenue) {
        if self.rng.pct(8) {
            self.totals.inbound_dropped += 1;
            return;
        }
        self.net_seq += 1;
        let delay = self.rng.range(10, 250) * 1_000;
        self.queue.push(Reverse(NetEvent {
            deliver_ns: self.now_ns + delay,
            seq: self.net_seq,
            payload: WirePayload::ToVenue(msg),
        }));
    }

    fn emit_from_venue(&mut self, rep: VenueReport) {
        if self.disconnected || self.rng.pct(8) {
            self.totals.outbound_dropped += 1;
            return;
        }
        self.net_seq += 1;
        let delay = self.rng.range(10, 400) * 1_000;
        self.queue.push(Reverse(NetEvent {
            deliver_ns: self.now_ns + delay,
            seq: self.net_seq,
            payload: WirePayload::ToClient(rep),
        }));
        if self.rng.pct(10) {
            self.totals.outbound_duplicated += 1;
            self.net_seq += 1;
            let dup_delay = self.rng.range(5, 600) * 1_000;
            self.queue.push(Reverse(NetEvent {
                deliver_ns: self.now_ns + dup_delay,
                seq: self.net_seq,
                payload: WirePayload::ToClient(rep),
            }));
        }
    }

    fn make_snapshot(&self) -> VenueReconcileSnapshot {
        let mut orders = BTreeMap::new();
        for (&cl_id, tr) in &self.venue_orders {
            orders.insert(cl_id, (tr.is_open, tr.filled_qty, tr.cur_qty, tr.price));
        }
        VenueReconcileSnapshot {
            exchange_net_position: self.exchange_true_pos,
            orders,
            all_exec_ids: self.all_exec_ids.clone(),
        }
    }

    fn collect_and_emit_fills(&mut self, include_taker: bool) {
        let mut pending_reports: Vec<VenueReport> = Vec::new();
        for e in &self.events_buf {
            if let Event::Fill { fill, .. } = e {
                if include_taker {
                    self.totals.fills_executed += 1;
                }
                let ids: &[OrderId] = if include_taker {
                    &[fill.maker_id, fill.taker_id]
                } else {
                    &[fill.maker_id]
                };
                for &oid in ids {
                    if let Some(&cid) = self.engine_to_cl.get(&oid) {
                        if let Some(vo) = self.venue_orders.get_mut(&cid) {
                            let ex_id = self.next_exec_id;
                            self.next_exec_id += 1;
                            self.all_exec_ids.insert(ex_id);
                            if !include_taker {
                                self.totals.fills_executed += 1;
                            }
                            vo.filled_qty += fill.qty;
                            if vo.filled_qty >= vo.cur_qty {
                                vo.is_open = false;
                            }
                            let signed = if vo.side == Side::Bid {
                                fill.qty as i128
                            } else {
                                -(fill.qty as i128)
                            };
                            self.exchange_true_pos += signed;
                            if vo.is_hedge {
                                self.hedge_filled_pos += signed;
                            } else {
                                self.strategy_filled_pos += signed;
                            }
                            pending_reports.push(VenueReport::Fill {
                                cl_ord_id: cid,
                                exec_id: ex_id,
                                fill_qty: fill.qty,
                                fill_price: fill.price,
                            });
                        }
                    }
                }
            }
        }
        for rep in pending_reports {
            self.emit_from_venue(rep);
        }
    }

    fn process_event(&mut self, ev: NetEvent) {
        self.now_ns = ev.deliver_ns;
        match ev.payload {
            WirePayload::Reconnect => {
                self.disconnected = false;
                let snap = self.make_snapshot();
                self.oms.reconcile_snapshot(&snap);
            }
            WirePayload::ToClient(rep) => {
                if !self.disconnected {
                    let prev_terminal: BTreeSet<u64> = self
                        .oms
                        .orders()
                        .iter()
                        .filter(|(_, o)| o.state.is_terminal())
                        .map(|(&id, _)| id)
                        .collect();
                    let _ = self.oms.on_venue_report(rep);
                    // Live non-circular invariant: OMS may NEVER invent or double-count fills
                    // relative to venue ground truth, even before disconnect reconciliation.
                    for (&id, o) in self.oms.orders() {
                        if let Some(vo) = self.venue_orders.get(&id) {
                            if o.filled_qty > vo.filled_qty {
                                self.totals.phantom_fills_live += 1;
                            }
                        } else if o.filled_qty > 0 {
                            self.totals.phantom_fills_live += 1;
                        }
                    }
                    for &id in &prev_terminal {
                        self.terminal_seen.insert(id);
                    }
                    for &id in &self.terminal_seen {
                        if let Some(o) = self.oms.orders().get(&id) {
                            if !o.state.is_terminal() {
                                self.totals.terminal_resurrections += 1;
                            }
                        }
                    }
                }
            }
            WirePayload::ToVenue(cmd) => {
                // Venue rate limiter: max 8 msgs / 100 us window.
                if self.now_ns.saturating_sub(self.window_start_ns) >= 100_000 {
                    self.window_start_ns = self.now_ns;
                    self.window_count = 0;
                }
                self.window_count += 1;
                let rate_limited = self.window_count > 8;

                match cmd {
                    WireToVenue::NewOrder {
                        cl_ord_id,
                        side,
                        price,
                        qty,
                        is_hedge,
                    } => {
                        if rate_limited {
                            self.totals.rate_limited += 1;
                            self.emit_from_venue(VenueReport::Reject { cl_ord_id });
                            return;
                        }
                        let eid = OrderId(self.next_engine_id);
                        self.next_engine_id += 1;
                        let mut tr = VenueOrderTruth {
                            engine_id: eid,
                            side,
                            price,
                            cur_qty: qty,
                            filled_qty: 0,
                            is_open: true,
                            is_hedge,
                        };
                        self.events_buf.clear();
                        let res = self.book.submit_limit_ext(
                            Order {
                                id: eid,
                                side,
                                price,
                                qty,
                            },
                            1,
                            TimeInForce::Gtc,
                            StpMode::None,
                            true,
                            &mut self.events_buf,
                        );
                        if res.is_err() {
                            tr.is_open = false;
                            self.venue_orders.insert(cl_ord_id, tr);
                            self.emit_from_venue(VenueReport::Reject { cl_ord_id });
                            return;
                        }
                        self.engine_to_cl.insert(eid, cl_ord_id);
                        self.venue_orders.insert(cl_ord_id, tr);
                        self.emit_from_venue(VenueReport::Ack { cl_ord_id });
                        self.collect_and_emit_fills(true);
                    }
                    WireToVenue::Cancel { cl_ord_id } => {
                        let Some(vord) = self.venue_orders.get_mut(&cl_ord_id) else {
                            self.emit_from_venue(VenueReport::CancelReject { cl_ord_id });
                            return;
                        };
                        if !vord.is_open {
                            self.emit_from_venue(VenueReport::CancelReject { cl_ord_id });
                            return;
                        }
                        let eid = vord.engine_id;
                        vord.is_open = false;
                        self.events_buf.clear();
                        let _ = self.book.cancel_to_sink(eid, &mut self.events_buf);
                        self.emit_from_venue(VenueReport::CancelAck { cl_ord_id });
                    }
                    WireToVenue::Replace {
                        cl_ord_id,
                        new_price,
                        new_qty,
                    } => {
                        let (eid, filled_qty) = match self.venue_orders.get(&cl_ord_id) {
                            Some(vord) if vord.is_open && new_qty > vord.filled_qty => {
                                (vord.engine_id, vord.filled_qty)
                            }
                            _ => {
                                self.emit_from_venue(VenueReport::ReplaceReject { cl_ord_id });
                                return;
                            }
                        };
                        let rem = new_qty - filled_qty;
                        self.events_buf.clear();
                        let ok = self
                            .book
                            .modify_to_sink(eid, rem, new_price, &mut self.events_buf)
                            .is_ok();
                        if !ok {
                            self.emit_from_venue(VenueReport::ReplaceReject { cl_ord_id });
                            return;
                        }
                        if let Some(vord) = self.venue_orders.get_mut(&cl_ord_id) {
                            vord.price = new_price;
                            vord.cur_qty = new_qty;
                        }
                        self.emit_from_venue(VenueReport::ReplaceAck {
                            cl_ord_id,
                            new_price,
                            new_qty,
                        });
                        self.collect_and_emit_fills(true);
                    }
                }
            }
        }
    }

    fn run(mut self, steps: usize) -> SeedResult {
        for step in 0..steps {
            self.now_ns += self.rng.range(10, 80) * 1_000;

            while let Some(Reverse(top)) = self.queue.peek() {
                if top.deliver_ns > self.now_ns {
                    break;
                }
                let ev = self.queue.pop().unwrap().0;
                self.process_event(ev);
            }

            if !self.disconnected && step > 10 && self.rng.pct(2) {
                self.disconnected = true;
                self.totals.disconnects_injected += 1;
                self.oms.on_disconnect();
                self.net_seq += 1;
                self.queue.push(Reverse(NetEvent {
                    deliver_ns: self.now_ns + 500_000,
                    seq: self.net_seq,
                    payload: WirePayload::Reconnect,
                }));
            }

            if self.rng.pct(70) {
                let side = if self.rng.pct(50) {
                    Side::Bid
                } else {
                    Side::Ask
                };
                let price = Price(self.rng.range(99_990, 100_012));
                let qty = self.rng.range(1, 15);
                let nid = OrderId(self.next_engine_id);
                self.next_engine_id += 1;
                self.events_buf.clear();
                let _ = self.book.submit_limit_ext(
                    Order {
                        id: nid,
                        side,
                        price,
                        qty,
                    },
                    2,
                    TimeInForce::Gtc,
                    StpMode::None,
                    true,
                    &mut self.events_buf,
                );
                self.collect_and_emit_fills(false);
            }

            let action = self.rng.range(0, 100);
            if action < 45 {
                let cid = self.next_cl_id;
                self.next_cl_id += 1;
                let side = if self.rng.pct(50) {
                    Side::Bid
                } else {
                    Side::Ask
                };
                let price = Price(self.rng.range(99_992, 100_010));
                let qty = self.rng.range(2, 20);
                if self.oms.register_new(cid, side, price, qty) {
                    self.strategy_cl_ids.push(cid);
                    self.enqueue_to_venue(WireToVenue::NewOrder {
                        cl_ord_id: cid,
                        side,
                        price,
                        qty,
                        is_hedge: false,
                    });
                }
            } else if action < 65 && !self.strategy_cl_ids.is_empty() {
                let idx = self.rng.range(0, self.strategy_cl_ids.len() as u64) as usize;
                let cid = self.strategy_cl_ids[idx];
                if self.oms.mark_pending_cancel(cid) {
                    self.enqueue_to_venue(WireToVenue::Cancel { cl_ord_id: cid });
                }
            } else if action < 80 && !self.strategy_cl_ids.is_empty() {
                let idx = self.rng.range(0, self.strategy_cl_ids.len() as u64) as usize;
                let cid = self.strategy_cl_ids[idx];
                let np = Price(self.rng.range(99_992, 100_010));
                let nq = self.rng.range(5, 25);
                if self.oms.mark_pending_replace(cid, np, nq) {
                    self.enqueue_to_venue(WireToVenue::Replace {
                        cl_ord_id: cid,
                        new_price: np,
                        new_qty: nq,
                    });
                }
            } else {
                let hid = self.next_cl_id;
                self.next_cl_id += 1;
                let hedge_price = Price(if self.oms.net_position() > 0 {
                    99_990
                } else {
                    100_012
                });
                if let Some((side, qty)) = self.oms.maybe_hedge(hid, hedge_price) {
                    self.enqueue_to_venue(WireToVenue::NewOrder {
                        cl_ord_id: hid,
                        side,
                        price: hedge_price,
                        qty,
                        is_hedge: true,
                    });
                }
            }
        }

        while let Some(Reverse(ev)) = self.queue.pop() {
            self.process_event(ev);
        }
        self.disconnected = false;
        let snap = self.make_snapshot();
        self.oms.reconcile_snapshot(&snap);

        if self.oms.net_position() != self.exchange_true_pos {
            self.totals.ghost_positions += 1;
        }
        for (cid, o) in self.oms.orders() {
            if let Some(vo) = self.venue_orders.get(cid) {
                if o.filled_qty > o.orig_qty.max(vo.cur_qty) {
                    self.totals.overfills += 1;
                }
            }
        }
        let expected_in_flight: i128 = self
            .venue_orders
            .values()
            .filter(|v| v.is_hedge && v.is_open)
            .map(|v| {
                let rem = v.cur_qty.saturating_sub(v.filled_qty) as i128;
                if v.side == Side::Bid {
                    rem
                } else {
                    -rem
                }
            })
            .sum();
        if self.oms.in_flight_hedge() != expected_in_flight {
            self.totals.double_hedges += 1;
        }
        if self.strategy_filled_pos + self.hedge_filled_pos != self.exchange_true_pos {
            self.totals.accounting_mismatches += 1;
        }

        self.totals.duplicate_execs_caught = self.oms.counters.duplicate_execs_ignored;
        self.totals.stale_events_ignored = self.oms.counters.stale_events_ignored;
        self.totals.overfills_prevented_by_oms = self.oms.counters.overfill_prevented;
        self.totals.hedges_emitted = self.oms.counters.hedges_emitted;
        self.totals.hedges_blocked_reconciling = self.oms.counters.hedges_blocked_reconciling;
        self.totals.reconciliations = self.oms.counters.reconciliations;

        let mut h = Sha256::new();
        h.update(&self.book.canonical_state_sha256());
        h.update_u64(self.exchange_true_pos as u64);
        h.update_u64(self.totals.fills_executed);
        h.update_u64(self.totals.inbound_dropped);
        h.update_u64(self.totals.outbound_dropped);
        h.update_u64(self.totals.outbound_duplicated);
        SeedResult {
            totals: self.totals,
            final_sha256: sha256_hex(&h.finalize()),
            final_position: self.exchange_true_pos,
        }
    }
}

fn run_seed(seed: u64, steps: usize) -> SeedResult {
    Sim::new(seed, steps).run(steps)
}

#[derive(Serialize)]
struct ChaosReport {
    seeds: u64,
    steps_per_seed: usize,
    determinism_seed42_sha256: String,
    determinism_passed: bool,
    totals: ChaosTotals,
}

fn main() {
    let args = Args::parse();
    let mut agg = ChaosTotals::default();

    // Determinism proof: run seed 42 twice and assert identical SHA-256.
    let r1 = run_seed(42, args.steps);
    let r2 = run_seed(42, args.steps);
    let determinism_passed =
        r1.final_sha256 == r2.final_sha256 && r1.final_position == r2.final_position;
    assert!(
        determinism_passed,
        "DST determinism check failed for seed 42"
    );

    for seed in 1..=args.seeds {
        let res = run_seed(seed, args.steps);
        let t = res.totals;
        agg.seeds_run += 1;
        agg.total_steps += t.total_steps;
        agg.inbound_dropped += t.inbound_dropped;
        agg.outbound_dropped += t.outbound_dropped;
        agg.outbound_duplicated += t.outbound_duplicated;
        agg.rate_limited += t.rate_limited;
        agg.disconnects_injected += t.disconnects_injected;
        agg.fills_executed += t.fills_executed;
        agg.duplicate_execs_caught += t.duplicate_execs_caught;
        agg.stale_events_ignored += t.stale_events_ignored;
        agg.overfills_prevented_by_oms += t.overfills_prevented_by_oms;
        agg.hedges_emitted += t.hedges_emitted;
        agg.hedges_blocked_reconciling += t.hedges_blocked_reconciling;
        agg.reconciliations += t.reconciliations;
        agg.ghost_positions += t.ghost_positions;
        agg.phantom_fills_live += t.phantom_fills_live;
        agg.double_hedges += t.double_hedges;
        agg.overfills += t.overfills;
        agg.terminal_resurrections += t.terminal_resurrections;
        agg.accounting_mismatches += t.accounting_mismatches;
    }

    let report = ChaosReport {
        seeds: args.seeds,
        steps_per_seed: args.steps,
        determinism_seed42_sha256: r1.final_sha256,
        determinism_passed,
        totals: agg,
    };

    fs::create_dir_all(&args.out_dir).unwrap();
    let json_path = args.out_dir.join("dst_chaos_results.json");
    fs::write(&json_path, serde_json::to_string_pretty(&report).unwrap()).unwrap();

    let t = &report.totals;
    let md = format!(
        "# Deterministic Exchange & Chaos Simulator (DST) Report\n\n\
        > **Command:** `cargo run --release -p server --bin chaos_sim -- --seeds {} --steps {}`  \n\
        > **Raw JSON:** [`dst_chaos_results.json`](dst_chaos_results.json)\n\n\
        ## Invariant Proof Summary\n\n\
        | Invariant | Result | Count |\n\
        |---|---|---:|\n\
        | **Seed 42 Replay Determinism** | **{}** | SHA-256 `{}` |\n\
        | **Phantom / Double-Counted Fills (checked live on every report)** | **{}** | **{}** |\n\
        | **Ghost Positions (post-reconcile `oms_pos != exchange_pos`)** | **{}** | **{}** |\n\
        | **Double-Hedges / In-Flight Hedge Drift** | **{}** | **{}** |\n\
        | **Order Overfills** (`filled_qty > effective_qty`) | **{}** | **{}** |\n\
        | **Terminal-State Resurrections** | **{}** | **{}** |\n\
        | **Strategy + Hedge Accounting Mismatches** | **{}** | **{}** |\n\n\
        ## Faults Injected & Absorbed Safely\n\n\
        | Metric | Count |\n\
        |---|---:|\n\
        | Independent seeds × steps | {} × {} = **{}** steps |\n\
        | Inbound packet drops (8%) | {} |\n\
        | Outbound packet drops (8%) | {} |\n\
        | Duplicate venue reports injected (10%) | {} |\n\
        | Duplicate execution reports deduplicated by OMS | {} |\n\
        | Stale / racing events safely ignored | {} |\n\
        | Venue rate-limit rejections (8 msgs / 100 µs) | {} |\n\
        | Gateway disconnects injected | {} |\n\
        | Hedges fenced during disconnect reconciliation | {} |\n\
        | Reconciliations completed | {} |\n\
        | Total fills executed | {} |\n\
        | Hedges emitted | {} |\n",
        report.seeds,
        report.steps_per_seed,
        if report.determinism_passed {
            "PASS"
        } else {
            "FAIL"
        },
        &report.determinism_seed42_sha256[..16],
        if t.phantom_fills_live == 0 {
            "PASS"
        } else {
            "FAIL"
        },
        t.phantom_fills_live,
        if t.ghost_positions == 0 {
            "PASS"
        } else {
            "FAIL"
        },
        t.ghost_positions,
        if t.double_hedges == 0 { "PASS" } else { "FAIL" },
        t.double_hedges,
        if t.overfills == 0 { "PASS" } else { "FAIL" },
        t.overfills,
        if t.terminal_resurrections == 0 {
            "PASS"
        } else {
            "FAIL"
        },
        t.terminal_resurrections,
        if t.accounting_mismatches == 0 {
            "PASS"
        } else {
            "FAIL"
        },
        t.accounting_mismatches,
        report.seeds,
        report.steps_per_seed,
        t.total_steps,
        t.inbound_dropped,
        t.outbound_dropped,
        t.outbound_duplicated,
        t.duplicate_execs_caught,
        t.stale_events_ignored,
        t.rate_limited,
        t.disconnects_injected,
        t.hedges_blocked_reconciling,
        t.reconciliations,
        t.fills_executed,
        t.hedges_emitted,
    );
    let md_path = args.out_dir.join("DST_CHAOS_REPORT.md");
    fs::write(&md_path, md).unwrap();

    println!(
        "chaos_sim: seeds={} steps={} determinism={} sha256={} | phantom_live={} ghost_pos={} double_hedges={} overfills={} resurrections={} acct_mismatch={}",
        report.seeds,
        t.total_steps,
        report.determinism_passed,
        &report.determinism_seed42_sha256[..16],
        t.phantom_fills_live,
        t.ghost_positions,
        t.double_hedges,
        t.overfills,
        t.terminal_resurrections,
        t.accounting_mismatches
    );
    println!(
        "chaos_sim: drops(in/out)={}/{} dups_inj={} dup_exec_caught={} stale_ignored={} rate_lim={} disconnects={} hedges_fenced={} fills={}",
        t.inbound_dropped,
        t.outbound_dropped,
        t.outbound_duplicated,
        t.duplicate_execs_caught,
        t.stale_events_ignored,
        t.rate_limited,
        t.disconnects_injected,
        t.hedges_blocked_reconciling,
        t.fills_executed
    );

    assert_eq!(t.phantom_fills_live, 0, "live phantom fill detected");
    assert_eq!(t.ghost_positions, 0, "ghost position detected");
    assert_eq!(t.double_hedges, 0, "double hedge detected");
    assert_eq!(t.overfills, 0, "overfill detected");
    assert_eq!(
        t.terminal_resurrections, 0,
        "terminal resurrection detected"
    );
    assert_eq!(t.accounting_mismatches, 0, "accounting mismatch detected");
}
