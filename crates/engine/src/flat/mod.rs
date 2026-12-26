//! High-performance experimental order book with zero heap allocations on the hot path.
//!
//! Enforces:
//! - `#![forbid(unsafe_code)]`
//! - Fixed-depth dense tick array with $\mathcal{O}(1)$ bitmap best-price discovery
//! - Preallocated 32-bit index order arena with intrusive doubly-linked queues
//! - Preallocated order ID open-addressing index with backward-shift deletion
//! - Reusable caller-owned event buffers guaranteeing zero allocations during matching

#![forbid(unsafe_code)]

pub mod arena;
pub mod id_index;
pub mod levels;

use arena::{OrderArena, SENTINEL};
use id_index::OrderIdIndex;
use levels::PriceLadder;

use crate::book::Snapshot;
use crate::sink::EventSink;
use crate::types::{
    Event, Fill, Order, OrderHandle, OrderId, Price, RejectReason, Side, StpMode, TimeInForce,
    MAX_LEVEL_QTY, MAX_ORDER_ID, MAX_ORDER_QTY, MAX_PRICE,
};

/// Configuration for [`FlatBook`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlatBookConfig {
    /// Lowest price tick represented by index 0.
    pub base_price: u64,
    /// Total price ticks supported in the contiguous active window.
    pub tick_count: usize,
    /// Maximum number of simultaneously resting orders.
    pub max_orders: usize,
}

impl Default for FlatBookConfig {
    fn default() -> Self {
        Self {
            base_price: 1_000_000_000,
            tick_count: 512,
            max_orders: 4_096,
        }
    }
}

/// Errors returned by [`FlatBook`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum FlatError {
    #[error("invalid configuration: {0}")]
    InvalidConfig(&'static str),

    #[error("output buffer too small: required {required}, available {available}")]
    OutputBufferTooSmall { required: usize, available: usize },

    #[error("price {price:?} is outside active window [{base_price}, {max_price})")]
    PriceOutOfWindow {
        price: Price,
        base_price: u64,
        max_price: u64,
    },

    #[error("arena capacity exhausted ({0} orders)")]
    ArenaFull(usize),

    #[error("id index capacity exhausted ({0} entries)")]
    IndexFull(usize),
}

/// Experimental L1-cache friendly order book.
#[derive(Clone, Debug)]
pub struct FlatBook {
    config: FlatBookConfig,
    arena: OrderArena,
    id_index: OrderIdIndex,
    ladder: PriceLadder,
    next_seq: u64,
    auto_recenter: bool,
}

impl FlatBook {
    /// Creates a new `FlatBook` with declared capacities.
    pub fn new(config: FlatBookConfig) -> Result<Self, FlatError> {
        if config.tick_count == 0 || config.tick_count > 4096 {
            return Err(FlatError::InvalidConfig("tick_count must be in 1..=4096"));
        }
        if config.max_orders == 0 {
            return Err(FlatError::InvalidConfig("max_orders must be > 0"));
        }
        if config.max_orders > (u32::MAX - 1) as usize {
            return Err(FlatError::InvalidConfig(
                "max_orders exceeds u32 index capacity",
            ));
        }
        let index_cap = match config.max_orders.checked_mul(2) {
            Some(c) => c,
            None => return Err(FlatError::InvalidConfig("max_orders capacity overflow")),
        };
        if index_cap.checked_next_power_of_two().is_none() {
            return Err(FlatError::InvalidConfig(
                "id index power-of-two capacity overflow",
            ));
        }
        if config.base_price == 0 || config.base_price > MAX_PRICE {
            return Err(FlatError::InvalidConfig("invalid base_price"));
        }
        let max_tick_price = config.base_price.checked_add(config.tick_count as u64 - 1);
        match max_tick_price {
            Some(p) if p <= MAX_PRICE => {}
            _ => return Err(FlatError::InvalidConfig("price window exceeds MAX_PRICE")),
        }

        let arena = OrderArena::new(config.max_orders);
        let id_index = OrderIdIndex::new(config.max_orders * 2);
        let ladder = PriceLadder::new(config.base_price, config.tick_count);

        Ok(Self {
            config,
            arena,
            id_index,
            ladder,
            next_seq: 1,
            auto_recenter: false,
        })
    }

    /// Enables or disables automatic zero-allocation window recentering when an
    /// order arrives outside `[base_price, base_price + tick_count)`.
    #[inline]
    pub fn set_auto_recenter(&mut self, enabled: bool) {
        self.auto_recenter = enabled;
    }

    /// Returns whether automatic window recentering is enabled.
    #[inline]
    pub fn auto_recenter(&self) -> bool {
        self.auto_recenter
    }

    /// Returns the current lowest representable price in the active tick window.
    #[inline]
    pub fn base_price(&self) -> u64 {
        self.config.base_price
    }

    /// Returns the configured active tick window width.
    #[inline]
    pub fn tick_count(&self) -> usize {
        self.config.tick_count
    }

    /// Recenters the active price window around `target_price` in-place (zero heap
    /// allocations). Fails with [`FlatError::PriceOutOfWindow`] if live resting
    /// orders span wider than `tick_count` alongside `target_price`.
    pub fn recenter_to(&mut self, target_price: u64) -> Result<bool, FlatError> {
        match self.ladder.recenter_to(target_price, &mut self.arena) {
            Some(shifted) => {
                self.config.base_price = self.ladder.base_price;
                Ok(shifted)
            }
            None => Err(FlatError::PriceOutOfWindow {
                price: Price(target_price),
                base_price: self.config.base_price,
                max_price: self.config.base_price + self.config.tick_count as u64,
            }),
        }
    }

    #[inline(always)]
    fn resolve_tick(&mut self, price: Price) -> Result<usize, FlatError> {
        if let Some(idx) = self.ladder.price_to_tick(price) {
            return Ok(idx);
        }
        if self.auto_recenter {
            self.recenter_to(price.0)?;
            if let Some(idx) = self.ladder.price_to_tick(price) {
                return Ok(idx);
            }
        }
        Err(FlatError::PriceOutOfWindow {
            price,
            base_price: self.config.base_price,
            max_price: self.config.base_price + self.config.tick_count as u64,
        })
    }

    /// Worst-case event buffer capacity required to guarantee zero allocations.
    #[inline]
    pub fn worst_case_event_capacity(&self) -> usize {
        self.config.max_orders + self.config.tick_count + 8
    }

    #[inline]
    pub fn seq(&self) -> u64 {
        self.next_seq - 1
    }

    #[inline]
    fn take_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    /// Highest bid price, if any.
    #[inline]
    pub fn best_bid(&self) -> Option<Price> {
        self.ladder
            .bids
            .best_bid_tick()
            .map(|t| self.ladder.tick_to_price(t))
    }

    /// Lowest ask price, if any.
    #[inline]
    pub fn best_ask(&self) -> Option<Price> {
        self.ladder
            .asks
            .best_ask_tick()
            .map(|t| self.ladder.tick_to_price(t))
    }

    #[inline]
    pub fn resting_order_count(&self) -> usize {
        self.arena.len()
    }

    /// Checks if a caller-owned event buffer has sufficient capacity.
    #[inline(always)]
    fn ensure_event_capacity(&self, events: &Vec<Event>) -> Result<(), FlatError> {
        let required = self.worst_case_event_capacity();
        if events.capacity() < required {
            return Err(FlatError::OutputBufferTooSmall {
                required,
                available: events.capacity(),
            });
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn push_reject<S: EventSink>(sink: &mut S, seq: u64, id: OrderId, reason: RejectReason) {
        sink.emit(Event::Reject { seq, id, reason });
    }

    /// Submits a limit order into caller-owned `events` buffer.
    pub fn submit_limit_into(
        &mut self,
        order: Order,
        events: &mut Vec<Event>,
    ) -> Result<(), FlatError> {
        self.ensure_event_capacity(events)?;
        events.clear();
        self.submit_limit_to_sink(order, events)
    }

    /// Submits a limit order emitting events inline to any [`EventSink`].
    #[inline]
    pub fn submit_limit_to_sink<S: EventSink>(
        &mut self,
        order: Order,
        sink: &mut S,
    ) -> Result<(), FlatError> {
        let _ = self.submit_limit_ext(order, 0, TimeInForce::Gtc, StpMode::None, true, sink)?;
        Ok(())
    }

    /// Extended limit order entry supporting direct [`OrderHandle`] return,
    /// `owner_id` (for STP), [`TimeInForce`] (`Gtc`/`Ioc`/`Fok`/`PostOnly`),
    /// [`StpMode`], and optional `index_order` (when `false`, skips `OrderIdIndex`
    /// completely so cancels/modifies run hash-free via the returned handle).
    pub fn submit_limit_ext<S: EventSink>(
        &mut self,
        order: Order,
        owner_id: u32,
        tif: TimeInForce,
        stp: StpMode,
        index_order: bool,
        sink: &mut S,
    ) -> Result<Option<OrderHandle>, FlatError> {
        // 1. Validation before mutation (order matches OrderBook rejection priority)
        if order.id.0 > MAX_ORDER_ID {
            Self::push_reject(
                sink,
                self.take_seq(),
                order.id,
                RejectReason::OrderIdOutOfRange,
            );
            return Ok(None);
        }
        if order.qty == 0 {
            Self::push_reject(sink, self.take_seq(), order.id, RejectReason::ZeroQuantity);
            return Ok(None);
        }
        if order.qty > MAX_ORDER_QTY {
            Self::push_reject(
                sink,
                self.take_seq(),
                order.id,
                RejectReason::QuantityOutOfRange,
            );
            return Ok(None);
        }
        if order.price.0 == 0 {
            Self::push_reject(sink, self.take_seq(), order.id, RejectReason::ZeroPrice);
            return Ok(None);
        }
        if order.price.0 > MAX_PRICE {
            Self::push_reject(
                sink,
                self.take_seq(),
                order.id,
                RejectReason::PriceOutOfRange,
            );
            return Ok(None);
        }

        let (vacant_bucket, vacant_version) = if index_order {
            match self.id_index.find_entry(order.id) {
                id_index::EntrySlot::Occupied => {
                    Self::push_reject(
                        sink,
                        self.take_seq(),
                        order.id,
                        RejectReason::DuplicateOrderId,
                    );
                    return Ok(None);
                }
                id_index::EntrySlot::Full => {
                    return Err(FlatError::IndexFull(self.id_index.capacity()));
                }
                id_index::EntrySlot::Vacant {
                    bucket_idx,
                    version,
                } => (bucket_idx, version),
            }
        } else {
            (0, 0)
        };

        // Resolve price tick (optionally recentering window in-place).
        let tick_idx = self.resolve_tick(order.price)?;

        // 2. Pre-check crossing against opposing book
        let maker_side = order.side.opposite();
        let best_opposing = self.ladder.best_tick(maker_side);
        let crosses = match (best_opposing, order.side) {
            (Some(best_tick), Side::Bid) => tick_idx >= best_tick,
            (Some(best_tick), Side::Ask) => tick_idx <= best_tick,
            _ => false,
        };

        if tif == TimeInForce::PostOnly && crosses {
            Self::push_reject(
                sink,
                self.take_seq(),
                order.id,
                RejectReason::PostOnlyWouldCross,
            );
            return Ok(None);
        }

        if tif == TimeInForce::Fok
            && self.available_crossing_qty(order.side, order.price, owner_id, stp, order.qty)
                < order.qty
        {
            Self::push_reject(sink, self.take_seq(), order.id, RejectReason::FokUnfilled);
            return Ok(None);
        }

        // If the order can rest and the arena cannot accept it, return explicit error.
        let can_rest = matches!(tif, TimeInForce::Gtc | TimeInForce::PostOnly);
        if can_rest && !crosses && self.arena.len() >= self.config.max_orders {
            return Err(FlatError::ArenaFull(self.config.max_orders));
        }

        // Allocate resting handle eagerly only if non-crossing and restable? No,
        // wait until after matching so crossing orders that fill completely never
        // allocate/free a slot; emit Ack with handle once known for resting orders.
        let mut remaining = order.qty;
        let mut stp_aborted = false;

        if !crosses && can_rest {
            let current_total = self
                .ladder
                .side(order.side)
                .get_level(tick_idx)
                .map_or(0, |l| l.total_qty);

            if current_total
                .checked_add(remaining)
                .is_none_or(|q| q > MAX_LEVEL_QTY)
            {
                let ack_seq = self.take_seq();
                sink.emit_ack(ack_seq, order.id, None);
                Self::push_reject(
                    sink,
                    self.take_seq(),
                    order.id,
                    RejectReason::LevelQuantityOverflow,
                );
                return Ok(None);
            }

            let handle = self
                .arena
                .allocate_with_meta(
                    order.id,
                    order.side,
                    tick_idx as u32,
                    remaining,
                    owner_id,
                    index_order,
                )
                .expect("arena not full");

            let new_total = self.ladder.side_mut(order.side).enqueue_order(
                tick_idx,
                handle.slot,
                remaining,
                &mut self.arena,
            );

            if index_order {
                self.id_index
                    .insert_at_vacant(vacant_bucket, vacant_version, order.id, handle.slot)
                    .expect("id index capacity");
            }

            let ack_seq = self.take_seq();
            sink.emit_ack(ack_seq, order.id, Some(handle));
            sink.emit(Event::Delta {
                seq: self.take_seq(),
                side: order.side,
                price: order.price,
                new_total_qty: new_total,
            });
            return Ok(Some(handle));
        }

        // Acknowledge crossing or non-resting order
        let ack_seq = self.take_seq();
        sink.emit_ack(ack_seq, order.id, None);

        // 3. Matching against opposing side
        while remaining > 0 {
            let best_tick = self.ladder.best_tick(maker_side);
            let Some(maker_tick) = best_tick else {
                break; // No opposing liquidity
            };

            let maker_price = self.ladder.tick_to_price(maker_tick);
            let crosses_level = match order.side {
                Side::Bid => order.price >= maker_price,
                Side::Ask => order.price <= maker_price,
            };

            if !crosses_level {
                break; // Limit price does not cross
            }

            let (consumed, aborted) = Self::consume_level_sink(
                &mut self.ladder,
                &mut self.arena,
                &mut self.id_index,
                &mut self.next_seq,
                maker_side,
                maker_tick,
                order.id,
                owner_id,
                stp,
                remaining,
                sink,
            );
            remaining -= consumed;
            if aborted {
                stp_aborted = true;
                break;
            }
        }

        if stp_aborted {
            return Ok(None);
        }

        // 4. Rest remainder or cancel per TIF
        if remaining > 0 {
            if tif == TimeInForce::Ioc {
                Self::push_reject(sink, self.take_seq(), order.id, RejectReason::IocUnfilled);
                return Ok(None);
            }

            if self.arena.len() >= self.config.max_orders {
                return Err(FlatError::ArenaFull(self.config.max_orders));
            }

            let current_total = self
                .ladder
                .side(order.side)
                .get_level(tick_idx)
                .map_or(0, |l| l.total_qty);

            if current_total
                .checked_add(remaining)
                .is_none_or(|q| q > MAX_LEVEL_QTY)
            {
                Self::push_reject(
                    sink,
                    self.take_seq(),
                    order.id,
                    RejectReason::LevelQuantityOverflow,
                );
                return Ok(None);
            }

            let handle = self
                .arena
                .allocate_with_meta(
                    order.id,
                    order.side,
                    tick_idx as u32,
                    remaining,
                    owner_id,
                    index_order,
                )
                .expect("arena not full");

            let new_total = self.ladder.side_mut(order.side).enqueue_order(
                tick_idx,
                handle.slot,
                remaining,
                &mut self.arena,
            );

            if index_order {
                self.id_index
                    .insert(order.id, handle.slot)
                    .expect("id index capacity");
            }

            sink.emit(Event::Delta {
                seq: self.take_seq(),
                side: order.side,
                price: order.price,
                new_total_qty: new_total,
            });
            return Ok(Some(handle));
        }

        Ok(None)
    }

    /// Computes available crossing quantity up to `limit_price` without mutating the book,
    /// stopping early once `needed` is reached. Respects STP policy for FOK pre-checks.
    fn available_crossing_qty(
        &self,
        taker_side: Side,
        limit_price: Price,
        taker_owner: u32,
        stp: StpMode,
        needed: u64,
    ) -> u64 {
        let maker_side = taker_side.opposite();
        let side = self.ladder.side(maker_side);
        let mut avail = 0u64;

        let limit_tick = match maker_side {
            Side::Ask => {
                // Bids match asks with tick <= limit_price - base_price
                if limit_price.0 < self.ladder.base_price {
                    return 0;
                }
                let off = (limit_price.0 - self.ladder.base_price) as usize;
                let end = off.min(self.config.tick_count - 1);
                for tick in 0..=end {
                    let level = &side.levels[tick];
                    if level.order_count == 0 {
                        continue;
                    }
                    if taker_owner == 0 || stp == StpMode::None {
                        avail = avail.saturating_add(level.total_qty);
                        if avail >= needed {
                            return avail;
                        }
                    } else {
                        let mut curr = level.head;
                        while curr != SENTINEL {
                            let slot = self.arena.get(curr).expect("valid slot");
                            if self.arena.owner_id(curr) == taker_owner {
                                match stp {
                                    StpMode::None => {}
                                    StpMode::CancelResting => {
                                        curr = slot.next;
                                        continue;
                                    }
                                    StpMode::CancelTaker | StpMode::CancelBoth => return avail,
                                }
                            }
                            avail = avail.saturating_add(slot.qty);
                            if avail >= needed {
                                return avail;
                            }
                            curr = slot.next;
                        }
                    }
                }
                return avail;
            }
            Side::Bid => {
                if limit_price.0 >= self.ladder.base_price + self.config.tick_count as u64 {
                    0
                } else if limit_price.0 < self.ladder.base_price {
                    return 0;
                } else {
                    (limit_price.0 - self.ladder.base_price) as usize
                }
            }
        };

        for tick in (limit_tick..self.config.tick_count).rev() {
            let level = &side.levels[tick];
            if level.order_count == 0 {
                continue;
            }
            if taker_owner == 0 || stp == StpMode::None {
                avail = avail.saturating_add(level.total_qty);
                if avail >= needed {
                    return avail;
                }
            } else {
                let mut curr = level.head;
                while curr != SENTINEL {
                    let slot = self.arena.get(curr).expect("valid slot");
                    if self.arena.owner_id(curr) == taker_owner {
                        match stp {
                            StpMode::None => {}
                            StpMode::CancelResting => {
                                curr = slot.next;
                                continue;
                            }
                            StpMode::CancelTaker | StpMode::CancelBoth => return avail,
                        }
                    }
                    avail = avail.saturating_add(slot.qty);
                    if avail >= needed {
                        return avail;
                    }
                    curr = slot.next;
                }
            }
        }
        avail
    }

    /// Submits a market order into caller-owned `events` buffer.
    pub fn submit_market_into(
        &mut self,
        id: OrderId,
        side: Side,
        qty: u64,
        events: &mut Vec<Event>,
    ) -> Result<(), FlatError> {
        self.ensure_event_capacity(events)?;
        events.clear();
        self.submit_market_to_sink(id, side, qty, events)
    }

    /// Submits a market order emitting events inline to any [`EventSink`].
    #[inline]
    pub fn submit_market_to_sink<S: EventSink>(
        &mut self,
        id: OrderId,
        side: Side,
        qty: u64,
        sink: &mut S,
    ) -> Result<(), FlatError> {
        self.submit_market_ext(id, side, qty, 0, StpMode::None, sink)
    }

    /// Extended market order supporting `owner_id` and [`StpMode`].
    pub fn submit_market_ext<S: EventSink>(
        &mut self,
        id: OrderId,
        side: Side,
        qty: u64,
        owner_id: u32,
        stp: StpMode,
        sink: &mut S,
    ) -> Result<(), FlatError> {
        if id.0 > MAX_ORDER_ID {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::OrderIdOutOfRange);
            return Ok(());
        }
        if qty == 0 {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::ZeroQuantity);
            return Ok(());
        }
        if qty > MAX_ORDER_QTY {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::QuantityOutOfRange);
            return Ok(());
        }
        if self.id_index.contains(id) {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::DuplicateOrderId);
            return Ok(());
        }

        let ack_seq = self.take_seq();
        sink.emit_ack(ack_seq, id, None);

        let maker_side = side.opposite();
        let mut remaining = qty;

        while remaining > 0 {
            let best_tick = match maker_side {
                Side::Bid => self.ladder.bids.best_bid_tick(),
                Side::Ask => self.ladder.asks.best_ask_tick(),
            };

            let Some(maker_tick) = best_tick else {
                break;
            };

            let (consumed, aborted) = Self::consume_level_sink(
                &mut self.ladder,
                &mut self.arena,
                &mut self.id_index,
                &mut self.next_seq,
                maker_side,
                maker_tick,
                id,
                owner_id,
                stp,
                remaining,
                sink,
            );
            remaining -= consumed;
            if aborted {
                return Ok(());
            }
        }

        if remaining > 0 {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::MarketUnfilled);
        }

        Ok(())
    }

    /// Cancels a resting order into caller-owned `events` buffer.
    pub fn cancel_into(&mut self, id: OrderId, events: &mut Vec<Event>) -> Result<(), FlatError> {
        self.ensure_event_capacity(events)?;
        events.clear();
        self.cancel_to_sink(id, events)
    }

    /// Cancels a resting order by ID, emitting events inline to any [`EventSink`].
    #[inline]
    pub fn cancel_to_sink<S: EventSink>(
        &mut self,
        id: OrderId,
        sink: &mut S,
    ) -> Result<(), FlatError> {
        if id.0 > MAX_ORDER_ID {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::OrderIdOutOfRange);
            return Ok(());
        }

        let slot_idx = match self.id_index.remove(id) {
            Some(idx) => idx,
            None => {
                Self::push_reject(sink, self.take_seq(), id, RejectReason::UnknownCancel);
                return Ok(());
            }
        };

        let slot = *self.arena.get(slot_idx).expect("valid slot");
        let tick_idx = slot.price_tick as usize;
        let side = slot.side;
        let price = self.ladder.tick_to_price(tick_idx);

        let new_total =
            self.ladder
                .side_mut(side)
                .remove_order(tick_idx, slot_idx, &mut self.arena);

        self.arena.free(slot_idx);

        sink.emit(Event::Cancel {
            seq: self.take_seq(),
            id,
        });
        sink.emit(Event::Delta {
            seq: self.take_seq(),
            side,
            price,
            new_total_qty: new_total,
        });

        Ok(())
    }

    /// Decrements a resting order's quantity directly via its [`OrderHandle`] without
    /// needing to supply the price (preserves FIFO queue priority). Returns `false`
    /// if the handle is stale or `new_qty` is 0 or >= current qty.
    #[inline]
    pub fn reduce_qty_by_handle<S: EventSink>(
        &mut self,
        handle: OrderHandle,
        new_qty: u64,
        sink: &mut S,
    ) -> bool {
        let Some(slot_idx) = self.arena.resolve_handle(handle) else {
            return false;
        };
        let slot = *self.arena.get(slot_idx).expect("valid slot");
        if new_qty == 0 || new_qty >= slot.qty {
            return false;
        }
        let tick_idx = slot.price_tick as usize;
        let price = self.ladder.tick_to_price(tick_idx);
        let side = slot.side;
        let id = slot.id;
        let (new_total, _) = self
            .ladder
            .side_mut(side)
            .modify_order_qty(tick_idx, slot_idx, new_qty, &mut self.arena)
            .expect("quantity decrease cannot overflow");
        sink.emit_ack(self.take_seq(), id, Some(handle));
        sink.emit(Event::Delta {
            seq: self.take_seq(),
            side,
            price,
            new_total_qty: new_total,
        });
        true
    }

    /// Cancels a resting order directly using its generation-checked [`OrderHandle`].
    ///
    /// When the order was submitted with `index_order = false`, this path performs
    /// **zero hash computations and zero hash-table lookups**. If the handle is stale
    /// (already filled or cancelled), emits `Reject(UnknownCancel)` and returns `false`.
    #[inline]
    pub fn cancel_by_handle<S: EventSink>(&mut self, handle: OrderHandle, sink: &mut S) -> bool {
        let Some(slot_idx) = self.arena.resolve_handle(handle) else {
            Self::push_reject(
                sink,
                self.take_seq(),
                OrderId(0),
                RejectReason::UnknownCancel,
            );
            return false;
        };

        let slot = *self.arena.get(slot_idx).expect("valid slot");
        if self.arena.is_indexed(slot_idx) {
            self.id_index.remove(slot.id);
        }

        let tick_idx = slot.price_tick as usize;
        let side = slot.side;
        let price = self.ladder.tick_to_price(tick_idx);

        let new_total =
            self.ladder
                .side_mut(side)
                .remove_order(tick_idx, slot_idx, &mut self.arena);

        self.arena.free(slot_idx);

        sink.emit(Event::Cancel {
            seq: self.take_seq(),
            id: slot.id,
        });
        sink.emit(Event::Delta {
            seq: self.take_seq(),
            side,
            price,
            new_total_qty: new_total,
        });
        true
    }

    /// Modifies a resting order's quantity and/or price into caller-owned `events` buffer.
    ///
    /// - If `new_price == old_price` and `new_qty <= old_qty`:
    ///   Queue priority is preserved. Emits `Ack` then `Delta`.
    /// - If `new_price == old_price` and `new_qty > old_qty`:
    ///   Queue priority is lost (moves to end of level queue). Emits `Ack` then `Delta`.
    /// - If `new_price != old_price`:
    ///   Cancel-replace: unlinks from old level (emits `Ack` then old level `Delta`),
    ///   then executes crossed fills (if any) and rests remainder at `new_price` (emits new level `Delta`).
    /// - If `id` does not exist: emits `Reject(UnknownOrder)`.
    pub fn modify_into(
        &mut self,
        id: OrderId,
        new_qty: u64,
        new_price: Price,
        events: &mut Vec<Event>,
    ) -> Result<(), FlatError> {
        self.ensure_event_capacity(events)?;
        events.clear();
        self.modify_to_sink(id, new_qty, new_price, events)
    }

    /// Modifies a resting order by ID, emitting events inline to any [`EventSink`].
    #[inline]
    pub fn modify_to_sink<S: EventSink>(
        &mut self,
        id: OrderId,
        new_qty: u64,
        new_price: Price,
        sink: &mut S,
    ) -> Result<(), FlatError> {
        if id.0 > MAX_ORDER_ID {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::OrderIdOutOfRange);
            return Ok(());
        }
        if new_qty == 0 {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::ZeroQuantity);
            return Ok(());
        }
        if new_qty > MAX_ORDER_QTY {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::QuantityOutOfRange);
            return Ok(());
        }
        if new_price.0 == 0 {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::ZeroPrice);
            return Ok(());
        }
        if new_price.0 > MAX_PRICE {
            Self::push_reject(sink, self.take_seq(), id, RejectReason::PriceOutOfRange);
            return Ok(());
        }

        let new_tick_idx = self.resolve_tick(new_price)?;

        let slot_idx = match self.id_index.get(id) {
            Some(idx) => idx,
            None => {
                Self::push_reject(sink, self.take_seq(), id, RejectReason::UnknownOrder);
                return Ok(());
            }
        };

        let _ = self.modify_slot(slot_idx, new_qty, new_price, new_tick_idx, sink)?;
        Ok(())
    }

    /// Modifies a resting order directly using its generation-checked [`OrderHandle`].
    ///
    /// Returns the live handle after modification (`Some(handle)` if still resting;
    /// same handle on same-price qty modify, possibly new handle on price cancel-replace;
    /// `None` if fully filled or rejected). Zero hash lookup when `index_order = false`.
    pub fn modify_by_handle<S: EventSink>(
        &mut self,
        handle: OrderHandle,
        new_qty: u64,
        new_price: Price,
        sink: &mut S,
    ) -> Result<Option<OrderHandle>, FlatError> {
        if new_qty == 0 {
            Self::push_reject(
                sink,
                self.take_seq(),
                OrderId(0),
                RejectReason::ZeroQuantity,
            );
            return Ok(None);
        }
        if new_qty > MAX_ORDER_QTY {
            Self::push_reject(
                sink,
                self.take_seq(),
                OrderId(0),
                RejectReason::QuantityOutOfRange,
            );
            return Ok(None);
        }
        if new_price.0 == 0 {
            Self::push_reject(sink, self.take_seq(), OrderId(0), RejectReason::ZeroPrice);
            return Ok(None);
        }
        if new_price.0 > MAX_PRICE {
            Self::push_reject(
                sink,
                self.take_seq(),
                OrderId(0),
                RejectReason::PriceOutOfRange,
            );
            return Ok(None);
        }

        let new_tick_idx = self.resolve_tick(new_price)?;
        let Some(slot_idx) = self.arena.resolve_handle(handle) else {
            Self::push_reject(
                sink,
                self.take_seq(),
                OrderId(0),
                RejectReason::UnknownOrder,
            );
            return Ok(None);
        };

        self.modify_slot(slot_idx, new_qty, new_price, new_tick_idx, sink)
    }

    fn modify_slot<S: EventSink>(
        &mut self,
        slot_idx: u32,
        new_qty: u64,
        new_price: Price,
        new_tick_idx: usize,
        sink: &mut S,
    ) -> Result<Option<OrderHandle>, FlatError> {
        let slot = *self.arena.get(slot_idx).expect("valid slot");
        let id = slot.id;
        let old_tick_idx = slot.price_tick as usize;
        let old_price = self.ladder.tick_to_price(old_tick_idx);
        let side = slot.side;
        let old_qty = slot.qty;
        let owner_id = self.arena.owner_id(slot_idx);
        let indexed = self.arena.is_indexed(slot_idx);
        let current_handle = OrderHandle {
            slot: slot_idx,
            gen: self.arena.generation(slot_idx),
        };

        if new_price == old_price {
            if new_qty > old_qty {
                let diff = new_qty - old_qty;
                let current_total = self
                    .ladder
                    .side(side)
                    .get_level(old_tick_idx)
                    .map_or(0, |l| l.total_qty);
                if current_total
                    .checked_add(diff)
                    .is_none_or(|q| q > MAX_LEVEL_QTY)
                {
                    Self::push_reject(
                        sink,
                        self.take_seq(),
                        id,
                        RejectReason::LevelQuantityOverflow,
                    );
                    return Ok(Some(current_handle));
                }
            }

            let ack_seq = self.take_seq();
            sink.emit_ack(ack_seq, id, Some(current_handle));

            let (new_total, _) = self
                .ladder
                .side_mut(side)
                .modify_order_qty(old_tick_idx, slot_idx, new_qty, &mut self.arena)
                .expect("overflow checked above");

            sink.emit(Event::Delta {
                seq: self.take_seq(),
                side,
                price: old_price,
                new_total_qty: new_total,
            });

            return Ok(Some(current_handle));
        }

        // new_price != old_price: cancel-replace
        let old_level_total =
            self.ladder
                .side_mut(side)
                .remove_order(old_tick_idx, slot_idx, &mut self.arena);
        self.arena.free(slot_idx);
        if indexed {
            self.id_index.remove(id);
        }

        let ack_seq = self.take_seq();
        sink.emit_ack(ack_seq, id, None);

        sink.emit(Event::Delta {
            seq: self.take_seq(),
            side,
            price: old_price,
            new_total_qty: old_level_total,
        });

        let maker_side = side.opposite();
        let mut remaining = new_qty;

        while remaining > 0 {
            let best_tick = self.ladder.best_tick(maker_side);
            let Some(maker_tick) = best_tick else {
                break;
            };

            let maker_price = self.ladder.tick_to_price(maker_tick);
            let crosses_level = match side {
                Side::Bid => new_price >= maker_price,
                Side::Ask => new_price <= maker_price,
            };

            if !crosses_level {
                break;
            }

            let (consumed, _) = Self::consume_level_sink(
                &mut self.ladder,
                &mut self.arena,
                &mut self.id_index,
                &mut self.next_seq,
                maker_side,
                maker_tick,
                id,
                owner_id,
                StpMode::None,
                remaining,
                sink,
            );
            remaining -= consumed;
        }

        if remaining > 0 {
            let current_total = self
                .ladder
                .side(side)
                .get_level(new_tick_idx)
                .map_or(0, |l| l.total_qty);

            if current_total
                .checked_add(remaining)
                .is_none_or(|q| q > MAX_LEVEL_QTY)
            {
                Self::push_reject(
                    sink,
                    self.take_seq(),
                    id,
                    RejectReason::LevelQuantityOverflow,
                );
                return Ok(None);
            }

            let new_handle = self
                .arena
                .allocate_with_meta(id, side, new_tick_idx as u32, remaining, owner_id, indexed)
                .expect("arena has free capacity since old slot was freed");

            let new_total = self.ladder.side_mut(side).enqueue_order(
                new_tick_idx,
                new_handle.slot,
                remaining,
                &mut self.arena,
            );

            if indexed {
                self.id_index
                    .insert(id, new_handle.slot)
                    .expect("id index capacity");
            }

            sink.emit(Event::Delta {
                seq: self.take_seq(),
                side,
                price: new_price,
                new_total_qty: new_total,
            });
            return Ok(Some(new_handle));
        }

        Ok(None)
    }

    /// Returns the probe distance (number of buckets probed) for looking up `id` in the index.
    #[inline]
    pub fn index_probe_distance(&self, id: OrderId) -> usize {
        self.id_index.probe_distance(id)
    }

    /// Diagnostic cancellation returning the number of buckets shifted during backward-shift deletion.
    pub fn cancel_into_with_shift_count(
        &mut self,
        id: OrderId,
        events: &mut Vec<Event>,
    ) -> Result<usize, FlatError> {
        self.ensure_event_capacity(events)?;
        events.clear();

        if id.0 > MAX_ORDER_ID {
            Self::push_reject(events, self.take_seq(), id, RejectReason::OrderIdOutOfRange);
            return Ok(0);
        }

        let (slot_idx, buckets_moved) = match self.id_index.remove_with_shift_count(id) {
            (Some(idx), moved) => (idx, moved),
            (None, _) => {
                Self::push_reject(events, self.take_seq(), id, RejectReason::UnknownCancel);
                return Ok(0);
            }
        };

        let slot = *self.arena.get(slot_idx).expect("valid slot");
        let tick_idx = slot.price_tick as usize;
        let side = slot.side;
        let price = self.ladder.tick_to_price(tick_idx);

        let new_total =
            self.ladder
                .side_mut(side)
                .remove_order(tick_idx, slot_idx, &mut self.arena);

        self.arena.free(slot_idx);

        events.push(Event::Cancel {
            seq: self.take_seq(),
            id,
        });
        events.push(Event::Delta {
            seq: self.take_seq(),
            side,
            price,
            new_total_qty: new_total,
        });

        Ok(buckets_moved)
    }

    /// Helper to consume resting liquidity from a price level, supporting inline
    /// [`EventSink`], optional `id_index` skipping for handle-only orders, and STP.
    ///
    /// Returns `(taker_qty_filled, stp_aborted)`.
    #[allow(clippy::too_many_arguments)]
    fn consume_level_sink<S: EventSink>(
        ladder: &mut PriceLadder,
        arena: &mut OrderArena,
        id_index: &mut OrderIdIndex,
        next_seq: &mut u64,
        maker_side: Side,
        tick_idx: usize,
        taker_id: OrderId,
        taker_owner: u32,
        stp: StpMode,
        mut taker_qty: u64,
        sink: &mut S,
    ) -> (u64, bool) {
        let price = ladder.tick_to_price(tick_idx);
        let mut total_filled = 0u64;
        let mut total_removed = 0u64;
        let mut stp_aborted = false;

        let level = ladder
            .side_mut(maker_side)
            .get_level_mut(tick_idx)
            .expect("level");

        let mut curr_idx = level.head;
        let mut removed_orders = 0u32;

        while curr_idx != SENTINEL && taker_qty > 0 {
            let slot = *arena.get(curr_idx).expect("slot");

            // Self-Trade Prevention check (only when both orders share a non-zero owner).
            if taker_owner != 0 && stp != StpMode::None && arena.owner_id(curr_idx) == taker_owner {
                match stp {
                    StpMode::None => {}
                    StpMode::CancelResting => {
                        let next_idx = slot.next;
                        let seq = *next_seq;
                        *next_seq += 1;
                        sink.emit(Event::Cancel { seq, id: slot.id });
                        if arena.is_indexed(curr_idx) {
                            id_index.remove(slot.id);
                        }
                        arena.free(curr_idx);
                        total_removed += slot.qty;
                        removed_orders += 1;
                        curr_idx = next_idx;
                        continue;
                    }
                    StpMode::CancelTaker => {
                        let seq = *next_seq;
                        *next_seq += 1;
                        Self::push_reject(sink, seq, taker_id, RejectReason::SelfTradePrevented);
                        stp_aborted = true;
                        break;
                    }
                    StpMode::CancelBoth => {
                        let next_idx = slot.next;
                        let seq = *next_seq;
                        *next_seq += 1;
                        sink.emit(Event::Cancel { seq, id: slot.id });
                        if arena.is_indexed(curr_idx) {
                            id_index.remove(slot.id);
                        }
                        arena.free(curr_idx);
                        total_removed += slot.qty;
                        removed_orders += 1;
                        curr_idx = next_idx;

                        let rseq = *next_seq;
                        *next_seq += 1;
                        Self::push_reject(sink, rseq, taker_id, RejectReason::SelfTradePrevented);
                        stp_aborted = true;
                        break;
                    }
                }
            }

            let fill_qty = slot.qty.min(taker_qty);

            let seq = *next_seq;
            *next_seq += 1;

            sink.emit(Event::Fill {
                seq,
                fill: Fill {
                    maker_id: slot.id,
                    taker_id,
                    price,
                    qty: fill_qty,
                },
                taker_side: maker_side.opposite(),
            });

            total_filled += fill_qty;
            total_removed += fill_qty;
            taker_qty -= fill_qty;

            if fill_qty == slot.qty {
                let next_idx = slot.next;
                if arena.is_indexed(curr_idx) {
                    id_index.remove(slot.id);
                }
                arena.free(curr_idx);
                curr_idx = next_idx;
                removed_orders += 1;
            } else {
                arena.get_mut(curr_idx).expect("slot").qty -= fill_qty;
                break;
            }
        }

        if total_removed > 0 {
            level.head = curr_idx;
            level.order_count -= removed_orders;
            level.total_qty -= total_removed;
            let new_total = level.total_qty;

            if curr_idx == SENTINEL {
                level.tail = SENTINEL;
                ladder.side_mut(maker_side).clear_bit(tick_idx);
            } else {
                arena.get_mut(curr_idx).expect("slot").prev = SENTINEL;
            }

            let seq = *next_seq;
            *next_seq += 1;

            sink.emit(Event::Delta {
                seq,
                side: maker_side,
                price,
                new_total_qty: new_total,
            });
        }

        (total_filled, stp_aborted)
    }

    /// Generates a point-in-time snapshot of all resting levels.
    pub fn snapshot(&self) -> Snapshot {
        let mut bids = Vec::new();
        // High to low
        for tick in (0..self.config.tick_count).rev() {
            let level = self.ladder.bids.get_level(tick).unwrap();
            if level.order_count > 0 {
                bids.push((self.ladder.tick_to_price(tick), level.total_qty));
            }
        }

        let mut asks = Vec::new();
        // Low to high
        for tick in 0..self.config.tick_count {
            let level = self.ladder.asks.get_level(tick).unwrap();
            if level.order_count > 0 {
                asks.push((self.ladder.tick_to_price(tick), level.total_qty));
            }
        }

        Snapshot {
            seq: self.seq(),
            bids,
            asks,
        }
    }

    /// Iterates every resting order across bids and asks in exact price-time (FIFO) order,
    /// yielding `(Order, owner_id)`. Used for lossless migration to a sparse [`crate::OrderBook`]
    /// when a symbol's live spread exceeds the fixed dense tick window.
    pub fn for_each_resting_order<F: FnMut(Order, u32)>(&self, mut f: F) {
        for tick in (0..self.config.tick_count).rev() {
            let level = self.ladder.bids.get_level(tick).expect("valid tick");
            if level.order_count > 0 {
                let price = self.ladder.tick_to_price(tick);
                let mut curr = level.head;
                while curr != SENTINEL {
                    let slot = self.arena.get(curr).expect("valid slot");
                    f(
                        Order {
                            id: slot.id,
                            side: Side::Bid,
                            price,
                            qty: slot.qty,
                        },
                        self.arena.owner_id(curr),
                    );
                    curr = slot.next;
                }
            }
        }
        for tick in 0..self.config.tick_count {
            let level = self.ladder.asks.get_level(tick).expect("valid tick");
            if level.order_count > 0 {
                let price = self.ladder.tick_to_price(tick);
                let mut curr = level.head;
                while curr != SENTINEL {
                    let slot = self.arena.get(curr).expect("valid slot");
                    f(
                        Order {
                            id: slot.id,
                            side: Side::Ask,
                            price,
                            qty: slot.qty,
                        },
                        self.arena.owner_id(curr),
                    );
                    curr = slot.next;
                }
            }
        }
    }

    /// Computes a zero-allocation canonical SHA-256 digest of the **complete** book
    /// state: sequence number, every occupied bid/ask level in price order, and
    /// every resting order's `(id, qty, owner_id)` in exact FIFO queue order.
    ///
    /// Used by crash-recovery and replay equivalence proofs to verify bit-identical
    /// state reconstruction (not just aggregate L2 quantities).
    pub fn canonical_state_sha256(&self) -> [u8; 32] {
        let mut h = crate::sha256::Sha256::new();
        h.update_u64(self.seq());
        h.update_u64(self.arena.len() as u64);

        // Bids high to low
        for tick in (0..self.config.tick_count).rev() {
            let level = self.ladder.bids.get_level(tick).expect("valid tick");
            if level.order_count > 0 {
                h.update(&[0u8]);
                h.update_u64(self.ladder.tick_to_price(tick).0);
                h.update_u64(level.total_qty);
                h.update_u32(level.order_count);
                let mut curr = level.head;
                while curr != SENTINEL {
                    let slot = self.arena.get(curr).expect("valid slot");
                    h.update_u64(slot.id.0);
                    h.update_u64(slot.qty);
                    h.update_u32(self.arena.owner_id(curr));
                    curr = slot.next;
                }
            }
        }

        // Asks low to high
        for tick in 0..self.config.tick_count {
            let level = self.ladder.asks.get_level(tick).expect("valid tick");
            if level.order_count > 0 {
                h.update(&[1u8]);
                h.update_u64(self.ladder.tick_to_price(tick).0);
                h.update_u64(level.total_qty);
                h.update_u32(level.order_count);
                let mut curr = level.head;
                while curr != SENTINEL {
                    let slot = self.arena.get(curr).expect("valid slot");
                    h.update_u64(slot.id.0);
                    h.update_u64(slot.qty);
                    h.update_u32(self.arena.owner_id(curr));
                    curr = slot.next;
                }
            }
        }

        h.finalize()
    }
}
