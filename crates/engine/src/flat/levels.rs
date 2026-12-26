//! Fixed price ladder with hierarchical bitmap price discovery.
//!
//! Uses 64-bit integer words and summary masks with portable CPU intrinsics
//! (`trailing_zeros` and `leading_zeros`) for single-cycle best bid and ask lookup.

#![forbid(unsafe_code)]

use super::arena::SENTINEL;
use crate::types::{Price, RejectReason, Side};

/// Aggregate state for a single price tick (padded to 32 bytes and 32-byte aligned).
#[repr(C, align(32))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Level {
    pub total_qty: u64,
    pub head: u32,
    pub tail: u32,
    pub order_count: u32,
    pub _pad: [u8; 12],
}

impl Default for Level {
    #[inline]
    fn default() -> Self {
        Self {
            total_qty: 0,
            head: SENTINEL,
            tail: SENTINEL,
            order_count: 0,
            _pad: [0; 12],
        }
    }
}

/// Hierarchical bitmap for instant best-price resolution over up to 4,096 ticks.
///
/// Inlines the 64-word bitmap (`[u64; 64]`) directly in the struct beside `summary`
/// to eliminate pointer dereferencing and heap cache-misses on the hot path.
#[derive(Clone, Debug)]
pub struct LevelSide {
    pub levels: Box<[Level]>,
    words: [u64; 64],
    summary: u64,
    tick_count: usize,
    num_words: usize,
}

impl LevelSide {
    pub fn new(tick_count: usize) -> Self {
        assert!(tick_count > 0, "tick count must be positive");
        let num_words = tick_count.div_ceil(64);
        assert!(
            num_words <= 64,
            "summary mask currently supports up to 64 words (4096 ticks)"
        );

        Self {
            levels: vec![Level::default(); tick_count].into_boxed_slice(),
            words: [0u64; 64],
            summary: 0,
            tick_count,
            num_words,
        }
    }

    #[inline(always)]
    pub fn set_bit(&mut self, tick_idx: usize) {
        let word_idx = (tick_idx / 64) & 63;
        let bit_idx = tick_idx % 64;
        self.words[word_idx] |= 1u64 << bit_idx;
        self.summary |= 1u64 << word_idx;
    }

    #[inline(always)]
    pub fn clear_bit(&mut self, tick_idx: usize) {
        let word_idx = (tick_idx / 64) & 63;
        let bit_idx = tick_idx % 64;
        self.words[word_idx] &= !(1u64 << bit_idx);
        if self.words[word_idx] == 0 {
            self.summary &= !(1u64 << word_idx);
        }
    }

    /// Finds lowest occupied tick index (Best Ask) in ~1 cycle via `trailing_zeros`.
    #[inline(always)]
    pub fn best_ask_tick(&self) -> Option<usize> {
        if self.summary == 0 {
            return None;
        }
        let word_idx = (self.summary.trailing_zeros() as usize) & 63;
        let bit_idx = self.words[word_idx].trailing_zeros() as usize;
        let tick = word_idx * 64 + bit_idx;
        if tick < self.tick_count {
            Some(tick)
        } else {
            None
        }
    }

    /// Finds highest occupied tick index (Best Bid) in ~1 cycle via `leading_zeros`.
    #[inline(always)]
    pub fn best_bid_tick(&self) -> Option<usize> {
        if self.summary == 0 {
            return None;
        }
        // Highest word with bits
        let word_idx = (63 - (self.summary.leading_zeros() as usize)) & 63;
        if word_idx >= self.num_words {
            return None;
        }
        let bit_idx = self.words[word_idx].leading_zeros() as usize;
        let tick = word_idx * 64 + (63 - bit_idx);
        if tick < self.tick_count {
            Some(tick)
        } else {
            None
        }
    }

    #[inline]
    pub fn get_level(&self, tick_idx: usize) -> Option<&Level> {
        self.levels.get(tick_idx)
    }

    #[inline]
    pub fn get_level_mut(&mut self, tick_idx: usize) -> Option<&mut Level> {
        self.levels.get_mut(tick_idx)
    }

    #[inline(always)]
    pub fn enqueue_order(
        &mut self,
        tick_idx: usize,
        slot_idx: u32,
        qty: u64,
        arena: &mut super::arena::OrderArena,
    ) -> u64 {
        let was_empty = self.levels[tick_idx].head == SENTINEL;
        let new_total = {
            let level = &mut self.levels[tick_idx];
            if was_empty {
                level.head = slot_idx;
                level.tail = slot_idx;
            } else {
                let old_tail = level.tail;
                arena.get_mut(old_tail).expect("slot").next = slot_idx;
                arena.get_mut(slot_idx).expect("slot").prev = old_tail;
                level.tail = slot_idx;
            }
            level.total_qty += qty;
            level.order_count += 1;
            level.total_qty
        };

        if was_empty {
            self.set_bit(tick_idx);
        }

        new_total
    }

    #[inline(always)]
    pub fn remove_order(
        &mut self,
        tick_idx: usize,
        slot_idx: u32,
        arena: &mut super::arena::OrderArena,
    ) -> u64 {
        let slot = *arena.get(slot_idx).expect("valid slot");
        let (now_empty, new_total) = {
            let level = &mut self.levels[tick_idx];

            if slot.prev == SENTINEL {
                level.head = slot.next;
            } else {
                arena.get_mut(slot.prev).expect("prev").next = slot.next;
            }

            if slot.next == SENTINEL {
                level.tail = slot.prev;
            } else {
                arena.get_mut(slot.next).expect("next").prev = slot.prev;
            }

            level.total_qty -= slot.qty;
            level.order_count -= 1;
            (level.head == SENTINEL, level.total_qty)
        };

        if now_empty {
            self.clear_bit(tick_idx);
        }

        new_total
    }

    /// Modifies the quantity of a resting order at `tick_idx`.
    ///
    /// - If `new_qty <= old_qty`: Queue priority is preserved (order stays in place).
    /// - If `new_qty > old_qty`: Order loses priority and is moved to the back (tail) of the queue.
    ///
    /// Returns `Ok((new_level_total, priority_lost))` or `Err(RejectReason::LevelQuantityOverflow)`.
    #[inline(always)]
    pub fn modify_order_qty(
        &mut self,
        tick_idx: usize,
        slot_idx: u32,
        new_qty: u64,
        arena: &mut super::arena::OrderArena,
    ) -> Result<(u64, bool), RejectReason> {
        let old_qty = arena.get(slot_idx).expect("valid slot").qty;

        if new_qty == old_qty {
            return Ok((self.levels[tick_idx].total_qty, false));
        }

        if new_qty < old_qty {
            let diff = old_qty - new_qty;
            self.levels[tick_idx].total_qty -= diff;
            arena.get_mut(slot_idx).expect("valid slot").qty = new_qty;
            return Ok((self.levels[tick_idx].total_qty, false));
        }

        let diff = new_qty - old_qty;
        let new_total = match self.levels[tick_idx].total_qty.checked_add(diff) {
            Some(t) if t <= crate::types::MAX_LEVEL_QTY => t,
            _ => return Err(RejectReason::LevelQuantityOverflow),
        };

        self.levels[tick_idx].total_qty = new_total;
        arena.get_mut(slot_idx).expect("valid slot").qty = new_qty;

        let level = &mut self.levels[tick_idx];
        if level.tail != slot_idx {
            // Unlink from current position
            let prev = arena.get(slot_idx).expect("slot").prev;
            let next = arena.get(slot_idx).expect("slot").next;

            if prev == SENTINEL {
                level.head = next;
            } else {
                arena.get_mut(prev).expect("prev").next = next;
            }

            if next != SENTINEL {
                arena.get_mut(next).expect("next").prev = prev;
            }

            // Append to tail
            let old_tail = level.tail;
            arena.get_mut(old_tail).expect("tail").next = slot_idx;
            let curr = arena.get_mut(slot_idx).expect("slot");
            curr.prev = old_tail;
            curr.next = SENTINEL;
            level.tail = slot_idx;
        }

        Ok((new_total, true))
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.summary == 0
    }

    /// Lowest occupied tick index on this side (O(1) via `trailing_zeros`).
    #[inline(always)]
    pub fn min_tick(&self) -> Option<usize> {
        self.best_ask_tick()
    }

    /// Highest occupied tick index on this side (O(1) via `leading_zeros`).
    #[inline(always)]
    pub fn max_tick(&self) -> Option<usize> {
        self.best_bid_tick()
    }

    /// Shifts every occupied level by `delta` (`new_tick = old_tick + delta`) in-place
    /// with zero heap allocations, rebuilding the summary/word bitmap and updating
    /// `slot.price_tick` for every resting order on this side.
    ///
    /// Caller must verify beforehand that every occupied tick stays within `[0, tick_count)`.
    pub fn shift_levels(&mut self, delta: isize, arena: &mut super::arena::OrderArena) {
        if delta == 0 || self.summary == 0 {
            return;
        }

        // Clear bitmap first; we set new bits as levels move.
        self.words.fill(0);
        self.summary = 0;

        if delta < 0 {
            let shift = (-delta) as usize;
            for old_tick in shift..self.tick_count {
                let level = self.levels[old_tick];
                if level.order_count > 0 {
                    let new_tick = old_tick - shift;
                    self.levels[new_tick] = level;
                    self.levels[old_tick] = Level::default();
                    self.set_bit(new_tick);
                    let mut curr = level.head;
                    while curr != SENTINEL {
                        let slot = arena.get_mut(curr).expect("valid slot");
                        slot.price_tick = new_tick as u32;
                        curr = slot.next;
                    }
                }
            }
        } else {
            let shift = delta as usize;
            for old_tick in (0..self.tick_count - shift).rev() {
                let level = self.levels[old_tick];
                if level.order_count > 0 {
                    let new_tick = old_tick + shift;
                    self.levels[new_tick] = level;
                    self.levels[old_tick] = Level::default();
                    self.set_bit(new_tick);
                    let mut curr = level.head;
                    while curr != SENTINEL {
                        let slot = arena.get_mut(curr).expect("valid slot");
                        slot.price_tick = new_tick as u32;
                        curr = slot.next;
                    }
                }
            }
        }
    }
}

/// Price ladder containing both bid and ask sides.
#[derive(Clone, Debug)]
pub struct PriceLadder {
    pub base_price: u64,
    pub tick_count: usize,
    pub bids: LevelSide,
    pub asks: LevelSide,
}

impl PriceLadder {
    pub fn new(base_price: u64, tick_count: usize) -> Self {
        Self {
            base_price,
            tick_count,
            bids: LevelSide::new(tick_count),
            asks: LevelSide::new(tick_count),
        }
    }

    /// Maps external Price into tick index `[0, tick_count)`.
    #[inline(always)]
    pub fn price_to_tick(&self, price: Price) -> Option<usize> {
        if price.0 < self.base_price {
            return None;
        }
        let offset = (price.0 - self.base_price) as usize;
        if offset < self.tick_count {
            Some(offset)
        } else {
            None
        }
    }

    /// Maps tick index to external Price.
    #[inline(always)]
    pub fn tick_to_price(&self, tick_idx: usize) -> Price {
        Price(self.base_price + tick_idx as u64)
    }

    #[inline]
    pub fn side(&self, side: Side) -> &LevelSide {
        match side {
            Side::Bid => &self.bids,
            Side::Ask => &self.asks,
        }
    }

    #[inline]
    pub fn side_mut(&mut self, side: Side) -> &mut LevelSide {
        match side {
            Side::Bid => &mut self.bids,
            Side::Ask => &mut self.asks,
        }
    }

    #[inline(always)]
    pub fn best_tick(&self, side: Side) -> Option<usize> {
        match side {
            Side::Bid => self.bids.best_bid_tick(),
            Side::Ask => self.asks.best_ask_tick(),
        }
    }

    /// Recenters the dense tick window around `target_price` without heap allocation,
    /// provided all currently resting orders fit inside the new window alongside `target_price`.
    ///
    /// Returns `Some(true)` if the window shifted, `Some(false)` if `target_price` was already
    /// inside the window, or `None` if live resting orders span too wide to fit.
    pub fn recenter_to(
        &mut self,
        target_price: u64,
        arena: &mut super::arena::OrderArena,
    ) -> Option<bool> {
        let tc = self.tick_count as u64;
        if target_price == 0 || target_price > crate::types::MAX_PRICE {
            return None;
        }
        if target_price >= self.base_price && target_price < self.base_price + tc {
            return Some(false);
        }

        let half = tc / 2;
        let max_base = crate::types::MAX_PRICE.saturating_sub(tc - 1).max(1);
        let ideal_base = target_price.saturating_sub(half).clamp(1, max_base);

        // Compute extreme prices across all live orders.
        let mut min_live = target_price;
        let mut max_live = target_price;
        for side in [&self.bids, &self.asks] {
            if let Some(t) = side.min_tick() {
                min_live = min_live.min(self.tick_to_price(t).0);
            }
            if let Some(t) = side.max_tick() {
                max_live = max_live.max(self.tick_to_price(t).0);
            }
        }

        // Cannot fit if the live spread plus target exceeds tick_count.
        if max_live - min_live >= tc {
            return None;
        }

        // Adjust ideal_base minimally so [new_base, new_base + tc) covers [min_live, max_live].
        let mut new_base = ideal_base;
        if min_live < new_base {
            new_base = min_live;
        }
        if max_live >= new_base + tc {
            new_base = max_live - tc + 1;
        }
        new_base = new_base.clamp(1, max_base);

        if min_live < new_base || max_live >= new_base + tc {
            return None;
        }

        if new_base == self.base_price {
            return Some(false);
        }

        let delta = self.base_price as i128 - new_base as i128;
        if delta.unsigned_abs() >= self.tick_count as u128 {
            debug_assert!(self.bids.is_empty() && self.asks.is_empty());
            self.base_price = new_base;
            return Some(true);
        }

        let shift = delta as isize;
        self.bids.shift_levels(shift, arena);
        self.asks.shift_levels(shift, arena);
        self.base_price = new_base;
        Some(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bitmap_parity_with_linear_scan() {
        let mut side = LevelSide::new(512);
        assert_eq!(side.best_ask_tick(), None);
        assert_eq!(side.best_bid_tick(), None);

        // Test boundary ticks: 0, 63, 64, 127, 128, 511
        let test_ticks = [0, 1, 63, 64, 65, 127, 128, 255, 256, 510, 511];

        for &t in &test_ticks {
            side.set_bit(t);
        }

        assert_eq!(side.best_ask_tick(), Some(0));
        assert_eq!(side.best_bid_tick(), Some(511));

        // Clear tick 0
        side.clear_bit(0);
        assert_eq!(side.best_ask_tick(), Some(1));

        // Clear tick 511
        side.clear_bit(511);
        assert_eq!(side.best_bid_tick(), Some(510));

        // Verify that best_ask_tick and best_bid_tick match brute-force scans
        for (i, w) in side.words[..side.num_words].iter().enumerate() {
            for b in 0..64 {
                let tick = i * 64 + b;
                if tick >= 512 {
                    continue;
                }
                let bit_set = (w & (1 << b)) != 0;
                let expected_set = test_ticks.contains(&tick) && tick != 0 && tick != 511;
                assert_eq!(bit_set, expected_set, "mismatch at tick {tick}");
            }
        }
    }

    #[test]
    fn level_cache_alignment_and_size() {
        assert_eq!(std::mem::size_of::<Level>(), 32);
        assert_eq!(std::mem::align_of::<Level>(), 32);
    }
}
