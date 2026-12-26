//! Preallocated order arena with safe index-linked intrusive queues.
//!
//! Slots are stored in a preallocated contiguous `Box<[Slot]>`. A singly-linked
//! free list manages available slots using `u32` indices. Empty links are
//! initialized to [`SENTINEL`]. Reused slots are completely reset.

#![forbid(unsafe_code)]

use crate::types::{OrderHandle, OrderId, Side};

pub const SENTINEL: u32 = u32::MAX;

/// Top bit of the per-slot metadata word indicates whether the order was inserted
/// into `OrderIdIndex`. Keeping it outside `Slot` keeps `Slot` at 32 bytes.
const INDEXED_BIT: u32 = 1u32 << 31;
/// Remaining 31 bits store the owner/trader identifier used for STP checks.
pub const MAX_OWNER_ID: u32 = !INDEXED_BIT;

/// A single order storage slot (exactly 32 bytes, 32-byte aligned to fit half a 64-byte cache line).
#[repr(C, align(32))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Slot {
    pub id: OrderId,
    pub qty: u64,
    pub price_tick: u32,
    pub prev: u32,
    pub next: u32,
    pub side: Side,
    pub _pad: [u8; 3],
}

impl Default for Slot {
    #[inline]
    fn default() -> Self {
        Self {
            id: OrderId(0),
            qty: 0,
            price_tick: 0,
            prev: SENTINEL,
            next: SENTINEL,
            side: Side::Bid,
            _pad: [0; 3],
        }
    }
}

/// Contiguous order storage with constant-time allocation, reuse, and
/// parallel generation/owner metadata so [`Slot`] stays strictly 32 bytes.
#[derive(Clone, Debug)]
pub struct OrderArena {
    slots: Box<[Slot]>,
    /// Per-slot generation counter incremented on every free (starts at 1; never 0).
    generations: Box<[u32]>,
    /// Per-slot metadata: bit 31 = indexed in `OrderIdIndex`, bits 0..30 = owner_id (0 = none).
    meta: Box<[u32]>,
    free_head: u32,
    allocated_count: usize,
    capacity: usize,
}

impl OrderArena {
    /// Preallocates storage for up to `capacity` resting orders.
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "arena capacity must be positive");
        assert!(
            capacity <= (u32::MAX - 1) as usize,
            "arena capacity exceeds u32 limit"
        );

        let mut slots = vec![Slot::default(); capacity].into_boxed_slice();
        for i in 0..(capacity - 1) {
            slots[i].next = (i + 1) as u32;
        }
        slots[capacity - 1].next = SENTINEL;

        Self {
            slots,
            generations: vec![1u32; capacity].into_boxed_slice(),
            meta: vec![0u32; capacity].into_boxed_slice(),
            free_head: 0,
            allocated_count: 0,
            capacity,
        }
    }

    /// Allocates a slot index from the free list (indexed, owner 0).
    /// Returns `None` if the arena is at full capacity.
    #[inline]
    pub fn allocate(&mut self, id: OrderId, side: Side, price_tick: u32, qty: u64) -> Option<u32> {
        self.allocate_with_meta(id, side, price_tick, qty, 0, true)
            .map(|h| h.slot)
    }

    /// Allocates a slot with owner metadata and `indexed` tracking, returning a
    /// generation-checked [`OrderHandle`].
    #[inline]
    pub fn allocate_with_meta(
        &mut self,
        id: OrderId,
        side: Side,
        price_tick: u32,
        qty: u64,
        owner_id: u32,
        indexed: bool,
    ) -> Option<OrderHandle> {
        if self.free_head == SENTINEL {
            return None;
        }

        let idx = self.free_head;
        let idx_usize = idx as usize;
        self.free_head = self.slots[idx_usize].next;

        // Reset the slot completely on reuse
        self.slots[idx_usize] = Slot {
            id,
            qty,
            price_tick,
            prev: SENTINEL,
            next: SENTINEL,
            side,
            _pad: [0; 3],
        };

        let masked_owner = owner_id & MAX_OWNER_ID;
        self.meta[idx_usize] = if indexed {
            masked_owner | INDEXED_BIT
        } else {
            masked_owner
        };
        let gen = self.generations[idx_usize];

        self.allocated_count += 1;
        Some(OrderHandle { slot: idx, gen })
    }

    #[inline(always)]
    pub fn free(&mut self, idx: u32) {
        let idx_usize = idx as usize;
        assert!(idx_usize < self.capacity, "invalid slot index");
        let slot = &mut self.slots[idx_usize];
        slot.id = OrderId(0);
        slot.qty = 0;
        slot.prev = SENTINEL;
        slot.next = self.free_head;
        self.free_head = idx;
        self.meta[idx_usize] = 0;
        // Increment generation (skip 0 so OrderHandle::INVALID never aliases a live slot).
        let next_gen = self.generations[idx_usize].wrapping_add(1);
        self.generations[idx_usize] = if next_gen == 0 { 1 } else { next_gen };
        self.allocated_count -= 1;
    }

    /// Validates a handle against slot bounds, generation, and live status.
    #[inline(always)]
    pub fn resolve_handle(&self, handle: OrderHandle) -> Option<u32> {
        let idx = handle.slot as usize;
        if handle.gen == 0 || idx >= self.capacity {
            return None;
        }
        if self.generations[idx] != handle.gen || self.slots[idx].id.0 == 0 {
            return None;
        }
        Some(handle.slot)
    }

    #[inline(always)]
    pub fn generation(&self, idx: u32) -> u32 {
        self.generations[idx as usize]
    }

    #[inline(always)]
    pub fn owner_id(&self, idx: u32) -> u32 {
        self.meta[idx as usize] & MAX_OWNER_ID
    }

    #[inline(always)]
    pub fn is_indexed(&self, idx: u32) -> bool {
        (self.meta[idx as usize] & INDEXED_BIT) != 0
    }

    #[inline(always)]
    pub fn set_indexed(&mut self, idx: u32, indexed: bool) {
        if indexed {
            self.meta[idx as usize] |= INDEXED_BIT;
        } else {
            self.meta[idx as usize] &= !INDEXED_BIT;
        }
    }

    #[inline]
    pub fn get(&self, idx: u32) -> Option<&Slot> {
        self.slots.get(idx as usize)
    }

    #[inline]
    pub fn get_mut(&mut self, idx: u32) -> Option<&mut Slot> {
        self.slots.get_mut(idx as usize)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.allocated_count
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.allocated_count == 0
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arena_alloc_and_free_cycles() {
        let mut arena = OrderArena::new(3);
        assert_eq!(arena.capacity(), 3);
        assert_eq!(arena.len(), 0);

        let _i0 = arena.allocate(OrderId(10), Side::Bid, 5, 100).expect("i0");
        let i1 = arena.allocate(OrderId(20), Side::Ask, 6, 200).expect("i1");
        let _i2 = arena.allocate(OrderId(30), Side::Bid, 7, 300).expect("i2");
        assert_eq!(arena.len(), 3);
        assert!(arena.allocate(OrderId(40), Side::Ask, 8, 400).is_none());

        arena.free(i1);
        assert_eq!(arena.len(), 2);

        // Reused slot should have new clean values
        let i3 = arena.allocate(OrderId(50), Side::Ask, 9, 500).expect("i3");
        assert_eq!(i3, i1);
        let slot = arena.get(i3).expect("slot");
        assert_eq!(slot.id, OrderId(50));
        assert_eq!(slot.qty, 500);
        assert_eq!(slot.prev, SENTINEL);
        assert_eq!(slot.next, SENTINEL);
    }

    #[test]
    fn slot_cache_alignment_and_size() {
        assert_eq!(std::mem::size_of::<Slot>(), 32);
        assert_eq!(std::mem::align_of::<Slot>(), 32);
    }
}
