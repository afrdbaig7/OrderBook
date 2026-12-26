//! Zero-overhead generic event sink abstraction for matching engines.
//!
//! Lets [`FlatBook`](crate::FlatBook) emit events inline into a caller-chosen
//! destination (e.g. a ring buffer writer, binary encoder, counter, or `Vec<Event>`)
//! without paying `Vec::push` capacity checks or forcing a fixed buffer layout.

#![forbid(unsafe_code)]

use crate::types::{Event, OrderHandle, OrderId};

/// Receives events emitted during order matching and lifecycle mutations.
pub trait EventSink {
    /// Emits a single engine event.
    fn emit(&mut self, event: Event);

    /// Emits an order acknowledgement along with an optional direct arena handle.
    ///
    /// Default implementation ignores the handle and emits [`Event::Ack`].
    #[inline(always)]
    fn emit_ack(&mut self, seq: u64, id: OrderId, _handle: Option<OrderHandle>) {
        self.emit(Event::Ack { seq, id });
    }
}

impl EventSink for Vec<Event> {
    #[inline(always)]
    fn emit(&mut self, event: Event) {
        self.push(event);
    }
}

/// Discards all emitted events (useful for isolating matching core cost in benchmarks).
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopSink;

impl EventSink for NoopSink {
    #[inline(always)]
    fn emit(&mut self, _event: Event) {}
}

/// Counts emitted events by category without storing them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CountingSink {
    pub total: u64,
    pub acks: u64,
    pub fills: u64,
    pub cancels: u64,
    pub rejects: u64,
    pub deltas: u64,
    pub last_seq: u64,
    pub last_handle: Option<OrderHandle>,
}

impl CountingSink {
    #[inline]
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

impl EventSink for CountingSink {
    #[inline(always)]
    fn emit(&mut self, event: Event) {
        self.total += 1;
        self.last_seq = event.seq();
        match event {
            Event::Ack { .. } => self.acks += 1,
            Event::Fill { .. } => self.fills += 1,
            Event::Cancel { .. } => self.cancels += 1,
            Event::Reject { .. } => self.rejects += 1,
            Event::Delta { .. } => self.deltas += 1,
        }
    }

    #[inline(always)]
    fn emit_ack(&mut self, seq: u64, id: OrderId, handle: Option<OrderHandle>) {
        self.last_handle = handle;
        self.emit(Event::Ack { seq, id });
    }
}
