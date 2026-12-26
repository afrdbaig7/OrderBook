//! Pure limit order book and matching engine.
//!
//! No I/O, no async, no locks — the book is owned by exactly one thread.
//! Fills always execute at the maker's price. FIFO within each level.
#![forbid(unsafe_code)]

pub mod book;
pub mod flat;
pub mod multi;
pub mod oms;
pub mod price_level;
pub mod sha256;
pub mod sink;
pub mod types;

pub use book::{OrderBook, Snapshot};
pub use flat::{FlatBook, FlatBookConfig, FlatError};
pub use multi::MultiSymbolBook;
pub use oms::{
    ApplyOutcome, Oms, OmsCounters, OmsOrder, OmsOrderState, VenueReconcileSnapshot, VenueReport,
};
pub use price_level::{LevelModifyResult, MatchResult, PriceLevel};
pub use sha256::{sha256, to_hex as sha256_hex, Sha256};
pub use sink::{CountingSink, EventSink, NoopSink};
pub use types::{
    Event, Fill, Order, OrderHandle, OrderId, Price, RejectReason, Side, StpMode, TimeInForce,
    MAX_BOOK_LEVELS_PER_SIDE, MAX_LEVEL_QTY, MAX_ORDER_ID, MAX_ORDER_QTY, MAX_PRICE,
    MAX_SAFE_INTEGER,
};
