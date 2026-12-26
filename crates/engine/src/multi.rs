//! Dense multi-symbol book router indexed directly by `symbol_id: u16`.
//!
//! Avoids hash maps on the hot path by storing preallocated [`FlatBook`] slots
//! in a contiguous array keyed by compact symbol locates (matching Nasdaq ITCH
//! `stock_locate` semantics).

#![forbid(unsafe_code)]

use crate::flat::{FlatBook, FlatBookConfig, FlatError};
use crate::sink::EventSink;
use crate::types::{Order, OrderHandle, OrderId, Price, Side, StpMode, TimeInForce};

/// Fixed-capacity multi-symbol matching engine router.
pub struct MultiSymbolBook {
    books: Box<[Option<FlatBook>]>,
    active_count: usize,
}

impl MultiSymbolBook {
    /// Creates a router able to hold symbols with locate IDs in `0..max_symbols`.
    pub fn new(max_symbols: usize) -> Self {
        let mut books = Vec::with_capacity(max_symbols);
        books.resize_with(max_symbols, || None);
        Self {
            books: books.into_boxed_slice(),
            active_count: 0,
        }
    }

    /// Registers a symbol using a preallocated [`FlatBook`] with auto-recentering enabled.
    pub fn register_symbol(
        &mut self,
        symbol_id: u16,
        config: FlatBookConfig,
        auto_recenter: bool,
    ) -> Result<(), FlatError> {
        let idx = symbol_id as usize;
        if idx >= self.books.len() {
            return Err(FlatError::InvalidConfig("symbol_id out of router bounds"));
        }
        let mut book = FlatBook::new(config)?;
        book.set_auto_recenter(auto_recenter);
        if self.books[idx].is_none() {
            self.active_count += 1;
        }
        self.books[idx] = Some(book);
        Ok(())
    }

    #[inline(always)]
    pub fn get(&self, symbol_id: u16) -> Option<&FlatBook> {
        self.books.get(symbol_id as usize).and_then(Option::as_ref)
    }

    #[inline(always)]
    pub fn get_mut(&mut self, symbol_id: u16) -> Option<&mut FlatBook> {
        self.books
            .get_mut(symbol_id as usize)
            .and_then(Option::as_mut)
    }

    #[inline]
    pub fn active_symbols(&self) -> usize {
        self.active_count
    }

    /// Submits a limit order routed directly by array index `symbol_id`.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn submit_limit<S: EventSink>(
        &mut self,
        symbol_id: u16,
        order: Order,
        owner_id: u32,
        tif: TimeInForce,
        stp: StpMode,
        index_order: bool,
        sink: &mut S,
    ) -> Result<Option<OrderHandle>, FlatError> {
        let book = self
            .get_mut(symbol_id)
            .ok_or(FlatError::InvalidConfig("unregistered symbol_id"))?;
        book.submit_limit_ext(order, owner_id, tif, stp, index_order, sink)
    }

    /// Submits a market order routed directly by array index `symbol_id`.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn submit_market<S: EventSink>(
        &mut self,
        symbol_id: u16,
        id: OrderId,
        side: Side,
        qty: u64,
        owner_id: u32,
        stp: StpMode,
        sink: &mut S,
    ) -> Result<(), FlatError> {
        let book = self
            .get_mut(symbol_id)
            .ok_or(FlatError::InvalidConfig("unregistered symbol_id"))?;
        book.submit_market_ext(id, side, qty, owner_id, stp, sink)
    }

    /// Cancels by direct handle on the target symbol (zero hash lookup if unindexed).
    #[inline]
    pub fn cancel_by_handle<S: EventSink>(
        &mut self,
        symbol_id: u16,
        handle: OrderHandle,
        sink: &mut S,
    ) -> bool {
        match self.get_mut(symbol_id) {
            Some(book) => book.cancel_by_handle(handle, sink),
            None => false,
        }
    }

    /// Modifies by direct handle on the target symbol.
    #[inline]
    pub fn modify_by_handle<S: EventSink>(
        &mut self,
        symbol_id: u16,
        handle: OrderHandle,
        new_qty: u64,
        new_price: Price,
        sink: &mut S,
    ) -> Result<Option<OrderHandle>, FlatError> {
        let book = self
            .get_mut(symbol_id)
            .ok_or(FlatError::InvalidConfig("unregistered symbol_id"))?;
        book.modify_by_handle(handle, new_qty, new_price, sink)
    }
}
