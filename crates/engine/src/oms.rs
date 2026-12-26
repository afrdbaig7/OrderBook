//! Strict, `#![forbid(unsafe_code)]` Order Management System (OMS) state machine.
//!
//! Designed for deterministic simulation testing (DST) and real venue adapters:
//! - Explicit lifecycle transitions (`PendingNew` -> `Live` -> `PartialFill` ->
//!   `Filled` / `PendingCancel` / `Cancelled` / `ReplacePending` / `Rejected`).
//! - **Execution-ID deduplication**: duplicate fill messages never double-count
//!   filled qty, never overfill, and never trigger duplicate hedges.
//! - **Out-of-order / racing fill safety**: fills arriving while an order is in
//!   `PendingCancel` or `ReplacePending` are accepted and reconciled; late cancel
//!   acks on already-filled orders are harmless no-ops.
//! - **Disconnect reconciliation fence**: entering `reconciling = true` blocks
//!   new hedging orders until authoritative exchange state is applied via
//!   [`Oms::reconcile_snapshot`], preventing ghost positions and double-hedges.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

use crate::types::{Price, Side};

/// Authoritative lifecycle state of a client order tracked by the OMS.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OmsOrderState {
    PendingNew,
    Live,
    PartialFill,
    PendingCancel,
    ReplacePending,
    Filled,
    Cancelled,
    Rejected,
}

impl OmsOrderState {
    #[inline]
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Filled | Self::Cancelled | Self::Rejected)
    }

    #[inline]
    pub fn is_open(self) -> bool {
        !self.is_terminal()
    }
}

/// One order record inside the OMS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OmsOrder {
    pub cl_ord_id: u64,
    pub side: Side,
    pub price: Price,
    pub orig_qty: u64,
    pub filled_qty: u64,
    pub state: OmsOrderState,
    pub pending_replace_price: Option<Price>,
    pub pending_replace_qty: Option<u64>,
}

/// Exchange-emitted event delivered to the OMS (may be dropped, delayed, duplicated,
/// or reordered by a chaotic network).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VenueReport {
    Ack {
        cl_ord_id: u64,
    },
    Reject {
        cl_ord_id: u64,
    },
    Fill {
        cl_ord_id: u64,
        exec_id: u64,
        fill_qty: u64,
        fill_price: Price,
    },
    CancelAck {
        cl_ord_id: u64,
    },
    CancelReject {
        cl_ord_id: u64,
    },
    ReplaceAck {
        cl_ord_id: u64,
        new_price: Price,
        new_qty: u64,
    },
    ReplaceReject {
        cl_ord_id: u64,
    },
}

/// Authoritative snapshot returned by the exchange on reconnect reconciliation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VenueReconcileSnapshot {
    pub exchange_net_position: i128,
    /// Map of `cl_ord_id -> (is_open, filled_qty, current_qty, current_price)`.
    pub orders: BTreeMap<u64, (bool, u64, u64, Price)>,
    /// All execution IDs that have executed for this client.
    pub all_exec_ids: BTreeSet<u64>,
}

/// Outcome of processing a venue report.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyOutcome {
    Applied,
    DuplicateExecIgnored,
    StaleOrTerminalIgnored,
    UnknownOrderIgnored,
}

/// Cumulative OMS telemetry counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OmsCounters {
    pub submitted: u64,
    pub fills_applied: u64,
    pub duplicate_execs_ignored: u64,
    pub stale_events_ignored: u64,
    pub overfill_prevented: u64,
    pub hedges_emitted: u64,
    pub hedges_blocked_reconciling: u64,
    pub reconciliations: u64,
}

/// Fault-tolerant single-account Order Management System.
#[derive(Clone, Debug, Default)]
pub struct Oms {
    orders: BTreeMap<u64, OmsOrder>,
    seen_exec_ids: BTreeSet<u64>,
    net_position: i128,
    /// Net hedge quantity already requested & in-flight (signed: +buy, -sell).
    in_flight_hedge: i128,
    /// Whether the OMS is fenced after a disconnect awaiting exchange reconciliation.
    reconciling: bool,
    /// Hedge order IDs reserved specifically for hedging (tracked separately from strategy orders).
    hedge_order_ids: BTreeSet<u64>,
    pub counters: OmsCounters,
}

impl Oms {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn net_position(&self) -> i128 {
        self.net_position
    }

    #[inline]
    pub fn in_flight_hedge(&self) -> i128 {
        self.in_flight_hedge
    }

    #[inline]
    pub fn is_reconciling(&self) -> bool {
        self.reconciling
    }

    #[inline]
    pub fn orders(&self) -> &BTreeMap<u64, OmsOrder> {
        &self.orders
    }

    #[inline]
    pub fn open_order_count(&self) -> usize {
        self.orders.values().filter(|o| o.state.is_open()).count()
    }

    /// Registers a newly submitted strategy order before sending to the venue.
    pub fn register_new(&mut self, cl_ord_id: u64, side: Side, price: Price, qty: u64) -> bool {
        if self.reconciling || qty == 0 || self.orders.contains_key(&cl_ord_id) {
            return false;
        }
        self.orders.insert(
            cl_ord_id,
            OmsOrder {
                cl_ord_id,
                side,
                price,
                orig_qty: qty,
                filled_qty: 0,
                state: OmsOrderState::PendingNew,
                pending_replace_price: None,
                pending_replace_qty: None,
            },
        );
        self.counters.submitted += 1;
        true
    }

    /// Marks an open order as `PendingCancel`.
    pub fn mark_pending_cancel(&mut self, cl_ord_id: u64) -> bool {
        let Some(o) = self.orders.get_mut(&cl_ord_id) else {
            return false;
        };
        if matches!(
            o.state,
            OmsOrderState::PendingNew | OmsOrderState::Live | OmsOrderState::PartialFill
        ) {
            o.state = OmsOrderState::PendingCancel;
            return true;
        }
        false
    }

    /// Marks an open order as `ReplacePending`.
    pub fn mark_pending_replace(&mut self, cl_ord_id: u64, new_price: Price, new_qty: u64) -> bool {
        let Some(o) = self.orders.get_mut(&cl_ord_id) else {
            return false;
        };
        if matches!(o.state, OmsOrderState::Live | OmsOrderState::PartialFill)
            && new_qty >= o.filled_qty
            && new_qty > 0
        {
            o.state = OmsOrderState::ReplacePending;
            o.pending_replace_price = Some(new_price);
            o.pending_replace_qty = Some(new_qty);
            return true;
        }
        false
    }

    /// Computes a hedge order only when safe (not fenced, accounting for both
    /// confirmed `net_position` AND any already-sent `in_flight_hedge`).
    ///
    /// Returns `Some((side, qty))` and registers the hedge order idempotent against
    /// duplicate fills and reconnect races — guaranteeing **zero double-hedges**.
    pub fn maybe_hedge(&mut self, hedge_cl_ord_id: u64, hedge_price: Price) -> Option<(Side, u64)> {
        if self.reconciling {
            self.counters.hedges_blocked_reconciling += 1;
            return None;
        }
        let residual = self.net_position.saturating_add(self.in_flight_hedge);
        if residual == 0 || self.orders.contains_key(&hedge_cl_ord_id) {
            return None;
        }
        let (side, qty_i128) = if residual > 0 {
            (Side::Ask, residual)
        } else {
            (Side::Bid, -residual)
        };
        let qty = u64::try_from(qty_i128).ok()?;
        let signed = if side == Side::Bid {
            qty as i128
        } else {
            -(qty as i128)
        };
        self.in_flight_hedge = self.in_flight_hedge.saturating_add(signed);
        self.hedge_order_ids.insert(hedge_cl_ord_id);
        self.orders.insert(
            hedge_cl_ord_id,
            OmsOrder {
                cl_ord_id: hedge_cl_ord_id,
                side,
                price: hedge_price,
                orig_qty: qty,
                filled_qty: 0,
                state: OmsOrderState::PendingNew,
                pending_replace_price: None,
                pending_replace_qty: None,
            },
        );
        self.counters.submitted += 1;
        self.counters.hedges_emitted += 1;
        Some((side, qty))
    }

    /// Called when the gateway detects a disconnect — fences new orders/hedges
    /// until [`Self::reconcile_snapshot`] establishes ground truth.
    pub fn on_disconnect(&mut self) {
        self.reconciling = true;
    }

    /// Applies a venue report with strict state-machine guards and exec-id dedup.
    pub fn on_venue_report(&mut self, report: VenueReport) -> ApplyOutcome {
        match report {
            VenueReport::Ack { cl_ord_id } => {
                let Some(o) = self.orders.get_mut(&cl_ord_id) else {
                    return ApplyOutcome::UnknownOrderIgnored;
                };
                // Late ack arriving after PendingCancel / Filled / Cancelled must NOT resurrect.
                if o.state == OmsOrderState::PendingNew {
                    o.state = OmsOrderState::Live;
                    ApplyOutcome::Applied
                } else {
                    self.counters.stale_events_ignored += 1;
                    ApplyOutcome::StaleOrTerminalIgnored
                }
            }
            VenueReport::Reject { cl_ord_id } => {
                let Some(o) = self.orders.get_mut(&cl_ord_id) else {
                    return ApplyOutcome::UnknownOrderIgnored;
                };
                if o.state.is_terminal() || o.filled_qty > 0 {
                    self.counters.stale_events_ignored += 1;
                    return ApplyOutcome::StaleOrTerminalIgnored;
                }
                let rem = o.orig_qty - o.filled_qty;
                let side = o.side;
                o.state = OmsOrderState::Rejected;
                if self.hedge_order_ids.contains(&cl_ord_id) {
                    let signed = if side == Side::Bid {
                        rem as i128
                    } else {
                        -(rem as i128)
                    };
                    self.in_flight_hedge = self.in_flight_hedge.saturating_sub(signed);
                }
                ApplyOutcome::Applied
            }
            VenueReport::Fill {
                cl_ord_id,
                exec_id,
                fill_qty,
                ..
            } => {
                if !self.seen_exec_ids.insert(exec_id) {
                    self.counters.duplicate_execs_ignored += 1;
                    return ApplyOutcome::DuplicateExecIgnored;
                }
                let Some(o) = self.orders.get_mut(&cl_ord_id) else {
                    return ApplyOutcome::UnknownOrderIgnored;
                };
                // If an order had a pending replace increase, allow up to the higher qty.
                let effective_cap = o.pending_replace_qty.unwrap_or(o.orig_qty).max(o.orig_qty);
                let allowed = effective_cap.saturating_sub(o.filled_qty);
                let applied = fill_qty.min(allowed);
                if applied < fill_qty {
                    self.counters.overfill_prevented += 1;
                }
                if applied == 0 {
                    self.counters.stale_events_ignored += 1;
                    return ApplyOutcome::StaleOrTerminalIgnored;
                }
                o.filled_qty += applied;
                let side = o.side;
                let signed = if side == Side::Bid {
                    applied as i128
                } else {
                    -(applied as i128)
                };
                self.net_position = self.net_position.saturating_add(signed);
                if self.hedge_order_ids.contains(&cl_ord_id) {
                    self.in_flight_hedge = self.in_flight_hedge.saturating_sub(signed);
                }
                if o.filled_qty >= effective_cap {
                    o.state = OmsOrderState::Filled;
                    o.pending_replace_price = None;
                    o.pending_replace_qty = None;
                } else if o.state == OmsOrderState::PendingNew || o.state == OmsOrderState::Live {
                    o.state = OmsOrderState::PartialFill;
                }
                // Note: if state was PendingCancel or ReplacePending, leave it until ack/reject!
                self.counters.fills_applied += 1;
                ApplyOutcome::Applied
            }
            VenueReport::CancelAck { cl_ord_id } => {
                let Some(o) = self.orders.get_mut(&cl_ord_id) else {
                    return ApplyOutcome::UnknownOrderIgnored;
                };
                if o.state.is_terminal() {
                    self.counters.stale_events_ignored += 1;
                    return ApplyOutcome::StaleOrTerminalIgnored;
                }
                let rem = o.orig_qty.saturating_sub(o.filled_qty);
                let side = o.side;
                o.state = OmsOrderState::Cancelled;
                o.pending_replace_price = None;
                o.pending_replace_qty = None;
                if self.hedge_order_ids.contains(&cl_ord_id) {
                    let signed = if side == Side::Bid {
                        rem as i128
                    } else {
                        -(rem as i128)
                    };
                    self.in_flight_hedge = self.in_flight_hedge.saturating_sub(signed);
                }
                ApplyOutcome::Applied
            }
            VenueReport::CancelReject { cl_ord_id } => {
                let Some(o) = self.orders.get_mut(&cl_ord_id) else {
                    return ApplyOutcome::UnknownOrderIgnored;
                };
                if o.state == OmsOrderState::PendingCancel {
                    o.state = if o.filled_qty >= o.orig_qty {
                        OmsOrderState::Filled
                    } else if o.filled_qty > 0 {
                        OmsOrderState::PartialFill
                    } else {
                        OmsOrderState::Live
                    };
                    ApplyOutcome::Applied
                } else {
                    self.counters.stale_events_ignored += 1;
                    ApplyOutcome::StaleOrTerminalIgnored
                }
            }
            VenueReport::ReplaceAck {
                cl_ord_id,
                new_price,
                new_qty,
            } => {
                let Some(o) = self.orders.get_mut(&cl_ord_id) else {
                    return ApplyOutcome::UnknownOrderIgnored;
                };
                if o.state.is_terminal() {
                    self.counters.stale_events_ignored += 1;
                    return ApplyOutcome::StaleOrTerminalIgnored;
                }
                o.price = new_price;
                o.orig_qty = new_qty.max(o.filled_qty);
                o.pending_replace_price = None;
                o.pending_replace_qty = None;
                o.state = if o.filled_qty >= o.orig_qty {
                    OmsOrderState::Filled
                } else if o.filled_qty > 0 {
                    OmsOrderState::PartialFill
                } else {
                    OmsOrderState::Live
                };
                ApplyOutcome::Applied
            }
            VenueReport::ReplaceReject { cl_ord_id } => {
                let Some(o) = self.orders.get_mut(&cl_ord_id) else {
                    return ApplyOutcome::UnknownOrderIgnored;
                };
                if o.state == OmsOrderState::ReplacePending {
                    o.pending_replace_price = None;
                    o.pending_replace_qty = None;
                    o.state = if o.filled_qty >= o.orig_qty {
                        OmsOrderState::Filled
                    } else if o.filled_qty > 0 {
                        OmsOrderState::PartialFill
                    } else {
                        OmsOrderState::Live
                    };
                    ApplyOutcome::Applied
                } else {
                    self.counters.stale_events_ignored += 1;
                    ApplyOutcome::StaleOrTerminalIgnored
                }
            }
        }
    }

    /// Reconciles OMS state strictly against the exchange's authoritative snapshot
    /// after a disconnect, clearing the fence only once position, exec IDs, and
    /// open/in-flight hedge exposures match ground truth exactly.
    pub fn reconcile_snapshot(&mut self, snap: &VenueReconcileSnapshot) {
        self.net_position = snap.exchange_net_position;
        self.seen_exec_ids.extend(&snap.all_exec_ids);

        let mut recomputed_hedge_in_flight = 0i128;
        for (id, order) in &mut self.orders {
            match snap.orders.get(id) {
                Some(&(is_open, filled_qty, cur_qty, cur_price)) => {
                    order.filled_qty = filled_qty;
                    order.orig_qty = cur_qty.max(filled_qty);
                    order.price = cur_price;
                    order.pending_replace_price = None;
                    order.pending_replace_qty = None;
                    if !is_open {
                        order.state = if filled_qty >= order.orig_qty && order.orig_qty > 0 {
                            OmsOrderState::Filled
                        } else {
                            OmsOrderState::Cancelled
                        };
                    } else {
                        order.state = if filled_qty > 0 {
                            OmsOrderState::PartialFill
                        } else {
                            OmsOrderState::Live
                        };
                        if self.hedge_order_ids.contains(id) {
                            let rem = order.orig_qty.saturating_sub(filled_qty);
                            let signed = if order.side == Side::Bid {
                                rem as i128
                            } else {
                                -(rem as i128)
                            };
                            recomputed_hedge_in_flight =
                                recomputed_hedge_in_flight.saturating_add(signed);
                        }
                    }
                }
                None => {
                    // Never reached the exchange (dropped inbound) -> safely rejected.
                    if order.state.is_open() {
                        order.state = OmsOrderState::Rejected;
                        order.pending_replace_price = None;
                        order.pending_replace_qty = None;
                    }
                }
            }
        }
        self.in_flight_hedge = recomputed_hedge_in_flight;
        self.reconciling = false;
        self.counters.reconciliations += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedups_fills_handles_racing_cancel_and_prevents_double_hedge() {
        let mut oms = Oms::new();
        assert!(oms.register_new(1, Side::Bid, Price(100), 10));
        assert_eq!(
            oms.on_venue_report(VenueReport::Ack { cl_ord_id: 1 }),
            ApplyOutcome::Applied
        );
        assert!(oms.mark_pending_cancel(1));

        // Fill races ahead of CancelAck!
        assert_eq!(
            oms.on_venue_report(VenueReport::Fill {
                cl_ord_id: 1,
                exec_id: 77,
                fill_qty: 6,
                fill_price: Price(100),
            }),
            ApplyOutcome::Applied
        );
        // Duplicate fill arrives -> ignored!
        assert_eq!(
            oms.on_venue_report(VenueReport::Fill {
                cl_ord_id: 1,
                exec_id: 77,
                fill_qty: 6,
                fill_price: Price(100),
            }),
            ApplyOutcome::DuplicateExecIgnored
        );
        // CancelAck finishes remaining 4 -> order becomes Cancelled with filled_qty=6.
        assert_eq!(
            oms.on_venue_report(VenueReport::CancelAck { cl_ord_id: 1 }),
            ApplyOutcome::Applied
        );
        // Late Ack must NOT resurrect cancelled order.
        assert_eq!(
            oms.on_venue_report(VenueReport::Ack { cl_ord_id: 1 }),
            ApplyOutcome::StaleOrTerminalIgnored
        );
        assert_eq!(oms.orders()[&1].state, OmsOrderState::Cancelled);
        assert_eq!(oms.net_position(), 6);

        // First hedge request emits Sell 6; second call while in-flight must emit None!
        assert_eq!(oms.maybe_hedge(100, Price(100)), Some((Side::Ask, 6)));
        assert_eq!(oms.maybe_hedge(101, Price(100)), None);
        assert_eq!(oms.in_flight_hedge(), -6);

        // Disconnect blocks any new hedge until reconciled.
        oms.on_disconnect();
        assert_eq!(oms.maybe_hedge(102, Price(100)), None);
    }
}
