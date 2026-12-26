//! Zero-allocation inline pre-trade risk gate.
//!
//! Runs directly on the matching thread before commands touch the book.
//! Every check uses fixed integer arithmetic (checked `u128` notional, no floats,
//! no heap allocations, no wall-clock syscalls — timestamps are passed in).

use engine::{Price, Side};

/// Pre-trade risk limits enforced per engine instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RiskConfig {
    /// Minimum allowed limit price in ticks (`0` disables lower bound).
    pub min_price: u64,
    /// Maximum allowed limit price in ticks (`0` disables upper bound).
    pub max_price: u64,
    /// Optional reference price for percentage collar check (`0` disables collar).
    pub reference_price: u64,
    /// Maximum deviation from `reference_price` in basis points (100 bps = 1%).
    pub max_collar_bps: u64,
    /// Maximum quantity per single order (`0` disables).
    pub max_order_qty: u64,
    /// Maximum notional (`price * qty`) per limit order (`0` disables).
    pub max_order_notional: u128,
    /// Maximum simultaneous open resting orders (`0` disables).
    pub max_open_orders: u64,
    /// Maximum absolute net position (`0` disables).
    pub max_abs_position: i128,
    /// Maximum messages allowed per rate-limit window (`0` disables).
    pub max_msgs_per_window: u64,
    /// Duration of the message-rate window in nanoseconds.
    pub window_ns: u64,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            min_price: 1,
            max_price: u64::MAX,
            reference_price: 0,
            max_collar_bps: 0,
            max_order_qty: 1_000_000,
            max_order_notional: 0,
            max_open_orders: 0,
            max_abs_position: 0,
            max_msgs_per_window: 0,
            window_ns: 1_000_000_000,
        }
    }
}

/// Reason an order was blocked by the pre-trade risk gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RiskReject {
    KillSwitchActive = 1,
    PriceBelowMin = 2,
    PriceAboveMax = 3,
    PriceCollarBreach = 4,
    MaxOrderQtyExceeded = 5,
    MaxNotionalExceeded = 6,
    MaxOpenOrdersExceeded = 7,
    MaxPositionExceeded = 8,
    RateLimitExceeded = 9,
}

/// Cumulative risk rejection counters (no allocations).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RiskStats {
    pub checked: u64,
    pub rejected: u64,
    pub kill_switch_rejects: u64,
    pub price_rejects: u64,
    pub qty_rejects: u64,
    pub notional_rejects: u64,
    pub open_order_rejects: u64,
    pub position_rejects: u64,
    pub rate_rejects: u64,
}

/// Stateful, single-threaded, zero-allocation pre-trade risk gate.
#[derive(Clone, Debug)]
pub struct RiskGate {
    config: RiskConfig,
    kill_switch: bool,
    open_orders: u64,
    net_position: i128,
    window_start_ns: u64,
    window_msgs: u64,
    stats: RiskStats,
}

impl RiskGate {
    #[inline]
    pub fn new(config: RiskConfig) -> Self {
        Self {
            config,
            kill_switch: false,
            open_orders: 0,
            net_position: 0,
            window_start_ns: 0,
            window_msgs: 0,
            stats: RiskStats::default(),
        }
    }

    #[inline]
    pub fn stats(&self) -> &RiskStats {
        &self.stats
    }

    #[inline]
    pub fn open_orders(&self) -> u64 {
        self.open_orders
    }

    #[inline]
    pub fn net_position(&self) -> i128 {
        self.net_position
    }

    #[inline]
    pub fn is_kill_switch_active(&self) -> bool {
        self.kill_switch
    }

    #[inline]
    pub fn trip_kill_switch(&mut self) {
        self.kill_switch = true;
    }

    #[inline]
    pub fn reset_kill_switch(&mut self) {
        self.kill_switch = false;
    }

    #[inline]
    pub fn set_reference_price(&mut self, price: u64) {
        self.config.reference_price = price;
    }

    #[inline(always)]
    pub fn on_order_rested(&mut self) {
        self.open_orders = self.open_orders.saturating_add(1);
    }

    #[inline(always)]
    pub fn on_order_closed(&mut self) {
        self.open_orders = self.open_orders.saturating_sub(1);
    }

    #[inline(always)]
    pub fn on_fill(&mut self, side: Side, qty: u64) {
        match side {
            Side::Bid => self.net_position = self.net_position.saturating_add(qty as i128),
            Side::Ask => self.net_position = self.net_position.saturating_sub(qty as i128),
        }
    }

    /// Validates a new order against all configured limits.
    ///
    /// Pass `now_ns` from the event clock (or `0` to skip timestamp-based rate throttling).
    #[inline]
    pub fn check_new_order(
        &mut self,
        side: Side,
        price: Option<Price>,
        qty: u64,
        now_ns: u64,
    ) -> Result<(), RiskReject> {
        self.stats.checked += 1;

        if self.kill_switch {
            self.stats.rejected += 1;
            self.stats.kill_switch_rejects += 1;
            return Err(RiskReject::KillSwitchActive);
        }

        if self.config.max_msgs_per_window > 0 && self.config.window_ns > 0 {
            if now_ns.saturating_sub(self.window_start_ns) >= self.config.window_ns {
                self.window_start_ns = now_ns;
                self.window_msgs = 0;
            }
            if self.window_msgs >= self.config.max_msgs_per_window {
                self.stats.rejected += 1;
                self.stats.rate_rejects += 1;
                return Err(RiskReject::RateLimitExceeded);
            }
            self.window_msgs += 1;
        }

        if self.config.max_order_qty > 0 && qty > self.config.max_order_qty {
            self.stats.rejected += 1;
            self.stats.qty_rejects += 1;
            return Err(RiskReject::MaxOrderQtyExceeded);
        }

        if self.config.max_open_orders > 0 && self.open_orders >= self.config.max_open_orders {
            self.stats.rejected += 1;
            self.stats.open_order_rejects += 1;
            return Err(RiskReject::MaxOpenOrdersExceeded);
        }

        if let Some(p) = price {
            if self.config.min_price > 0 && p.0 < self.config.min_price {
                self.stats.rejected += 1;
                self.stats.price_rejects += 1;
                return Err(RiskReject::PriceBelowMin);
            }
            if self.config.max_price > 0 && p.0 > self.config.max_price {
                self.stats.rejected += 1;
                self.stats.price_rejects += 1;
                return Err(RiskReject::PriceAboveMax);
            }
            if self.config.reference_price > 0 && self.config.max_collar_bps > 0 {
                let ref_p = self.config.reference_price as u128;
                let diff = p.0.abs_diff(self.config.reference_price) as u128;
                // diff / ref_p > max_collar_bps / 10_000  <=>  diff * 10_000 > ref_p * max_collar_bps
                if diff.saturating_mul(10_000)
                    > ref_p.saturating_mul(self.config.max_collar_bps as u128)
                {
                    self.stats.rejected += 1;
                    self.stats.price_rejects += 1;
                    return Err(RiskReject::PriceCollarBreach);
                }
            }
            if self.config.max_order_notional > 0 {
                let notional = (p.0 as u128).checked_mul(qty as u128);
                match notional {
                    Some(n) if n <= self.config.max_order_notional => {}
                    _ => {
                        self.stats.rejected += 1;
                        self.stats.notional_rejects += 1;
                        return Err(RiskReject::MaxNotionalExceeded);
                    }
                }
            }
        }

        if self.config.max_abs_position > 0 {
            let projected = match side {
                Side::Bid => self.net_position.saturating_add(qty as i128),
                Side::Ask => self.net_position.saturating_sub(qty as i128),
            };
            if projected.unsigned_abs() > self.config.max_abs_position as u128 {
                self.stats.rejected += 1;
                self.stats.position_rejects += 1;
                return Err(RiskReject::MaxPositionExceeded);
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_price_collar_notional_position_rate_and_kill_switch() {
        let mut gate = RiskGate::new(RiskConfig {
            min_price: 90,
            max_price: 110,
            reference_price: 100,
            max_collar_bps: 500, // +/- 5% => [95, 105]
            max_order_qty: 50,
            max_order_notional: 4_000,
            max_open_orders: 2,
            max_abs_position: 60,
            max_msgs_per_window: 2,
            window_ns: 1_000,
        });

        assert_eq!(
            gate.check_new_order(Side::Bid, Some(Price(100)), 40, 100),
            Ok(())
        );
        gate.on_fill(Side::Bid, 40);
        gate.on_order_rested();

        // Position cap: 40 + 25 = 65 > 60
        assert_eq!(
            gate.check_new_order(Side::Bid, Some(Price(100)), 25, 200),
            Err(RiskReject::MaxPositionExceeded)
        );
        // Rate limit hit (2 already allowed in window [0, 1000))
        assert_eq!(
            gate.check_new_order(Side::Ask, Some(Price(100)), 10, 300),
            Err(RiskReject::RateLimitExceeded)
        );

        // Next window resets rate limit
        assert_eq!(
            gate.check_new_order(Side::Ask, Some(Price(106)), 10, 2_000),
            Err(RiskReject::PriceCollarBreach)
        );
        assert_eq!(
            gate.check_new_order(Side::Ask, Some(Price(100)), 45, 2_100),
            Err(RiskReject::MaxNotionalExceeded)
        );

        // Window reset at 3_500 for kill switch test
        gate.trip_kill_switch();
        assert_eq!(
            gate.check_new_order(Side::Ask, Some(Price(100)), 1, 3_500),
            Err(RiskReject::KillSwitchActive)
        );
    }
}
