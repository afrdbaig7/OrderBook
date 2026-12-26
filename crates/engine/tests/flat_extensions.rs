//! Integration tests for FlatBook low-latency extensions:
//! - Generation-checked OrderHandle (ABA protection & hash-free cancel/modify)
//! - EventSink trait (NoopSink, CountingSink, Vec<Event>)
//! - Dynamic zero-allocation price window recentering
//! - TimeInForce: PostOnly, IOC, FOK
//! - SelfTradePrevention: CancelResting, CancelTaker, CancelBoth
//! - MultiSymbolBook dense array routing

use engine::{
    CountingSink, Event, FlatBook, FlatBookConfig, FlatError, MultiSymbolBook, NoopSink, Order,
    OrderHandle, OrderId, Price, RejectReason, Side, StpMode, TimeInForce,
};

fn make_book(base: u64, ticks: usize) -> FlatBook {
    FlatBook::new(FlatBookConfig {
        base_price: base,
        tick_count: ticks,
        max_orders: 128,
    })
    .expect("valid FlatBook config")
}

#[test]
fn handle_cancel_and_aba_generation_protection() {
    let mut book = make_book(1000, 64);
    let mut sink = CountingSink::default();

    let h1 = book
        .submit_limit_ext(
            Order {
                id: OrderId(1),
                side: Side::Bid,
                price: Price(1010),
                qty: 20,
            },
            0,
            TimeInForce::Gtc,
            StpMode::None,
            false, // hash-free handle-only mode
            &mut sink,
        )
        .unwrap()
        .expect("resting handle");
    assert!(h1.is_valid());
    assert_eq!(sink.last_handle, Some(h1));

    // Cancel succeeds once.
    assert!(book.cancel_by_handle(h1, &mut sink));
    assert_eq!(book.resting_order_count(), 0);

    // Reusing the same slot allocates a new handle with incremented generation.
    let h2 = book
        .submit_limit_ext(
            Order {
                id: OrderId(2),
                side: Side::Bid,
                price: Price(1011),
                qty: 30,
            },
            0,
            TimeInForce::Gtc,
            StpMode::None,
            false,
            &mut sink,
        )
        .unwrap()
        .expect("reused slot handle");
    assert_eq!(h1.slot, h2.slot);
    assert_ne!(h1.gen, h2.gen);

    // Stale handle h1 must NOT cancel h2!
    assert!(!book.cancel_by_handle(h1, &mut sink));
    assert_eq!(book.resting_order_count(), 1);
    assert_eq!(book.best_bid(), Some(Price(1011)));

    // Invalid handle safely rejected.
    assert!(!book.cancel_by_handle(OrderHandle::INVALID, &mut sink));

    // Valid modify by handle preserves qty priority & handle.
    let h2_after = book
        .modify_by_handle(h2, 15, Price(1011), &mut sink)
        .unwrap()
        .expect("still resting");
    assert_eq!(h2_after, h2);
    assert!(book.cancel_by_handle(h2_after, &mut sink));
    assert_eq!(book.resting_order_count(), 0);
}

#[test]
fn dynamic_window_recentering_preserves_orders_and_rejects_excessive_spread() {
    let mut book = make_book(1000, 64);
    book.set_auto_recenter(true);
    let mut evs = Vec::new();

    // Place a bid at 1050 and ask at 1055 (near top of initial [1000, 1064) window).
    let h_bid = book
        .submit_limit_ext(
            Order {
                id: OrderId(1),
                side: Side::Bid,
                price: Price(1050),
                qty: 10,
            },
            0,
            TimeInForce::Gtc,
            StpMode::None,
            false,
            &mut evs,
        )
        .unwrap()
        .unwrap();
    let h_ask = book
        .submit_limit_ext(
            Order {
                id: OrderId(2),
                side: Side::Ask,
                price: Price(1055),
                qty: 10,
            },
            0,
            TimeInForce::Gtc,
            StpMode::None,
            false,
            &mut evs,
        )
        .unwrap()
        .unwrap();

    // Insert ask at 1080 (outside [1000, 1064)) -> triggers upward recenter.
    let h_far = book
        .submit_limit_ext(
            Order {
                id: OrderId(3),
                side: Side::Ask,
                price: Price(1080),
                qty: 5,
            },
            0,
            TimeInForce::Gtc,
            StpMode::None,
            false,
            &mut evs,
        )
        .unwrap()
        .unwrap();
    assert!(book.base_price() > 1000);
    assert_eq!(book.best_bid(), Some(Price(1050)));
    assert_eq!(book.best_ask(), Some(Price(1055)));
    assert_eq!(book.resting_order_count(), 3);

    // All handles remain valid and point to their shifted ticks.
    assert!(book.cancel_by_handle(h_bid, &mut NoopSink));
    assert_eq!(book.best_bid(), None);
    assert!(book.cancel_by_handle(h_ask, &mut NoopSink));
    assert_eq!(book.best_ask(), Some(Price(1080)));

    // Placing an order > 64 ticks away from live ask 1080 must fail with PriceOutOfWindow.
    let err = book.submit_limit_ext(
        Order {
            id: OrderId(4),
            side: Side::Bid,
            price: Price(1000),
            qty: 1,
        },
        0,
        TimeInForce::Gtc,
        StpMode::None,
        false,
        &mut evs,
    );
    assert!(matches!(err, Err(FlatError::PriceOutOfWindow { .. })));
    assert!(book.cancel_by_handle(h_far, &mut NoopSink));
}

#[test]
fn tif_post_only_ioc_and_fok_semantics() {
    let mut book = make_book(1000, 64);
    let mut evs = Vec::with_capacity(book.worst_case_event_capacity());

    // Seed ask: 100 @ 1010
    book.submit_limit_into(
        Order {
            id: OrderId(1),
            side: Side::Ask,
            price: Price(1010),
            qty: 100,
        },
        &mut evs,
    )
    .unwrap();

    // PostOnly crossing bid rejected without resting or matching.
    evs.clear();
    let res = book
        .submit_limit_ext(
            Order {
                id: OrderId(2),
                side: Side::Bid,
                price: Price(1010),
                qty: 10,
            },
            0,
            TimeInForce::PostOnly,
            StpMode::None,
            true,
            &mut evs,
        )
        .unwrap();
    assert_eq!(res, None);
    assert!(matches!(
        evs.as_slice(),
        [Event::Reject {
            reason: RejectReason::PostOnlyWouldCross,
            ..
        }]
    ));

    // FOK for 150 fails atomically (book untouched: still 100 @ 1010).
    evs.clear();
    book.submit_limit_ext(
        Order {
            id: OrderId(3),
            side: Side::Bid,
            price: Price(1010),
            qty: 150,
        },
        0,
        TimeInForce::Fok,
        StpMode::None,
        true,
        &mut evs,
    )
    .unwrap();
    assert!(matches!(
        evs.as_slice(),
        [Event::Reject {
            reason: RejectReason::FokUnfilled,
            ..
        }]
    ));
    assert_eq!(book.snapshot().asks, vec![(Price(1010), 100)]);

    // IOC for 120 fills 100 and drops 20 (emits IocUnfilled), does NOT rest bid.
    evs.clear();
    book.submit_limit_ext(
        Order {
            id: OrderId(4),
            side: Side::Bid,
            price: Price(1010),
            qty: 120,
        },
        0,
        TimeInForce::Ioc,
        StpMode::None,
        true,
        &mut evs,
    )
    .unwrap();
    assert_eq!(book.best_bid(), None);
    assert_eq!(book.best_ask(), None);
    assert!(evs.iter().any(|e| matches!(
        e,
        Event::Reject {
            reason: RejectReason::IocUnfilled,
            ..
        }
    )));
    assert!(evs.iter().any(|e| matches!(
        e,
        Event::Fill { fill, .. } if fill.qty == 100
    )));
}

#[test]
fn self_trade_prevention_modes() {
    let mut evs = Vec::new();

    // 1. CancelResting: maker (owner 7) cancelled, next maker (owner 8) filled.
    let mut b1 = make_book(1000, 64);
    b1.submit_limit_ext(
        Order {
            id: OrderId(1),
            side: Side::Ask,
            price: Price(1010),
            qty: 10,
        },
        7,
        TimeInForce::Gtc,
        StpMode::None,
        true,
        &mut evs,
    )
    .unwrap();
    b1.submit_limit_ext(
        Order {
            id: OrderId(2),
            side: Side::Ask,
            price: Price(1010),
            qty: 15,
        },
        8,
        TimeInForce::Gtc,
        StpMode::None,
        true,
        &mut evs,
    )
    .unwrap();
    evs.clear();
    b1.submit_limit_ext(
        Order {
            id: OrderId(3),
            side: Side::Bid,
            price: Price(1010),
            qty: 10,
        },
        7,
        TimeInForce::Gtc,
        StpMode::CancelResting,
        true,
        &mut evs,
    )
    .unwrap();
    assert!(evs
        .iter()
        .any(|e| matches!(e, Event::Cancel { id: OrderId(1), .. })));
    assert!(evs.iter().any(
        |e| matches!(e, Event::Fill { fill, .. } if fill.maker_id == OrderId(2) && fill.qty == 10)
    ));
    assert_eq!(b1.snapshot().asks, vec![(Price(1010), 5)]);

    // 2. CancelTaker: maker remains untouched, taker rejected.
    let mut b2 = make_book(1000, 64);
    b2.submit_limit_ext(
        Order {
            id: OrderId(1),
            side: Side::Ask,
            price: Price(1010),
            qty: 10,
        },
        7,
        TimeInForce::Gtc,
        StpMode::None,
        true,
        &mut evs,
    )
    .unwrap();
    evs.clear();
    b2.submit_limit_ext(
        Order {
            id: OrderId(2),
            side: Side::Bid,
            price: Price(1010),
            qty: 10,
        },
        7,
        TimeInForce::Gtc,
        StpMode::CancelTaker,
        true,
        &mut evs,
    )
    .unwrap();
    assert!(evs.iter().any(|e| matches!(
        e,
        Event::Reject {
            reason: RejectReason::SelfTradePrevented,
            ..
        }
    )));
    assert_eq!(b2.snapshot().asks, vec![(Price(1010), 10)]);
    assert_eq!(b2.best_bid(), None);

    // 3. CancelBoth: both maker cancelled and taker rejected.
    let mut b3 = make_book(1000, 64);
    b3.submit_limit_ext(
        Order {
            id: OrderId(1),
            side: Side::Ask,
            price: Price(1010),
            qty: 10,
        },
        7,
        TimeInForce::Gtc,
        StpMode::None,
        true,
        &mut evs,
    )
    .unwrap();
    evs.clear();
    b3.submit_limit_ext(
        Order {
            id: OrderId(2),
            side: Side::Bid,
            price: Price(1010),
            qty: 10,
        },
        7,
        TimeInForce::Gtc,
        StpMode::CancelBoth,
        true,
        &mut evs,
    )
    .unwrap();
    assert!(evs
        .iter()
        .any(|e| matches!(e, Event::Cancel { id: OrderId(1), .. })));
    assert!(evs.iter().any(|e| matches!(
        e,
        Event::Reject {
            reason: RejectReason::SelfTradePrevented,
            ..
        }
    )));
    assert_eq!(b3.resting_order_count(), 0);
}

#[test]
fn multi_symbol_router_isolates_books() {
    let mut router = MultiSymbolBook::new(8);
    let cfg = FlatBookConfig {
        base_price: 1000,
        tick_count: 64,
        max_orders: 64,
    };
    router.register_symbol(0, cfg, true).unwrap();
    router.register_symbol(5, cfg, true).unwrap();
    assert_eq!(router.active_symbols(), 2);

    let mut sink = NoopSink;
    let h0 = router
        .submit_limit(
            0,
            Order {
                id: OrderId(1),
                side: Side::Bid,
                price: Price(1010),
                qty: 5,
            },
            0,
            TimeInForce::Gtc,
            StpMode::None,
            false,
            &mut sink,
        )
        .unwrap()
        .unwrap();
    router
        .submit_limit(
            5,
            Order {
                id: OrderId(1),
                side: Side::Ask,
                price: Price(1020),
                qty: 9,
            },
            0,
            TimeInForce::Gtc,
            StpMode::None,
            false,
            &mut sink,
        )
        .unwrap();

    assert_eq!(router.get(0).unwrap().best_bid(), Some(Price(1010)));
    assert_eq!(router.get(0).unwrap().best_ask(), None);
    assert_eq!(router.get(5).unwrap().best_ask(), Some(Price(1020)));
    assert!(router.cancel_by_handle(0, h0, &mut sink));
    assert_eq!(router.get(0).unwrap().resting_order_count(), 0);
    assert_eq!(router.get(5).unwrap().resting_order_count(), 1);
}
