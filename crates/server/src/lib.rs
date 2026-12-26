//! Runs the matching thread, synthetic feed, HTTP/WebSocket API, and persistence.
//!
//! ```text
//!  feed task (tokio)              engine thread (std)          broadcast (tokio)
//!  ─────────────────              ───────────────────          ─────────────────
//!  SyntheticFeed.next_command ──► EngineCommand::Feed ──► book.submit_* ──► ServerEvent ──► /ws
//!                       │                        │                              │
//!                       │                  Snapshot request ────────────────► snapshot reply
//!                       │                        │
//!                       └── order commands ──► trades ──try_send──► db writer (tokio) ──► TimescaleDB
//! ```
//!
//! One OS thread owns the book; Tokio handles networking and persistence.
//! Bounded channels limit queued work. Slow sockets disconnect, and persistence
//! overflow drops trades and increments a counter.

pub mod affinity;
pub mod api;
pub mod binary_wire;
pub mod db;
pub mod engine_thread;
pub mod metrics;
pub mod risk;
pub mod spsc;
pub mod state;
pub mod wal;
pub mod ws;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::routing::get;
use axum::Router;
use clap::Parser;
use crossbeam_channel::{bounded, Sender};
use engine::OrderBook;
use feed::{FeedConfig, SyntheticFeed};
use tokio::sync::{broadcast, watch};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

pub use crate::affinity::pin_thread_to_core;
pub use crate::engine_thread::{
    EngineCommand, EngineKind, EngineThreadConfig, EngineType, ServerEvent, TradeRow,
};
pub use crate::metrics::Metrics;
pub use crate::state::{AppState, Persistence};

/// Maximum queued engine commands; excess feed commands count as `feed_drops`.
pub const ENGINE_CHANNEL_CAPACITY: usize = 100_000;
/// Bound on queued trade rows awaiting persistence.
pub const PERSIST_CAPACITY: usize = 100_000;
/// Broadcast ring capacity. Receivers that fall behind are disconnected.
pub const BROADCAST_CAPACITY: usize = 65_536;

/// Command-line configuration for the server.
#[derive(Parser, Debug, Clone)]
#[command(
    name = "server",
    about = "Low-latency order book: engine thread + WebSocket market data + TimescaleDB"
)]
pub struct Args {
    /// HTTP/WebSocket listen port.
    #[arg(long, default_value_t = 8080)]
    pub port: u16,
    /// Target feed rate in orders/second.
    #[arg(long = "feed-rate", default_value_t = 1000)]
    pub feed_rate: u64,
    /// Seed for the deterministic synthetic feed.
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// Deprecated: bootstrap snapshots are always complete (depth = 0) within enforced engine limits.
    /// Positive values are rejected at startup; configure display limits on the client instead.
    #[arg(long = "snapshot-depth", default_value_t = 0)]
    pub snapshot_depth: usize,
    /// Postgres/TimescaleDB DSN. Persistence is disabled when unset.
    #[arg(long, env = "DATABASE_URL")]
    pub database_url: Option<String>,
    /// Optional administrative token for protecting feed-rate modifications.
    #[arg(long, env = "ADMIN_TOKEN")]
    pub admin_token: Option<String>,
    /// If true, POST /feed-rate is publicly accessible without authentication.
    #[arg(
        long = "allow-public-feed-rate",
        env = "ALLOW_PUBLIC_FEED_RATE",
        default_value_t = false
    )]
    pub allow_public_feed_rate: bool,
    /// Capacity of the WebSocket broadcast ring buffer (default 65536).
    #[arg(long = "broadcast-capacity", default_value_t = BROADCAST_CAPACITY)]
    pub broadcast_capacity: usize,
    /// Engine implementation variant: "reference" (dynamic BTreeMap) or "flat" (ultra-low latency, zero allocation).
    #[arg(long = "engine", value_enum, default_value_t = EngineType::Reference)]
    pub engine: EngineType,
    /// Base price tick for FlatBook when --engine flat is used.
    #[arg(long = "flat-base-price", default_value_t = 98_000)]
    pub flat_base_price: u64,
    /// Number of price levels for FlatBook when --engine flat is used.
    #[arg(long = "flat-tick-count", default_value_t = 4_096)]
    pub flat_tick_count: usize,
    /// Maximum resting orders for FlatBook when --engine flat is used.
    #[arg(long = "flat-max-orders", default_value_t = 16_384)]
    pub flat_max_orders: usize,
    /// Dedicated CPU logical core to pin the matching engine thread (optional, Windows & Linux).
    #[arg(long = "engine-core")]
    pub engine_core: Option<usize>,
    /// Enable 100% busy-spin polling loop on engine command ingress instead of adaptive backoff.
    #[arg(long = "busy-spin", default_value_t = false)]
    pub busy_spin: bool,
}

impl Args {
    /// Checks startup configuration before any tasks are started.
    pub fn validate(&self) -> Result<(), String> {
        if self.port == 0 {
            return Err("port must be greater than 0".to_string());
        }
        if self.feed_rate == 0 || self.feed_rate > 100_000 {
            return Err(format!(
                "feed-rate must be between 1 and 100,000 orders/s, got {}",
                self.feed_rate
            ));
        }
        if self.broadcast_capacity == 0 || self.broadcast_capacity > 1_000_000 {
            return Err(format!(
                "broadcast-capacity must be between 1 and 1,000,000, got {}",
                self.broadcast_capacity
            ));
        }
        if self.snapshot_depth > 0 {
            return Err(format!(
                "positive --snapshot-depth ({}) is rejected: bootstrap snapshots must be complete (depth=0) to prevent client desynchronization across boundary changes; configure display limits on the client instead",
                self.snapshot_depth
            ));
        }
        if self.engine == EngineType::Flat {
            if self.flat_base_price == 0 {
                return Err("flat-base-price must be greater than 0".to_string());
            }
            if self.flat_tick_count == 0 || self.flat_tick_count > 65_536 {
                return Err(format!(
                    "flat-tick-count must be between 1 and 65,536, got {}",
                    self.flat_tick_count
                ));
            }
            if self.flat_max_orders == 0 || self.flat_max_orders > 1_000_000 {
                return Err(format!(
                    "flat-max-orders must be between 1 and 1,000,000, got {}",
                    self.flat_max_orders
                ));
            }
        }
        Ok(())
    }
}

/// Runs the server until Ctrl-C, then shuts down gracefully.
pub async fn run(args: Args) {
    if let Err(err) = args.validate() {
        eprintln!("Configuration error: {err}");
        std::process::exit(1);
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let metrics = Metrics::new();
    let feed_rate = Arc::new(AtomicU64::new(args.feed_rate));

    let (cmd_tx, cmd_rx) = bounded::<EngineCommand>(ENGINE_CHANNEL_CAPACITY);
    let (broadcast_tx, _) = broadcast::channel::<Arc<ServerEvent>>(args.broadcast_capacity);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let persistence: Persistence = Arc::new(tokio::sync::RwLock::new(None));

    let (db_tx, db_rx) = if args.database_url.is_some() {
        let (tx, rx) = bounded::<TradeRow>(PERSIST_CAPACITY);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };

    // Single-writer engine, on its own thread.
    let engine_kind: EngineKind = match args.engine {
        EngineType::Reference => EngineKind::Reference(OrderBook::new()),
        EngineType::Flat => {
            let config = engine::FlatBookConfig {
                max_orders: args.flat_max_orders,
                base_price: args.flat_base_price,
                tick_count: args.flat_tick_count,
            };
            let flat = engine::FlatBook::new(config)
                .expect("failed to initialize FlatBook with configured parameters");
            EngineKind::Flat(flat)
        }
    };

    let engine_config = EngineThreadConfig {
        pin_core: args.engine_core,
        busy_spin: args.busy_spin,
        outbound_capacity: args.broadcast_capacity.max(ENGINE_CHANNEL_CAPACITY * 2),
    };

    let engine_handle = engine_thread::spawn_with_config(
        engine_kind,
        cmd_rx,
        broadcast_tx.clone(),
        db_tx,
        metrics.clone(),
        engine_config,
    );

    // Synthetic order flow (paced by this task, not by the feed crate).
    let feed = SyntheticFeed::new(FeedConfig {
        seed: args.seed,
        ..FeedConfig::default()
    });
    let feed_handle = tokio::spawn(feed_task(
        feed,
        cmd_tx.clone(),
        feed_rate.clone(),
        metrics.clone(),
        shutdown_rx.clone(),
    ));

    // Batched persistence writer (only when a DSN is configured).
    let db_handle = match (args.database_url.clone(), db_rx) {
        (Some(url), Some(rx)) => Some(tokio::spawn(db::run(
            url,
            rx,
            metrics.clone(),
            shutdown_rx.clone(),
            persistence.clone(),
        ))),
        _ => {
            info!("no DATABASE_URL: running without persistence");
            None
        }
    };

    let metrics_handle = tokio::spawn(metrics_task(
        metrics.clone(),
        cmd_tx.clone(),
        shutdown_rx.clone(),
    ));

    let state = AppState {
        cmd_tx: cmd_tx.clone(),
        broadcast: broadcast_tx.clone(),
        metrics: metrics.clone(),
        feed_rate: feed_rate.clone(),
        persistence: persistence.clone(),
        shutdown: shutdown_rx.clone(),
        candle_semaphore: Arc::new(tokio::sync::Semaphore::new(4)),
        admin_token: args.admin_token,
        allow_public_feed_rate: args.allow_public_feed_rate,
        engine_type: args.engine,
    };

    let router = Router::new()
        .route("/health", get(api::health))
        .route("/candles", get(api::candles))
        .route(
            "/feed-rate",
            get(api::get_feed_rate).post(api::set_feed_rate),
        )
        .route("/ws", get(ws::handler))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(("0.0.0.0", args.port))
        .await
        .expect("failed to bind listen port");
    info!(
        port = args.port,
        engine = args.engine.as_str(),
        feed_rate = args.feed_rate,
        seed = args.seed,
        snapshot = "complete",
        persistence = args.database_url.is_some(),
        "server listening"
    );

    let shutdown_signal_future = {
        let shutdown_tx = shutdown_tx.clone();
        async move {
            shutdown_signal().await;
            info!("shutdown signal received; notifying feed and active WebSockets");
            let _ = shutdown_tx.send(true);
        }
    };

    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal_future)
        .await
        .expect("server error");

    // Stop producers before draining the engine and persistence queues.
    info!("initiating graceful shutdown sequence");
    let shutdown_timeout = Duration::from_secs(10);
    let shutdown_work = async {
        let _ = shutdown_tx.send(true);
        let _ = feed_handle.await;
        info!("feed task stopped");

        // Queue shutdown after all accepted feed commands.
        loop {
            match cmd_tx.try_send(EngineCommand::Shutdown) {
                Ok(()) => break,
                Err(crossbeam_channel::TrySendError::Full(_)) => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(crossbeam_channel::TrySendError::Disconnected(_)) => break,
            }
        }
        let join_res = tokio::task::spawn_blocking(move || engine_handle.join()).await;
        if let Err(e) = join_res {
            warn!("engine thread join failed: {e}");
        } else {
            info!("engine thread finished all queued commands and exited");
        }

        // The engine drops its trade sender on exit, allowing the writer to drain.
        if let Some(handle) = db_handle {
            let _ = handle.await;
            info!("persistence writer drained, flushed, and exited");
        }

        let _ = metrics_handle.await;
    };

    if tokio::time::timeout(shutdown_timeout, shutdown_work)
        .await
        .is_err()
    {
        warn!("graceful shutdown timed out after 10s; forcing exit");
    }
    info!("bye");
}

/// Drives the synthetic feed at the configured rate.
///
/// Pacing lives here (not in the `feed` crate) so the command *stream* stays
/// deterministic: a fixed seed yields the same commands regardless of rate.
/// A fractional accumulator lets rates below one command per tick (100 Hz)
/// still average out correctly.
async fn feed_task(
    mut feed: SyntheticFeed,
    cmd_tx: Sender<EngineCommand>,
    rate: Arc<AtomicU64>,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticker = tokio::time::interval(Duration::from_millis(10));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut debt: u64 = 0; // hundredths of a command

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let target = rate.load(Ordering::Relaxed);
                debt += target;
                let emit = debt / 100;
                debt -= emit * 100;
                for _ in 0..emit {
                    let command = EngineCommand::Feed(feed.next_command());
                    if cmd_tx.try_send(command).is_err() {
                        metrics.add_feed_drops(1);
                    }
                }
            }
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
    info!("feed task stopped");
}

/// Logs a one-line metrics summary every second.
async fn metrics_task(
    metrics: Arc<Metrics>,
    cmd_tx: Sender<EngineCommand>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut previous = metrics.snapshot();

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let now = metrics.snapshot();
                info!(
                    orders_per_sec = now.orders_in - previous.orders_in,
                    events_per_sec = now.events_out - previous.events_out,
                    trades = now.trades,
                    last_seq = now.last_seq,
                    clients = now.clients,
                    feed_drops = now.feed_drops,
                    persistence_drops = now.persistence_drops,
                    persisted_rows = now.persisted_rows,
                    channel_depth = cmd_tx.len(),
                    "metrics"
                );
                previous = now;
            }
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

/// Resolves on Ctrl-C or SIGTERM.
async fn shutdown_signal() {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_ok() {
            info!("ctrl-c received");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
            info!("SIGTERM received");
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
