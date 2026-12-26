//! Durable append-only binary Write-Ahead Log (WAL) with CRC32 integrity,
//! group-commit batching, periodic snapshots, and crash-safe tail recovery.
//!
//! Explicitly separates four durability modes so benchmarks stay 100% honest:
//! - [`WalMode::Disabled`]: pure in-memory matching (no disk writes).
//! - [`WalMode::Async`]: writes fixed 60-byte records into a wait-free SPSC ring
//!   drained by a dedicated writer thread (OS page cache; NOT power-loss safe
//!   for un-synced tail records until `finish()`).
//! - [`WalMode::GroupCommit`]: writer thread coalesces up to `batch_size` records
//!   (or `max_wait_us`), executes ONE `write_all` + ONE `sync_data()` (`fsync` /
//!   `FlushFileBuffers`), and **only then** advances `durable_seq` with `Release`
//!   ordering so callers wait until their exact record is durable on disk.
//! - [`WalMode::StrictSync`]: writes and calls `sync_data()` synchronously on
//!   every single record before returning (1 `fsync` per command).

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use engine::{FlatBook, NoopSink, Order, OrderId, Price, Snapshot, StpMode, TimeInForce};

use crate::binary_wire::{crc32, WireCommand, WIRE_FRAME_SIZE};
use crate::spsc::{spsc_channel, SpscProducer};

pub const WAL_MAGIC: &[u8; 8] = b"OBWAL001";
pub const WAL_VERSION: u32 = 1;
pub const WAL_HEADER_SIZE: usize = 12;
pub const WAL_RECORD_SIZE: usize = 8 + WIRE_FRAME_SIZE + 4; // [u64 seq][48 B cmd][u32 crc32]

const SNAP_MAGIC: &[u8; 8] = b"OBSNP001";

/// Durability mode for command journaling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalMode {
    Disabled,
    Async,
    GroupCommit { batch_size: usize, max_wait_us: u64 },
    StrictSync,
}

/// Summary returned after replaying a WAL file on startup / recovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveryReport {
    pub replayed_commands: u64,
    pub last_seq: u64,
    /// `true` if a partial or CRC-corrupted trailing record was safely ignored
    /// (simulating mid-write power loss).
    pub truncated_tail: bool,
}

/// One queued WAL record paired with its sequence number for group-commit acking.
#[derive(Clone, Copy)]
struct WalEntry {
    seq: u64,
    bytes: [u8; WAL_RECORD_SIZE],
}

fn encode_record(seq: u64, cmd: &WireCommand) -> [u8; WAL_RECORD_SIZE] {
    let mut rec = [0u8; WAL_RECORD_SIZE];
    rec[0..8].copy_from_slice(&seq.to_le_bytes());
    let frame = cmd.encode();
    rec[8..8 + WIRE_FRAME_SIZE].copy_from_slice(&frame);
    let c = crc32(&rec[0..8 + WIRE_FRAME_SIZE]);
    rec[8 + WIRE_FRAME_SIZE..WAL_RECORD_SIZE].copy_from_slice(&c.to_le_bytes());
    rec
}

fn open_wal_file(path: &Path) -> io::Result<File> {
    let exists_and_nonempty = path.metadata().map(|m| m.len() > 0).unwrap_or(false);
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(path)?;
    if !exists_and_nonempty {
        file.write_all(WAL_MAGIC)?;
        file.write_all(&WAL_VERSION.to_le_bytes())?;
        file.sync_data()?;
    }
    Ok(file)
}

/// Append-only WAL writer supporting `Disabled`, `Async`, `GroupCommit`, and `StrictSync`.
pub struct WalWriter {
    mode: WalMode,
    sync_file: Option<File>,
    tx: Option<SpscProducer<WalEntry>>,
    worker_handle: Option<JoinHandle<io::Result<u64>>>,
    durable_seq: Arc<AtomicU64>,
    fsync_count: Arc<AtomicU64>,
    worker_failed: Arc<AtomicBool>,
    records_written: u64,
}

impl WalWriter {
    pub fn open(path: &Path, mode: WalMode, ring_cap: usize) -> io::Result<Self> {
        let durable_seq = Arc::new(AtomicU64::new(0));
        let fsync_count = Arc::new(AtomicU64::new(0));
        let worker_failed = Arc::new(AtomicBool::new(false));

        match mode {
            WalMode::Disabled => Ok(Self {
                mode,
                sync_file: None,
                tx: None,
                worker_handle: None,
                durable_seq,
                fsync_count,
                worker_failed,
                records_written: 0,
            }),
            WalMode::StrictSync => {
                let file = open_wal_file(path)?;
                Ok(Self {
                    mode,
                    sync_file: Some(file),
                    tx: None,
                    worker_handle: None,
                    durable_seq,
                    fsync_count,
                    worker_failed,
                    records_written: 0,
                })
            }
            WalMode::Async => {
                let mut file = open_wal_file(path)?;
                let (tx, mut rx) = spsc_channel::<WalEntry>(ring_cap);
                let durable_w = durable_seq.clone();
                let fsync_w = fsync_count.clone();
                let failed_w = worker_failed.clone();
                let handle = std::thread::Builder::new()
                    .name("wal-async".to_string())
                    .spawn(move || -> io::Result<u64> {
                        let mut written = 0u64;
                        let mut last_seq = 0u64;
                        let mut batch = Vec::with_capacity(64 * WAL_RECORD_SIZE);
                        let res = (|| -> io::Result<u64> {
                            loop {
                                batch.clear();
                                while batch.len() < 64 * WAL_RECORD_SIZE {
                                    match rx.try_pop() {
                                        Some(entry) => {
                                            batch.extend_from_slice(&entry.bytes);
                                            last_seq = entry.seq;
                                        }
                                        None => break,
                                    }
                                }
                                if !batch.is_empty() {
                                    file.write_all(&batch)?;
                                    written += (batch.len() / WAL_RECORD_SIZE) as u64;
                                } else if rx.is_closed_and_empty() {
                                    break;
                                } else {
                                    std::hint::spin_loop();
                                }
                            }
                            file.flush()?;
                            file.sync_data()?;
                            fsync_w.fetch_add(1, Ordering::Relaxed);
                            durable_w.store(last_seq, Ordering::Release);
                            Ok(written)
                        })();
                        if res.is_err() {
                            failed_w.store(true, Ordering::Release);
                        }
                        res
                    })?;
                Ok(Self {
                    mode,
                    sync_file: None,
                    tx: Some(tx),
                    worker_handle: Some(handle),
                    durable_seq,
                    fsync_count,
                    worker_failed,
                    records_written: 0,
                })
            }
            WalMode::GroupCommit {
                batch_size,
                max_wait_us,
            } => {
                let target_batch = batch_size.max(1);
                let max_wait = Duration::from_micros(max_wait_us);
                let mut file = open_wal_file(path)?;
                let (tx, mut rx) = spsc_channel::<WalEntry>(ring_cap.max(target_batch * 4));
                let durable_w = durable_seq.clone();
                let fsync_w = fsync_count.clone();
                let failed_w = worker_failed.clone();

                let handle = std::thread::Builder::new()
                    .name("wal-group-commit".to_string())
                    .spawn(move || -> io::Result<u64> {
                        let mut written = 0u64;
                        let mut batch = Vec::with_capacity(target_batch * WAL_RECORD_SIZE);
                        let res = (|| -> io::Result<u64> {
                            loop {
                                batch.clear();
                                let mut batch_count = 0usize;

                                // Wait for the first record of the batch (or shutdown).
                                let first = loop {
                                    if let Some(entry) = rx.try_pop() {
                                        break Some(entry);
                                    }
                                    if rx.is_closed_and_empty() {
                                        break None;
                                    }
                                    std::hint::spin_loop();
                                };
                                let Some(first) = first else {
                                    break;
                                };

                                batch.extend_from_slice(&first.bytes);
                                batch_count += 1;
                                let mut highest_seq = first.seq;

                                // Coalesce up to `target_batch` records or `max_wait`.
                                let deadline = Instant::now() + max_wait;
                                while batch_count < target_batch {
                                    if let Some(entry) = rx.try_pop() {
                                        batch.extend_from_slice(&entry.bytes);
                                        batch_count += 1;
                                        highest_seq = entry.seq;
                                    } else if rx.is_closed_and_empty()
                                        || max_wait_us == 0
                                        || Instant::now() >= deadline
                                    {
                                        break;
                                    } else {
                                        std::hint::spin_loop();
                                    }
                                }

                                // Single write + single fsync for the whole batch!
                                file.write_all(&batch)?;
                                file.sync_data()?;
                                fsync_w.fetch_add(1, Ordering::Relaxed);
                                written += batch_count as u64;
                                // Only publish durability AFTER sync_data() succeeds.
                                durable_w.store(highest_seq, Ordering::Release);
                            }
                            Ok(written)
                        })();
                        if res.is_err() {
                            failed_w.store(true, Ordering::Release);
                        }
                        res
                    })?;

                Ok(Self {
                    mode,
                    sync_file: None,
                    tx: Some(tx),
                    worker_handle: Some(handle),
                    durable_seq,
                    fsync_count,
                    worker_failed,
                    records_written: 0,
                })
            }
        }
    }

    #[inline]
    pub fn mode(&self) -> WalMode {
        self.mode
    }

    #[inline]
    pub fn records_written(&self) -> u64 {
        self.records_written
    }

    #[inline]
    pub fn fsync_count(&self) -> u64 {
        self.fsync_count.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn durable_seq(&self) -> u64 {
        self.durable_seq.load(Ordering::Acquire)
    }

    /// Appends one command record.
    ///
    /// - In `Disabled`: no-op.
    /// - In `StrictSync`: writes and `sync_data()`s immediately (durable on return).
    /// - In `Async` / `GroupCommit`: enqueues into the wait-free SPSC ring (call
    ///   [`Self::wait_durable`] to block until `sync_data()` completes for `seq`).
    #[inline]
    pub fn append(&mut self, seq: u64, cmd: &WireCommand) -> io::Result<()> {
        match self.mode {
            WalMode::Disabled => Ok(()),
            WalMode::StrictSync => {
                let rec = encode_record(seq, cmd);
                let file = self.sync_file.as_mut().expect("sync file present");
                file.write_all(&rec)?;
                file.sync_data()?;
                self.fsync_count.fetch_add(1, Ordering::Relaxed);
                self.durable_seq.store(seq, Ordering::Release);
                self.records_written += 1;
                Ok(())
            }
            WalMode::Async | WalMode::GroupCommit { .. } => {
                let bytes = encode_record(seq, cmd);
                let tx = self.tx.as_mut().expect("tx present");
                tx.push_spin(WalEntry { seq, bytes })
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "wal writer exited"))?;
                self.records_written += 1;
                Ok(())
            }
        }
    }

    /// Blocks (spin-waiting) until `target_seq` is confirmed durable via `sync_data()`.
    #[inline]
    pub fn wait_durable(&self, target_seq: u64) -> io::Result<()> {
        if self.mode == WalMode::Disabled {
            return Ok(());
        }
        while self.durable_seq.load(Ordering::Acquire) < target_seq {
            if self.worker_failed.load(Ordering::Acquire) {
                return Err(io::Error::other("wal writer failed before sync_data"));
            }
            std::hint::spin_loop();
        }
        Ok(())
    }

    /// Flushes and cleanly shuts down the writer (joining the worker thread).
    pub fn finish(mut self) -> io::Result<u64> {
        drop(self.tx.take());
        if let Some(handle) = self.worker_handle.take() {
            return handle
                .join()
                .map_err(|_| io::Error::other("wal writer thread panicked"))?;
        }
        if let Some(mut file) = self.sync_file.take() {
            file.flush()?;
            file.sync_data()?;
            self.fsync_count.fetch_add(1, Ordering::Relaxed);
        }
        Ok(self.records_written)
    }
}

/// Replays all valid records from `path` into `book`, stopping cleanly if a
/// trailing record is truncated or fails CRC32 verification (crash recovery).
pub fn recover_wal_into_flat(path: &Path, book: &mut FlatBook) -> io::Result<RecoveryReport> {
    let mut data = Vec::new();
    File::open(path)?.read_to_end(&mut data)?;
    if data.len() < WAL_HEADER_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "WAL file shorter than header",
        ));
    }
    if &data[0..8] != WAL_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid WAL magic",
        ));
    }
    let version = u32::from_le_bytes(data[8..12].try_into().expect("4 bytes"));
    if version != WAL_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported WAL version {version}"),
        ));
    }

    let mut offset = WAL_HEADER_SIZE;
    let mut replayed = 0u64;
    let mut last_seq = 0u64;
    let mut truncated_tail = false;
    let mut sink = NoopSink;

    while offset < data.len() {
        if data.len() - offset < WAL_RECORD_SIZE {
            truncated_tail = true;
            break;
        }
        let rec = &data[offset..offset + WAL_RECORD_SIZE];
        let stored_crc = u32::from_le_bytes(
            rec[8 + WIRE_FRAME_SIZE..WAL_RECORD_SIZE]
                .try_into()
                .expect("4 bytes"),
        );
        let computed_crc = crc32(&rec[0..8 + WIRE_FRAME_SIZE]);
        if stored_crc != computed_crc {
            truncated_tail = true;
            break;
        }
        let seq = u64::from_le_bytes(rec[0..8].try_into().expect("8 bytes"));
        let frame: &[u8; WIRE_FRAME_SIZE] =
            rec[8..8 + WIRE_FRAME_SIZE].try_into().expect("frame size");
        let cmd = match WireCommand::decode(frame, true) {
            Ok(c) => c,
            Err(_) => {
                truncated_tail = true;
                break;
            }
        };

        apply_wire_command(book, &cmd, &mut sink);
        replayed += 1;
        last_seq = seq;
        offset += WAL_RECORD_SIZE;
    }

    Ok(RecoveryReport {
        replayed_commands: replayed,
        last_seq,
        truncated_tail,
    })
}

/// Applies a decoded [`WireCommand`] directly to a [`FlatBook`].
pub fn apply_wire_command<S: engine::EventSink>(
    book: &mut FlatBook,
    cmd: &WireCommand,
    sink: &mut S,
) {
    match *cmd {
        WireCommand::Limit {
            order_id,
            price,
            qty,
            side,
            tif,
            stp,
            owner_id,
            ..
        } => {
            let _ = book.submit_limit_ext(
                Order {
                    id: OrderId(order_id),
                    side,
                    price: Price(price),
                    qty,
                },
                owner_id,
                tif,
                stp,
                true,
                sink,
            );
        }
        WireCommand::Market {
            order_id,
            qty,
            side,
            stp,
            owner_id,
            ..
        } => {
            let _ = book.submit_market_ext(OrderId(order_id), side, qty, owner_id, stp, sink);
        }
        WireCommand::CancelById { order_id, .. } => {
            let _ = book.cancel_to_sink(OrderId(order_id), sink);
        }
        WireCommand::ModifyById {
            order_id,
            new_price,
            new_qty,
            ..
        } => {
            let _ = book.modify_to_sink(OrderId(order_id), new_qty, Price(new_price), sink);
        }
        WireCommand::CancelByHandle { handle, .. } => {
            let _ = book.cancel_by_handle(handle, sink);
        }
        WireCommand::ModifyByHandle {
            handle,
            new_price,
            new_qty,
            ..
        } => {
            let _ = book.modify_by_handle(handle, new_qty, Price(new_price), sink);
        }
    }
}

/// Saves a compact CRC32-protected L2 snapshot file.
pub fn save_snapshot(path: &Path, snap: &Snapshot) -> io::Result<()> {
    let mut buf = Vec::with_capacity(32 + (snap.bids.len() + snap.asks.len()) * 16);
    buf.extend_from_slice(SNAP_MAGIC);
    buf.extend_from_slice(&snap.seq.to_le_bytes());
    buf.extend_from_slice(&(snap.bids.len() as u64).to_le_bytes());
    buf.extend_from_slice(&(snap.asks.len() as u64).to_le_bytes());
    for &(price, qty) in &snap.bids {
        buf.extend_from_slice(&price.0.to_le_bytes());
        buf.extend_from_slice(&qty.to_le_bytes());
    }
    for &(price, qty) in &snap.asks {
        buf.extend_from_slice(&price.0.to_le_bytes());
        buf.extend_from_slice(&qty.to_le_bytes());
    }
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());

    let mut file = File::create(path)?;
    file.write_all(&buf)?;
    file.sync_data()?;
    Ok(())
}

/// Loads and CRC32-verifies a snapshot file written by [`save_snapshot`].
pub fn load_snapshot(path: &Path) -> io::Result<Snapshot> {
    let mut data = Vec::new();
    File::open(path)?.read_to_end(&mut data)?;
    if data.len() < 36 || &data[0..8] != SNAP_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid snapshot header",
        ));
    }
    let body_end = data.len() - 4;
    let stored = u32::from_le_bytes(data[body_end..].try_into().expect("4 bytes"));
    if stored != crc32(&data[..body_end]) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot crc32 mismatch",
        ));
    }
    let seq = u64::from_le_bytes(data[8..16].try_into().expect("8 bytes"));
    let bid_len = u64::from_le_bytes(data[16..24].try_into().expect("8 bytes")) as usize;
    let ask_len = u64::from_le_bytes(data[24..32].try_into().expect("8 bytes")) as usize;
    let expected_len = 32 + (bid_len + ask_len) * 16 + 4;
    if data.len() != expected_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot length mismatch",
        ));
    }
    let mut off = 32;
    let mut bids = Vec::with_capacity(bid_len);
    for _ in 0..bid_len {
        let p = u64::from_le_bytes(data[off..off + 8].try_into().expect("8"));
        let q = u64::from_le_bytes(data[off + 8..off + 16].try_into().expect("8"));
        bids.push((Price(p), q));
        off += 16;
    }
    let mut asks = Vec::with_capacity(ask_len);
    for _ in 0..ask_len {
        let p = u64::from_le_bytes(data[off..off + 8].try_into().expect("8"));
        let q = u64::from_le_bytes(data[off + 8..off + 16].try_into().expect("8"));
        asks.push((Price(p), q));
        off += 16;
    }
    Ok(Snapshot { seq, bids, asks })
}

#[allow(dead_code)]
fn _assert_types(_: (TimeInForce, StpMode)) {}

#[cfg(test)]
mod tests {
    use super::*;
    use engine::{sha256_hex, FlatBookConfig, Side};

    #[test]
    fn group_commit_and_bitflip_recovery_preserve_exact_canonical_sha256() {
        let dir = std::env::temp_dir().join(format!("ob_wal_gc_test_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let wal_path = dir.join("gc.wal");
        let snap_path = dir.join("gc.snap");
        let _ = std::fs::remove_file(&wal_path);

        let cfg = FlatBookConfig {
            base_price: 900,
            tick_count: 256,
            max_orders: 512,
        };
        let mut ref_book = FlatBook::new(cfg).unwrap();
        let mut sink = NoopSink;

        let mut writer = WalWriter::open(
            &wal_path,
            WalMode::GroupCommit {
                batch_size: 16,
                max_wait_us: 200,
            },
            256,
        )
        .expect("open group commit wal");

        for i in 1..=64u64 {
            let cmd = if i % 5 == 0 {
                WireCommand::CancelById {
                    order_id: i - 2,
                    symbol_id: 0,
                    client_ts_ns: i,
                }
            } else {
                WireCommand::Limit {
                    order_id: i,
                    price: if i % 2 == 0 {
                        1000 + (i % 7)
                    } else {
                        1004 - (i % 5)
                    },
                    qty: 10 + (i % 20),
                    side: if i % 2 == 0 { Side::Bid } else { Side::Ask },
                    tif: TimeInForce::Gtc,
                    stp: StpMode::None,
                    symbol_id: 0,
                    owner_id: ((i % 4) + 1) as u32,
                    client_ts_ns: i,
                }
            };
            writer.append(i, &cmd).expect("append");
            apply_wire_command(&mut ref_book, &cmd, &mut sink);
        }
        writer.wait_durable(64).expect("wait durable");
        let fsyncs = writer.fsync_count();
        assert!(fsyncs < 64, "expected batched fsyncs, got {fsyncs}");
        assert_eq!(writer.finish().expect("finish"), 64);

        let expected_hash = ref_book.canonical_state_sha256();

        // Append a full 60B record then flip 1 bit inside it (simulating torn/corrupt write).
        let mut corrupt = encode_record(
            65,
            &WireCommand::Limit {
                order_id: 999,
                price: 1050,
                qty: 99,
                side: Side::Bid,
                tif: TimeInForce::Gtc,
                stp: StpMode::None,
                symbol_id: 0,
                owner_id: 1,
                client_ts_ns: 65,
            },
        );
        corrupt[20] ^= 0x01;
        let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
        f.write_all(&corrupt).unwrap();
        drop(f);

        let mut recovered = FlatBook::new(cfg).unwrap();
        let report = recover_wal_into_flat(&wal_path, &mut recovered).expect("recover");
        assert_eq!(report.replayed_commands, 64);
        assert_eq!(report.last_seq, 64);
        assert!(report.truncated_tail);
        assert_eq!(
            sha256_hex(&recovered.canonical_state_sha256()),
            sha256_hex(&expected_hash)
        );

        let snap = recovered.snapshot();
        save_snapshot(&snap_path, &snap).expect("save snap");
        assert_eq!(load_snapshot(&snap_path).expect("load snap"), snap);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
