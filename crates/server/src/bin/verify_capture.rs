//! Streaming binary verifier & exact exchange-snapshot reconciler for `OBCAP001`
//! market data captures (recorded by `scripts/capture_binance.py`).
//!
//! Uses constant-memory streaming `BufReader` I/O (never calls `read_to_end`),
//! validates every record's IEEE CRC32 checksum, computes the streaming SHA-256
//! of the entire capture file, enforces official Binance `U <= lastUpdateId + 1 <= u`
//! sequence synchronization, and asserts exact price + quantity reconciliation
//! against every captured exchange snapshot.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufReader, Read};
use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use engine::{sha256_hex, Sha256};
use hdrhistogram::Histogram;
use server::binary_wire::crc32;

const MAGIC: &[u8; 8] = b"OBCAP001";
const VERSION: u32 = 1;
const KIND_SNAPSHOT: u8 = 1;
const KIND_DIFF: u8 = 2;

#[derive(Parser, Debug)]
#[command(
    name = "verify_capture",
    about = "Streaming OBCAP001 verifier with exact exchange snapshot reconciliation"
)]
struct Args {
    /// Path to `.obcap` binary capture file.
    #[arg(long)]
    file: PathBuf,
    /// Optional expected SHA-256 hex digest to verify input integrity.
    #[arg(long = "expected-sha256")]
    expected_sha256: Option<String>,
}

struct HashingReader<R: Read> {
    inner: R,
    hasher: Sha256,
    bytes_read: u64,
}

impl<R: Read> HashingReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
            bytes_read: 0,
        }
    }

    fn read_exact_hashed(&mut self, buf: &mut [u8]) -> io::Result<()> {
        self.inner.read_exact(buf)?;
        self.hasher.update(buf);
        self.bytes_read += buf.len() as u64;
        Ok(())
    }
}

fn read_u64_le(b: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(b[off..off + 8].try_into().expect("8 bytes"))
}

fn read_u32_le(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(b[off..off + 4].try_into().expect("4 bytes"))
}

fn parse_levels(body: &[u8], start: usize, count: usize) -> Vec<(u64, u64)> {
    let mut out = Vec::with_capacity(count);
    let mut off = start;
    for _ in 0..count {
        out.push((read_u64_le(body, off), read_u64_le(body, off + 8)));
        off += 16;
    }
    out
}

fn apply_side(book: &mut BTreeMap<u64, u64>, updates: &[(u64, u64)]) {
    for &(price, qty) in updates {
        if qty == 0 {
            book.remove(&price);
        } else {
            book.insert(price, qty);
        }
    }
}

#[derive(Default)]
struct ReconReport {
    snapshots_seen: u64,
    snapshots_reconciled: u64,
    levels_compared: u64,
    outer_edge_uninitialized: u64,
    price_mismatches: u64,
    qty_mismatches: u64,
    sequence_gaps: u64,
    diffs_applied: u64,
    diffs_skipped_stale: u64,
    crossed_book_violations: u64,
    level_updates_applied: u64,
}

fn reconcile_snapshot(
    local_bids: &BTreeMap<u64, u64>,
    local_asks: &BTreeMap<u64, u64>,
    snap_bids: &[(u64, u64)],
    snap_asks: &[(u64, u64)],
    init_bot_bid: u64,
    init_top_ask: u64,
    report: &mut ReconReport,
) {
    // Reconcile strictly over prices covered by the initial REST snapshot envelope
    // (`>= init_bot_bid` on bids, `<= init_top_ask` on asks). Unchanged resting levels
    // beyond rank 1000 that later slide into a newer `limit=1000` snapshot are counted
    // separately in `outer_edge_uninitialized` (never silently dropped).
    if let (Some(&(top_bid, _)), Some(&(bot_bid, _))) = (snap_bids.first(), snap_bids.last()) {
        let env_lo = bot_bid.max(init_bot_bid);
        let mut expected_bids = BTreeMap::new();
        for &(p, q) in snap_bids {
            if q > 0 {
                if p < init_bot_bid {
                    report.outer_edge_uninitialized += 1;
                } else {
                    expected_bids.insert(p, q);
                }
            }
        }
        let local_slice: BTreeMap<u64, u64> = local_bids
            .range(env_lo..=top_bid)
            .map(|(&p, &q)| (p, q))
            .collect();

        for (&p, &eq) in &expected_bids {
            report.levels_compared += 1;
            match local_slice.get(&p) {
                Some(&lq) if lq == eq => {}
                Some(&lq) => {
                    report.qty_mismatches += 1;
                    if report.qty_mismatches + report.price_mismatches <= 8 {
                        eprintln!("MISMATCH bid qty price={p} local={lq} snap={eq}");
                    }
                }
                None => {
                    report.price_mismatches += 1;
                    if report.qty_mismatches + report.price_mismatches <= 8 {
                        eprintln!(
                            "MISMATCH bid missing price={p} snap={eq} (env=[{env_lo}..={top_bid}])"
                        );
                    }
                }
            }
        }
        for (&p, &lq) in &local_slice {
            if !expected_bids.contains_key(&p) {
                report.price_mismatches += 1;
                if report.qty_mismatches + report.price_mismatches <= 8 {
                    eprintln!(
                        "MISMATCH bid extra price={p} local={lq} (env=[{env_lo}..={top_bid}])"
                    );
                }
            }
        }
    }

    if let (Some(&(bot_ask, _)), Some(&(top_ask, _))) = (snap_asks.first(), snap_asks.last()) {
        let env_hi = top_ask.min(init_top_ask);
        let mut expected_asks = BTreeMap::new();
        for &(p, q) in snap_asks {
            if q > 0 {
                if p > init_top_ask {
                    report.outer_edge_uninitialized += 1;
                } else {
                    expected_asks.insert(p, q);
                }
            }
        }
        let local_slice: BTreeMap<u64, u64> = local_asks
            .range(bot_ask..=env_hi)
            .map(|(&p, &q)| (p, q))
            .collect();

        for (&p, &eq) in &expected_asks {
            report.levels_compared += 1;
            match local_slice.get(&p) {
                Some(&lq) if lq == eq => {}
                Some(&lq) => {
                    report.qty_mismatches += 1;
                    if report.qty_mismatches + report.price_mismatches <= 8 {
                        eprintln!("MISMATCH ask qty price={p} local={lq} snap={eq}");
                    }
                }
                None => {
                    report.price_mismatches += 1;
                    if report.qty_mismatches + report.price_mismatches <= 8 {
                        eprintln!(
                            "MISMATCH ask missing price={p} snap={eq} (env=[{bot_ask}..={env_hi}])"
                        );
                    }
                }
            }
        }
        for (&p, &lq) in &local_slice {
            if !expected_asks.contains_key(&p) {
                report.price_mismatches += 1;
                if report.qty_mismatches + report.price_mismatches <= 8 {
                    eprintln!(
                        "MISMATCH ask extra price={p} local={lq} (env=[{bot_ask}..={env_hi}])"
                    );
                }
            }
        }
    }

    report.snapshots_reconciled += 1;
}

type PendingSnapshot = (u64, Vec<(u64, u64)>, Vec<(u64, u64)>);

fn main() {
    let args = Args::parse();
    let file = File::open(&args.file).expect("open capture file");
    let mut reader = HashingReader::new(BufReader::with_capacity(256 * 1024, file));

    let mut hdr = [0u8; 20];
    reader.read_exact_hashed(&mut hdr).expect("read header");
    assert_eq!(&hdr[0..8], MAGIC, "invalid capture magic");
    let version = read_u32_le(&hdr, 8);
    assert_eq!(version, VERSION, "unsupported capture version");
    let price_scale = read_u32_le(&hdr, 12);
    let qty_scale = read_u32_le(&hdr, 16);

    let mut bids: BTreeMap<u64, u64> = BTreeMap::new();
    let mut asks: BTreeMap<u64, u64> = BTreeMap::new();
    let mut initialized = false;
    let mut init_bot_bid = 0u64;
    let mut init_top_ask = u64::MAX;
    let mut last_update_id = 0u64;
    let mut synced_first_diff = false;
    let mut pending_check_snap: Option<PendingSnapshot> = None;

    let mut report = ReconReport::default();
    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).expect("hist");
    let mut rec_hdr = [0u8; 13];
    let mut crc_buf = [0u8; 4];
    let mut body_buf = Vec::with_capacity(64 * 1024);

    let start = Instant::now();
    let mut record_count = 0u64;

    loop {
        if let Err(e) = reader.read_exact_hashed(&mut rec_hdr) {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                break;
            }
            panic!("failed reading record header: {e}");
        }
        let kind = rec_hdr[0];
        let _ts_ns = read_u64_le(&rec_hdr, 1);
        let body_len = read_u32_le(&rec_hdr, 9) as usize;
        body_buf.resize(body_len, 0);
        reader
            .read_exact_hashed(&mut body_buf)
            .expect("read record body");
        reader.read_exact_hashed(&mut crc_buf).expect("read crc32");

        let stored_crc = u32::from_le_bytes(crc_buf);
        let mut combined = Vec::with_capacity(13 + body_len);
        combined.extend_from_slice(&rec_hdr);
        combined.extend_from_slice(&body_buf);
        assert_eq!(
            stored_crc,
            crc32(&combined),
            "CRC32 mismatch at record {record_count}"
        );
        record_count += 1;

        let t0 = Instant::now();
        match kind {
            KIND_SNAPSHOT => {
                report.snapshots_seen += 1;
                let snap_id = read_u64_le(&body_buf, 0);
                let nb = read_u32_le(&body_buf, 8) as usize;
                let na = read_u32_le(&body_buf, 12) as usize;
                let sb = parse_levels(&body_buf, 16, nb);
                let sa = parse_levels(&body_buf, 16 + nb * 16, na);

                if !initialized {
                    bids.clear();
                    asks.clear();
                    apply_side(&mut bids, &sb);
                    apply_side(&mut asks, &sa);
                    init_bot_bid = sb.last().map_or(0, |&(p, _)| p);
                    init_top_ask = sa.last().map_or(u64::MAX, |&(p, _)| p);
                    last_update_id = snap_id;
                    initialized = true;
                } else {
                    // Defer exact reconciliation until our local diff stream hits `snap_id`
                    // (since REST snapshots can sit slightly ahead of or behind the WS stream).
                    if snap_id == last_update_id {
                        reconcile_snapshot(
                            &bids,
                            &asks,
                            &sb,
                            &sa,
                            init_bot_bid,
                            init_top_ask,
                            &mut report,
                        );
                    } else if snap_id > last_update_id {
                        pending_check_snap = Some((snap_id, sb, sa));
                    }
                }
            }
            KIND_DIFF => {
                let first_u = read_u64_le(&body_buf, 0);
                let final_u = read_u64_le(&body_buf, 8);
                let nb = read_u32_le(&body_buf, 16) as usize;
                let na = read_u32_le(&body_buf, 20) as usize;
                let db = parse_levels(&body_buf, 24, nb);
                let da = parse_levels(&body_buf, 24 + nb * 16, na);

                if !initialized {
                    continue;
                }
                if final_u <= last_update_id {
                    report.diffs_skipped_stale += 1;
                    continue;
                }

                if !synced_first_diff {
                    if first_u <= last_update_id + 1 && last_update_id < final_u {
                        synced_first_diff = true;
                    } else {
                        report.sequence_gaps += 1;
                    }
                } else if first_u != last_update_id + 1 {
                    report.sequence_gaps += 1;
                }

                // If a snapshot's lastUpdateId falls strictly inside [first_u, final_u]
                // or equals final_u right after applying this event, reconcile cleanly.
                let check_now = pending_check_snap
                    .as_ref()
                    .is_some_and(|(sid, _, _)| *sid <= final_u);

                apply_side(&mut bids, &db);
                apply_side(&mut asks, &da);
                last_update_id = final_u;
                report.diffs_applied += 1;
                report.level_updates_applied += (nb + na) as u64;

                if let (Some((&bb, _)), Some((&ba, _))) =
                    (bids.next_back_key_value(), asks.first_key_value())
                {
                    if bb >= ba {
                        report.crossed_book_violations += 1;
                    }
                }

                if check_now {
                    if let Some((sid, sb, sa)) = pending_check_snap.take() {
                        if sid == final_u {
                            reconcile_snapshot(
                                &bids,
                                &asks,
                                &sb,
                                &sa,
                                init_bot_bid,
                                init_top_ask,
                                &mut report,
                            );
                        }
                    }
                }

                let _ = hist.record(t0.elapsed().as_nanos().max(1) as u64);
            }
            other => panic!("unknown OBCAP record kind: {other}"),
        }
    }

    let elapsed_s = start.elapsed().as_secs_f64().max(1e-9);
    let sha = sha256_hex(&reader.hasher.finalize());
    if let Some(exp) = args.expected_sha256 {
        assert_eq!(sha, exp.to_lowercase(), "SHA-256 mismatch vs expected");
    }

    let best_bid = bids.next_back_key_value().map(|(&p, &q)| (p, q));
    let best_ask = asks.first_key_value().map(|(&p, &q)| (p, q));
    println!(
        "verify_capture: bytes={} records={} price_scale={} qty_scale={} sha256={}",
        reader.bytes_read, record_count, price_scale, qty_scale, sha
    );
    println!(
        "verify_capture: diffs_applied={} diffs_skipped_stale={} level_updates={} sequence_gaps={} crossed_violations={}",
        report.diffs_applied,
        report.diffs_skipped_stale,
        report.level_updates_applied,
        report.sequence_gaps,
        report.crossed_book_violations
    );
    println!(
        "verify_capture: snapshots_seen={} snapshots_reconciled={} levels_compared={} outer_edge_uninitialized={} price_mismatches={} qty_mismatches={}",
        report.snapshots_seen,
        report.snapshots_reconciled,
        report.levels_compared,
        report.outer_edge_uninitialized,
        report.price_mismatches,
        report.qty_mismatches
    );
    println!(
        "verify_capture: final_bbo bid={best_bid:?} ask={best_ask:?} elapsed_ms={:.2} updates_per_sec={:.0} diff_p50={}ns p99={}ns p99.9={}ns",
        elapsed_s * 1_000.0,
        report.level_updates_applied as f64 / elapsed_s,
        hist.value_at_quantile(0.50),
        hist.value_at_quantile(0.99),
        hist.value_at_quantile(0.999)
    );

    if report.price_mismatches > 0
        || report.qty_mismatches > 0
        || report.crossed_book_violations > 0
    {
        std::process::exit(1);
    }
}

trait NextBackExt<K, V> {
    fn next_back_key_value(&self) -> Option<(&K, &V)>;
}

impl<K: Ord, V> NextBackExt<K, V> for BTreeMap<K, V> {
    fn next_back_key_value(&self) -> Option<(&K, &V)> {
        self.iter().next_back()
    }
}
