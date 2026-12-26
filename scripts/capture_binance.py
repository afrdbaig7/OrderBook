#!/usr/bin/env python3
"""
Zero-dependency Binance Spot L2 depth + snapshot capture recorder (OBCAP001 format).

Connects to Binance public WebSocket (`wss://stream.binance.com:9443/ws/<sym>@depth@100ms`)
and fetches official REST snapshots (`https://api.binance.com/api/v3/depth?symbol=<SYM>&limit=1000`)
so `verify_capture` (Rust) can replay the real market stream and assert exact
reconciliation (0 price/qty mismatches) against Binance's own snapshots.

Binary format `OBCAP001`:
  Header (20 bytes):
    magic:      8 B  = b"OBCAP001"
    version:    u32  = 1 (LE)
    price_exp:  u32  = 2 (10^2 cents, e.g. $95000.01 -> 9500001; customizable via --price-scale)
    qty_exp:    u32  = 5 (10^5 satoshi-like units; customizable via --qty-scale)
  Records (repeated until EOF):
    kind:       u8   (1 = snapshot, 2 = diff_depth)
    ts_ns:      u64 LE
    body_len:   u32 LE
    body:       [body_len] bytes (fixed integer binary encoding, zero JSON at replay time!)
    crc32:      u32 LE (IEEE CRC32 over kind + ts_ns + body_len + body)

  Snapshot body:
    last_update_id: u64 LE
    bid_count:      u32 LE
    ask_count:      u32 LE
    bids: bid_count * (price: u64 LE, qty: u64 LE)
    asks: ask_count * (price: u64 LE, qty: u64 LE)

  Diff body:
    first_update_id (U): u64 LE
    final_update_id (u): u64 LE
    bid_count:           u32 LE
    ask_count:           u32 LE
    bids: bid_count * (price: u64 LE, qty: u64 LE)
    asks: ask_count * (price: u64 LE, qty: u64 LE)
"""

import argparse
import base64
import hashlib
import json
import os
import socket
import ssl
import struct
import sys
import time
import urllib.request
import zlib
from decimal import Decimal

MAGIC = b"OBCAP001"
VERSION = 1
KIND_SNAPSHOT = 1
KIND_DIFF = 2


def parse_fixed(val_str: str, scale: int) -> int:
    d = Decimal(val_str) * (10 ** scale)
    return int(d.to_integral_value())


def write_record(f, kind: int, ts_ns: int, body: bytes) -> None:
    hdr = struct.pack("<BQI", kind, ts_ns, len(body))
    crc = zlib.crc32(hdr + body) & 0xFFFFFFFF
    f.write(hdr)
    f.write(body)
    f.write(struct.pack("<I", crc))


def encode_levels(levels, price_scale: int, qty_scale: int) -> bytes:
    out = bytearray()
    for p, q in levels:
        out.extend(struct.pack("<QQ", parse_fixed(p, price_scale), parse_fixed(q, qty_scale)))
    return bytes(out)


def fetch_snapshot(symbol: str, limit: int = 1000) -> dict:
    url = f"https://api.binance.com/api/v3/depth?symbol={symbol.upper()}&limit={limit}"
    req = urllib.request.Request(url, headers={"User-Agent": "OrderBookCapture/1.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def write_snapshot(f, snap: dict, price_scale: int, qty_scale: int) -> int:
    last_id = int(snap["lastUpdateId"])
    bids = snap["bids"]
    asks = snap["asks"]
    body = (
        struct.pack("<QII", last_id, len(bids), len(asks))
        + encode_levels(bids, price_scale, qty_scale)
        + encode_levels(asks, price_scale, qty_scale)
    )
    write_record(f, KIND_SNAPSHOT, time.time_ns(), body)
    return last_id


def ws_connect(host: str, port: int, path: str):
    raw_sock = socket.create_connection((host, port), timeout=10)
    ctx = ssl.create_default_context()
    sock = ctx.wrap_socket(raw_sock, server_hostname=host)
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    req = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        f"Upgrade: websocket\r\n"
        f"Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        f"Sec-WebSocket-Version: 13\r\n\r\n"
    )
    sock.sendall(req.encode("ascii"))
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise RuntimeError("WebSocket handshake closed early")
        buf += chunk
    header_part, leftover = buf.split(b"\r\n\r\n", 1)
    first_line = header_part.split(b"\r\n", 1)[0]
    if b"101" not in first_line:
        raise RuntimeError(f"WebSocket handshake failed: {first_line!r}")
    return sock, bytearray(leftover)


def recv_exact(sock, buf: bytearray, n: int) -> bytes:
    while len(buf) < n:
        chunk = sock.recv(65536)
        if not chunk:
            raise EOFError("WebSocket stream closed")
        buf.extend(chunk)
    out = bytes(buf[:n])
    del buf[:n]
    return out


def ws_send_control(sock, opcode: int, payload: bytes) -> None:
    mask = os.urandom(4)
    hdr = bytes([0x80 | opcode, 0x80 | len(payload)]) + mask
    masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
    sock.sendall(hdr + masked)


def ws_read_text(sock, buf: bytearray) -> str:
    msg = bytearray()
    while True:
        b0, b1 = recv_exact(sock, buf, 2)
        fin = (b0 & 0x80) != 0
        opcode = b0 & 0x0F
        masked = (b1 & 0x80) != 0
        length = b1 & 0x7F
        if length == 126:
            (length,) = struct.unpack("!H", recv_exact(sock, buf, 2))
        elif length == 127:
            (length,) = struct.unpack("!Q", recv_exact(sock, buf, 8))
        mask = recv_exact(sock, buf, 4) if masked else None
        payload = recv_exact(sock, buf, length)
        if mask:
            payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        if opcode == 9:  # ping -> pong
            ws_send_control(sock, 10, payload[:125])
            continue
        if opcode == 10:  # pong
            continue
        if opcode == 8:  # close
            raise EOFError("Server sent close frame")
        msg.extend(payload)
        if fin:
            return msg.decode("utf-8")


def main():
    p = argparse.ArgumentParser(description="Capture real Binance Spot L2 depth + snapshots")
    p.add_argument("--symbol", default="BTCUSDT")
    p.add_argument("--seconds", type=float, default=15.0)
    p.add_argument("--output", required=True)
    p.add_argument("--price-scale", type=int, default=2)
    p.add_argument("--qty-scale", type=int, default=5)
    p.add_argument("--snap-interval", type=float, default=5.0)
    args = p.parse_args()

    sym = args.symbol.lower()
    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    sock, ws_buf = ws_connect("stream.binance.com", 9443, f"/ws/{sym}@depth@100ms")

    # Buffer a couple initial WS frames BEFORE taking the initial snapshot
    # (official Binance local order book sync protocol).
    buffered = []
    for _ in range(3):
        buffered.append((time.time_ns(), json.loads(ws_read_text(sock, ws_buf))))

    init_snap = fetch_snapshot(args.symbol, limit=1000)
    diffs_written = 0
    snaps_written = 0

    with open(args.output, "wb") as f:
        f.write(struct.pack("<8sIII", MAGIC, VERSION, args.price_scale, args.qty_scale))
        init_id = write_snapshot(f, init_snap, args.price_scale, args.qty_scale)
        snaps_written += 1

        # Write buffered frames first so initial snapshot overlaps with diff stream.
        for ts_ns, ev in buffered:
            U, u = int(ev["U"]), int(ev["u"])
            bids, asks = ev["b"], ev["a"]
            body = (
                struct.pack("<QQII", U, u, len(bids), len(asks))
                + encode_levels(bids, args.price_scale, args.qty_scale)
                + encode_levels(asks, args.price_scale, args.qty_scale)
            )
            write_record(f, KIND_DIFF, ts_ns, body)
            diffs_written += 1

        start = time.monotonic()
        last_snap_t = start
        while time.monotonic() - start < args.seconds:
            ts_ns = time.time_ns()
            ev = json.loads(ws_read_text(sock, ws_buf))
            U, u = int(ev["U"]), int(ev["u"])
            bids, asks = ev["b"], ev["a"]
            body = (
                struct.pack("<QQII", U, u, len(bids), len(asks))
                + encode_levels(bids, args.price_scale, args.qty_scale)
                + encode_levels(asks, args.price_scale, args.qty_scale)
            )
            write_record(f, KIND_DIFF, ts_ns, body)
            diffs_written += 1

            now = time.monotonic()
            if now - last_snap_t >= args.snap_interval:
                snap = fetch_snapshot(args.symbol, limit=1000)
                write_snapshot(f, snap, args.price_scale, args.qty_scale)
                snaps_written += 1
                last_snap_t = now

        # Capture one final official snapshot for reconciliation after trailing diffs.
        final_snap = fetch_snapshot(args.symbol, limit=1000)
        final_snap_id = int(final_snap["lastUpdateId"])
        write_snapshot(f, final_snap, args.price_scale, args.qty_scale)
        snaps_written += 1

        # Read a few more diffs past final_snap_id so verifier sees exact overlap.
        for _ in range(15):
            ts_ns = time.time_ns()
            ev = json.loads(ws_read_text(sock, ws_buf))
            U, u = int(ev["U"]), int(ev["u"])
            bids, asks = ev["b"], ev["a"]
            body = (
                struct.pack("<QQII", U, u, len(bids), len(asks))
                + encode_levels(bids, args.price_scale, args.qty_scale)
                + encode_levels(asks, args.price_scale, args.qty_scale)
            )
            write_record(f, KIND_DIFF, ts_ns, body)
            diffs_written += 1
            if u >= final_snap_id:
                break

    try:
        sock.close()
    except OSError:
        pass

    h = hashlib.sha256()
    with open(args.output, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    digest = h.hexdigest()
    with open(args.output + ".sha256", "w", encoding="utf-8") as sf:
        sf.write(f"{digest}  {os.path.basename(args.output)}\n")

    print(
        f"capture_binance: symbol={args.symbol.upper()} init_id={init_id} final_id={final_snap_id} "
        f"diffs={diffs_written} snapshots={snaps_written} bytes={os.path.getsize(args.output)} sha256={digest}"
    )


if __name__ == "__main__":
    main()
