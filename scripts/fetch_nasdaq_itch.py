#!/usr/bin/env python3
"""Resumable parallel HTTP Range downloader + streaming gzip extractor for Nasdaq ITCH 5.0.

Usage:
    python scripts/fetch_nasdaq_itch.py \
        --url "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/01302020.NASDAQ_ITCH50.gz" \
        --out "D:/Order Book/data/01302020.NASDAQ_ITCH50.gz" \
        --workers 12 --extract
"""
from __future__ import annotations

import argparse
import concurrent.futures
import gzip
import os
import shutil
import sys
import time
import urllib.request
from pathlib import Path


def get_size(url: str) -> int:
    req = urllib.request.Request(url, method="HEAD")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return int(resp.headers["Content-Length"])


def download_chunk(args: tuple[str, Path, int, int, int]) -> int:
    url, part_path, idx, start, end = args
    expected = end - start + 1
    if part_path.exists() and part_path.stat().st_size == expected:
        return expected

    have = part_path.stat().st_size if part_path.exists() else 0
    if have > expected:
        have = 0
        part_path.unlink()

    cur_start = start + have
    for attempt in range(1, 9):
        try:
            req = urllib.request.Request(
                url, headers={"Range": f"bytes={cur_start}-{end}"}
            )
            mode = "ab" if cur_start > start else "wb"
            with urllib.request.urlopen(req, timeout=60) as resp, open(
                part_path, mode
            ) as out:
                while True:
                    buf = resp.read(256 * 1024)
                    if not buf:
                        break
                    out.write(buf)
                    cur_start += len(buf)
            if cur_start - start == expected:
                return expected
        except Exception as exc:
            print(
                f"[part {idx:02d}] retry {attempt}/8 after error: {exc}",
                file=sys.stderr,
                flush=True,
            )
            time.sleep(min(2 * attempt, 10))
    raise RuntimeError(f"part {idx} failed after retries ({cur_start - start}/{expected})")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--workers", type=int, default=12)
    ap.add_argument("--parts", type=int, default=32)
    ap.add_argument("--extract", action="store_true")
    ap.add_argument("--keep-gz", action="store_true")
    args = ap.parse_args()

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    parts_dir = out.parent / f".{out.name}.parts"
    parts_dir.mkdir(parents=True, exist_ok=True)

    total = get_size(args.url)
    print(f"Target: {out} ({total / (1024**2):.1f} MB, {args.parts} parts, {args.workers} workers)", flush=True)

    chunk_size = (total + args.parts - 1) // args.parts
    jobs = []
    for i in range(args.parts):
        s = i * chunk_size
        e = min(total - 1, s + chunk_size - 1)
        if s > e:
            break
        jobs.append((args.url, parts_dir / f"part_{i:03d}", i, s, e))

    # Preserve any already-downloaded contiguous prefix from a prior single-stream curl.
    if out.exists() and 0 < out.stat().st_size < total and not (parts_dir / "part_000").exists():
        prefix_sz = out.stat().st_size
        print(f"Adopting existing {prefix_sz / (1024**2):.1f} MB prefix into parts...", flush=True)
        with open(out, "rb") as src:
            for _, ppath, _, s, e in jobs:
                want = e - s + 1
                if src.tell() + want <= prefix_sz:
                    with open(ppath, "wb") as dst:
                        dst.write(src.read(want))
                elif src.tell() < prefix_sz:
                    rem = prefix_sz - src.tell()
                    with open(ppath, "wb") as dst:
                        dst.write(src.read(rem))
                    break
                else:
                    break

    t0 = time.time()
    done_bytes = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = [ex.submit(download_chunk, j) for j in jobs]
        for fut in concurrent.futures.as_completed(futs):
            done_bytes += fut.result()
            dt = max(time.time() - t0, 1e-6)
            print(
                f"Progress: {done_bytes / (1024**2):.1f}/{total / (1024**2):.1f} MB "
                f"({100 * done_bytes / total:.1f}%) avg={done_bytes / dt / (1024**2):.2f} MB/s",
                flush=True,
            )

    print("Concatenating parts...", flush=True)
    tmp_out = out.with_suffix(out.suffix + ".tmp")
    with open(tmp_out, "wb") as dst:
        for _, ppath, _, _, _ in jobs:
            with open(ppath, "rb") as src:
                shutil.copyfileobj(src, dst, length=4 * 1024 * 1024)
    if tmp_out.stat().st_size != total:
        raise RuntimeError(f"size mismatch: {tmp_out.stat().st_size} != {total}")
    tmp_out.replace(out)
    shutil.rmtree(parts_dir, ignore_errors=True)
    print(f"Download complete: {out} ({total} bytes) in {time.time() - t0:.1f}s", flush=True)

    if args.extract:
        raw_out = out.with_suffix("")
        print(f"Extracting -> {raw_out} ...", flush=True)
        t1 = time.time()
        with gzip.open(out, "rb") as gz, open(raw_out, "wb") as dst:
            shutil.copyfileobj(gz, dst, length=4 * 1024 * 1024)
        print(
            f"Extract complete: {raw_out} ({raw_out.stat().st_size / (1024**3):.2f} GiB) "
            f"in {time.time() - t1:.1f}s",
            flush=True,
        )
        if not args.keep_gz:
            out.unlink(missing_ok=True)
            print(f"Removed compressed archive {out} to save disk space.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
