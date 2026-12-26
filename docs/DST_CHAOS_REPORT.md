# Deterministic Exchange & Chaos Simulator (DST) Report

> **Command:** `cargo run --release -p server --bin chaos_sim -- --seeds 1000 --steps 500`  
> **Raw JSON:** [`dst_chaos_results.json`](dst_chaos_results.json)

## Invariant Proof Summary

| Invariant | Result | Count |
|---|---|---:|
| **Seed 42 Replay Determinism** | **PASS** | SHA-256 `039865bd7f0f78b0` |
| **Phantom / Double-Counted Fills (checked live on every report)** | **PASS** | **0** |
| **Ghost Positions (post-reconcile `oms_pos != exchange_pos`)** | **PASS** | **0** |
| **Double-Hedges / In-Flight Hedge Drift** | **PASS** | **0** |
| **Order Overfills** (`filled_qty > effective_qty`) | **PASS** | **0** |
| **Terminal-State Resurrections** | **PASS** | **0** |
| **Strategy + Hedge Accounting Mismatches** | **PASS** | **0** |

## Faults Injected & Absorbed Safely

| Metric | Count |
|---|---:|
| Independent seeds × steps | 1000 × 500 = **500000** steps |
| Inbound packet drops (8%) | 16527 |
| Outbound packet drops (8%) | 152238 |
| Duplicate venue reports injected (10%) | 26830 |
| Duplicate execution reports deduplicated by OMS | 6564 |
| Stale / racing events safely ignored | 29371 |
| Venue rate-limit rejections (8 msgs / 100 µs) | 22151 |
| Gateway disconnects injected | 5889 |
| Hedges fenced during disconnect reconciliation | 40614 |
| Reconciliations completed | 6889 |
| Total fills executed | 194545 |
| Hedges emitted | 33201 |
