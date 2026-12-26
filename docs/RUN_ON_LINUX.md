# Running `AF_XDP` & Linux `perf` Flamegraphs

`AF_XDP`, `isolcpus`, `SCHED_FIFO`, and `perf` flamegraphs are Linux-only kernel subsystems and cannot be executed natively on Windows 11. All Windows-runnable proofs are already verified in [`PROOF_REPORT.md`](PROOF_REPORT.md).

Run the commands below on **bare-metal Linux** (kernel ≥ 5.4; Ubuntu 22.04+ / dual-boot / spare Linux laptop / cloud bare-metal node) to capture real `perf stat` counters, CPU flamegraphs, and `AF_XDP` RX-to-TX latency numbers.

## 1. Recommended Kernel Boot Parameters

Add to `/etc/default/grub` (`GRUB_CMDLINE_LINUX_DEFAULT`) and reboot:

```text
isolcpus=2,3,4,5 nohz_full=2,3,4,5 rcu_nocbs=2,3,4,5 intel_pstate=disable
```

Pin CPU governor to `performance` and disable NMI watchdog:

```bash
sudo cpupower frequency-set -g performance
echo 0 | sudo tee /proc/sys/kernel/nmi_watchdog
```

## 2. Full Hardware Counters + Flamegraph + Proof Bundle

```bash
# Optionally pass a real historical Nasdaq ITCH 5.0 file:
ITCH_FILE=/path/to/01302020.NASDAQ_ITCH50 \
  ENGINE_CORE=2 \
  bash scripts/linux_perf.sh
```

To render an interactive CPU flamegraph SVG (requires `cargo install flamegraph`):

```bash
sudo CARGO_PROFILE_RELEASE_DEBUG=true cargo flamegraph \
  -p server --bin itch_replay -- --itch-file /path/to/01302020.NASDAQ_ITCH50 \
  -o docs/charts/itch_flamegraph.svg
```

## 3. Linux `AF_XDP` RX-to-TX Tick-to-Trade Benchmark

### Consumer laptop / `veth` mode (`XDP_COPY`):

```bash
SERVER_CORE=2 CLIENT_CORE=4 COUNT=100000 sudo -E bash scripts/run_af_xdp.sh
```

### Physical XDP-capable NIC (`XDP_ZEROCOPY`):

```bash
IFACE=enp3s0 SKB_FLAG="" SERVER_CORE=2 COUNT=100000 sudo -E bash scripts/run_af_xdp.sh
```

`xdp_t2t` ([`crates/server/src/bin/xdp_t2t.rs`](../crates/server/src/bin/xdp_t2t.rs)) maps a 16 MiB page-aligned UMEM with Fill/Completion/RX/TX rings, parses `Eth + IPv4 + UDP + 48 B WireCommand`, executes `RiskGate` + `FlatBook` (`EventSink`, hash-free `OrderHandle`), swaps packet headers in-place, submits straight onto the TX ring, and prints `p50 / p90 / p99 / p99.9 / p99.99 / max` RX-to-TX latencies via serialized hardware invariant TSC.

> **Status note:** `xdp_t2t` has been compile-tested via Cargo but **not yet executed on a live Linux kernel**. Running it end-to-end on Linux also requires attaching an eBPF `SEC("xdp")` `bpf_redirect_map(&xsks_map, ctx->rx_queue_index, XDP_PASS)` hook (plus an `XDP_PASS` stub on peer `xdp1` in `veth` mode) to steer UDP packets from the driver RX queue into the `AF_XDP` socket RX ring.
