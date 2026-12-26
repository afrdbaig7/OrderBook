#!/usr/bin/env bash
# End-to-end Linux AF_XDP RX-to-TX benchmark harness over a virtual veth pair
# (works on any consumer Linux laptop with kernel >= 5.4, no special NIC needed)
# OR pass IFACE=<nic> to run directly on a physical XDP-capable interface.
set -euo pipefail

SERVER_CORE="${SERVER_CORE:-2}"
CLIENT_CORE="${CLIENT_CORE:-4}"
COUNT="${COUNT:-100000}"
WARMUP="${WARMUP:-5000}"
SKB_FLAG="${SKB_FLAG:---skb-mode}"

echo "=== Building xdp_t2t in release mode ==="
cargo build --release -p server --bin xdp_t2t

if [[ -n "${IFACE:-}" ]]; then
  echo "=== Running AF_XDP server directly on ${IFACE} (core ${SERVER_CORE}) ==="
  exec sudo ./target/release/xdp_t2t --mode server --iface "${IFACE}" \
    --core "${SERVER_CORE}" --rt --count "${COUNT}" --warmup "${WARMUP}" ${SKB_FLAG}
fi

echo "=== Creating isolated veth pair (xdp0 <-> xdp1) ==="
cleanup() {
  sudo ip netns del xdp_cli 2>/dev/null || true
  sudo ip link del xdp0 2>/dev/null || true
}
trap cleanup EXIT

cleanup
sudo ip link add xdp0 type veth peer name xdp1
sudo ip netns add xdp_cli
sudo ip link set xdp1 netns xdp_cli
sudo ip addr add 10.99.0.1/24 dev xdp0
sudo ip link set xdp0 up
sudo ip netns exec xdp_cli ip addr add 10.99.0.2/24 dev xdp1
sudo ip netns exec xdp_cli ip link set xdp1 up

# Optional: disable TX checksum offloading so raw UDP frames round-trip cleanly.
sudo ethtool -K xdp0 tx off rx off >/dev/null 2>&1 || true
sudo ip netns exec xdp_cli ethtool -K xdp1 tx off rx off >/dev/null 2>&1 || true

echo "=== Launching AF_XDP RX-to-TX server (core ${SERVER_CORE}) ==="
sudo ./target/release/xdp_t2t --mode server --iface xdp0 \
  --core "${SERVER_CORE}" --rt --count "${COUNT}" --warmup "${WARMUP}" --skb-mode &
SRV_PID=$!
sleep 0.5

echo "=== Launching UDP client generator in netns xdp_cli (core ${CLIENT_CORE}) ==="
sudo ip netns exec xdp_cli ./target/release/xdp_t2t --mode client \
  --src-ip 10.99.0.2 --dst-ip 10.99.0.1 \
  --core "${CLIENT_CORE}" --count "${COUNT}" --warmup "${WARMUP}"

wait "${SRV_PID}"
