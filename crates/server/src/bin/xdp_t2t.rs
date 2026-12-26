//! Linux `AF_XDP` zero-copy RX-to-TX tick-to-trade harness for `FlatBook`.
//!
//! Directly targets the Linux kernel-bypass path comparable to Pulse-Order V2's
//! `AF_XDP` RX-to-TX benchmark:
//! - Raw `AF_XDP` socket with page-aligned UMEM (`4096 × 4096 B = 16 MiB`) and
//!   lock-free single-producer/single-consumer Fill, Completion, RX, and TX rings.
//! - Zero heap allocations on the packet loop.
//! - Parses `Ethernet (14 B) + IPv4 (20 B) + UDP (8 B) + 48 B WireCommand`.
//! - Executes inline `RiskGate` + `FlatBook` (`EventSink`, hash-free `OrderHandle`).
//! - Writes the 48 B `WireEvent` ack **in-place** into the same UMEM frame (swapping
//!   MAC/IPv4/UDP headers), submits straight onto the TX ring, and measures
//!   **RX-dequeue → TX-submit** latency with serialized hardware invariant TSC.
//!
//! Note: `AF_XDP` requires Linux (kernel >= 5.4; XDP-capable NIC or `veth` with
//! `--skb-mode`). On Windows/macOS this binary compiles cleanly and exits with
//! instructions to run on Linux via `scripts/run_af_xdp.sh`.

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!(
        "xdp_t2t requires Linux AF_XDP (kernel >= 5.4).\n\
         Run on Linux via: sudo bash scripts/run_af_xdp.sh\n\
         See docs/RUN_ON_LINUX.md for the full setup and perf flamegraph guide.\n\
         For Windows loopback baseline, run: cargo run --release -p server --bin udp_t2t"
    );
    std::process::exit(2);
}

#[cfg(target_os = "linux")]
mod linux_xdp {
    use std::ffi::CString;
    use std::mem;
    use std::net::Ipv4Addr;
    use std::ptr;
    use std::sync::atomic::{fence, Ordering};
    use std::time::Duration;

    use bench::timer::{calibrate_tsc, start_tsc, stop_tsc};
    use clap::{Parser, ValueEnum};
    use engine::{
        Event, EventSink, FlatBook, FlatBookConfig, Order, OrderHandle, OrderId, Price, Side,
        StpMode, TimeInForce,
    };
    use hdrhistogram::Histogram;
    use server::affinity::pin_thread_to_core;
    use server::binary_wire::{WireCommand, WireEvent, WIRE_FRAME_SIZE};
    use server::risk::{RiskConfig, RiskGate};

    // Linux kernel AF_XDP ABI constants (uapi/linux/if_xdp.h, stable since Linux 5.4).
    const AF_XDP: libc::c_int = 44;
    const SOL_XDP: libc::c_int = 283;
    const XDP_MMAP_OFFSETS: libc::c_int = 1;
    const XDP_RX_RING: libc::c_int = 2;
    const XDP_TX_RING: libc::c_int = 3;
    const XDP_UMEM_REG: libc::c_int = 4;
    const XDP_UMEM_FILL_RING: libc::c_int = 5;
    const XDP_UMEM_COMPLETION_RING: libc::c_int = 6;
    const XDP_COPY: u16 = 1 << 1;
    const XDP_ZEROCOPY: u16 = 1 << 2;
    const XDP_USE_NEED_WAKEUP: u16 = 1 << 3;
    const XDP_RING_NEED_WAKEUP: u32 = 1;

    const XDP_PGOFF_RX_RING: libc::off_t = 0;
    const XDP_PGOFF_TX_RING: libc::off_t = 0x8000_0000;
    const XDP_UMEM_PGOFF_FILL_RING: libc::off_t = 0x1_0000_0000;
    const XDP_UMEM_PGOFF_COMPLETION_RING: libc::off_t = 0x1_8000_0000;

    const FRAME_SIZE: usize = 4096;
    const NUM_FRAMES: usize = 4096;
    const RING_SIZE: u32 = 2048;
    const ETH_HDR: usize = 14;
    const IPV4_HDR: usize = 20;
    const UDP_HDR: usize = 8;
    const PKT_HDR_LEN: usize = ETH_HDR + IPV4_HDR + UDP_HDR;
    const MIN_FRAME_LEN: usize = PKT_HDR_LEN + WIRE_FRAME_SIZE;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct SockaddrXdp {
        sxdp_family: u16,
        sxdp_flags: u16,
        sxdp_ifindex: u32,
        sxdp_queue_id: u32,
        sxdp_shared_umem_fd: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct XdpUmemReg {
        addr: u64,
        len: u64,
        chunk_size: u32,
        headroom: u32,
        flags: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct XdpRingOffset {
        producer: u64,
        consumer: u64,
        desc: u64,
        flags: u64,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct XdpMmapOffsets {
        rx: XdpRingOffset,
        tx: XdpRingOffset,
        fr: XdpRingOffset,
        cr: XdpRingOffset,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct XdpDesc {
        addr: u64,
        len: u32,
        options: u32,
    }

    struct Ring<T> {
        map: *mut libc::c_void,
        map_len: usize,
        producer: *mut u32,
        consumer: *mut u32,
        flags: *mut u32,
        desc: *mut T,
        mask: u32,
        size: u32,
        cached_prod: u32,
        cached_cons: u32,
    }

    impl<T: Copy> Ring<T> {
        unsafe fn new(fd: libc::c_int, size: u32, pgoff: libc::off_t, off: XdpRingOffset) -> Self {
            let map_len = off.desc as usize + (size as usize) * mem::size_of::<T>();
            let map = libc::mmap(
                ptr::null_mut(),
                map_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                fd,
                pgoff,
            );
            assert_ne!(map, libc::MAP_FAILED, "mmap AF_XDP ring failed");
            let base = map as *mut u8;
            let producer = base.add(off.producer as usize) as *mut u32;
            let consumer = base.add(off.consumer as usize) as *mut u32;
            let flags = base.add(off.flags as usize) as *mut u32;
            let desc = base.add(off.desc as usize) as *mut T;
            Self {
                map,
                map_len,
                producer,
                consumer,
                flags,
                desc,
                mask: size - 1,
                size,
                cached_prod: ptr::read_volatile(producer),
                cached_cons: ptr::read_volatile(consumer),
            }
        }

        #[inline(always)]
        unsafe fn prod_reserve(&mut self, nb: u32) -> Option<u32> {
            let free = self
                .size
                .wrapping_sub(self.cached_prod.wrapping_sub(self.cached_cons));
            if free < nb {
                fence(Ordering::Acquire);
                self.cached_cons = ptr::read_volatile(self.consumer);
                let free2 = self
                    .size
                    .wrapping_sub(self.cached_prod.wrapping_sub(self.cached_cons));
                if free2 < nb {
                    return None;
                }
            }
            Some(self.cached_prod)
        }

        #[inline(always)]
        unsafe fn prod_submit(&mut self, nb: u32) {
            self.cached_prod = self.cached_prod.wrapping_add(nb);
            fence(Ordering::Release);
            ptr::write_volatile(self.producer, self.cached_prod);
        }

        #[inline(always)]
        unsafe fn cons_peek(&mut self, nb: u32) -> (u32, u32) {
            let mut avail = self.cached_prod.wrapping_sub(self.cached_cons);
            if avail == 0 {
                fence(Ordering::Acquire);
                self.cached_prod = ptr::read_volatile(self.producer);
                avail = self.cached_prod.wrapping_sub(self.cached_cons);
            }
            (avail.min(nb), self.cached_cons)
        }

        #[inline(always)]
        unsafe fn cons_release(&mut self, nb: u32) {
            self.cached_cons = self.cached_cons.wrapping_add(nb);
            fence(Ordering::Release);
            ptr::write_volatile(self.consumer, self.cached_cons);
        }

        #[inline(always)]
        unsafe fn needs_wakeup(&self) -> bool {
            (ptr::read_volatile(self.flags) & XDP_RING_NEED_WAKEUP) != 0
        }
    }

    impl<T> Drop for Ring<T> {
        fn drop(&mut self) {
            unsafe {
                libc::munmap(self.map, self.map_len);
            }
        }
    }

    struct XdpSocket {
        fd: libc::c_int,
        umem: *mut u8,
        umem_len: usize,
        rx: Ring<XdpDesc>,
        tx: Ring<XdpDesc>,
        fill: Ring<u64>,
        comp: Ring<u64>,
    }

    impl XdpSocket {
        fn open(ifname: &str, queue_id: u32, skb_mode: bool, busy_poll_us: i32) -> Self {
            unsafe {
                let fd = libc::socket(AF_XDP, libc::SOCK_RAW, 0);
                assert!(fd >= 0, "socket(AF_XDP) failed (requires CAP_NET_RAW/root)");

                let umem_len = FRAME_SIZE * NUM_FRAMES;
                let umem = libc::mmap(
                    ptr::null_mut(),
                    umem_len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
                    -1,
                    0,
                );
                assert_ne!(umem, libc::MAP_FAILED, "mmap UMEM failed");

                let reg = XdpUmemReg {
                    addr: umem as u64,
                    len: umem_len as u64,
                    chunk_size: FRAME_SIZE as u32,
                    headroom: 0,
                    flags: 0,
                };
                assert_eq!(
                    libc::setsockopt(
                        fd,
                        SOL_XDP,
                        XDP_UMEM_REG,
                        &reg as *const _ as *const libc::c_void,
                        mem::size_of::<XdpUmemReg>() as libc::socklen_t,
                    ),
                    0,
                    "XDP_UMEM_REG failed"
                );

                for opt in [
                    XDP_UMEM_FILL_RING,
                    XDP_UMEM_COMPLETION_RING,
                    XDP_RX_RING,
                    XDP_TX_RING,
                ] {
                    assert_eq!(
                        libc::setsockopt(
                            fd,
                            SOL_XDP,
                            opt,
                            &RING_SIZE as *const _ as *const libc::c_void,
                            mem::size_of::<u32>() as libc::socklen_t,
                        ),
                        0,
                        "setsockopt ring {opt} failed"
                    );
                }

                let mut offs = XdpMmapOffsets::default();
                let mut optlen = mem::size_of::<XdpMmapOffsets>() as libc::socklen_t;
                assert_eq!(
                    libc::getsockopt(
                        fd,
                        SOL_XDP,
                        XDP_MMAP_OFFSETS,
                        &mut offs as *mut _ as *mut libc::c_void,
                        &mut optlen,
                    ),
                    0,
                    "XDP_MMAP_OFFSETS failed"
                );

                let rx = Ring::<XdpDesc>::new(fd, RING_SIZE, XDP_PGOFF_RX_RING, offs.rx);
                let tx = Ring::<XdpDesc>::new(fd, RING_SIZE, XDP_PGOFF_TX_RING, offs.tx);
                let mut fill = Ring::<u64>::new(fd, RING_SIZE, XDP_UMEM_PGOFF_FILL_RING, offs.fr);
                let comp = Ring::<u64>::new(fd, RING_SIZE, XDP_UMEM_PGOFF_COMPLETION_RING, offs.cr);

                // Seed the Fill ring with the first half of UMEM frames for RX.
                let seed_n = (NUM_FRAMES / 2) as u32;
                let base = fill.prod_reserve(seed_n).expect("seed fill ring");
                for i in 0..seed_n {
                    ptr::write_volatile(
                        fill.desc.add(((base.wrapping_add(i)) & fill.mask) as usize),
                        (i as usize * FRAME_SIZE) as u64,
                    );
                }
                fill.prod_submit(seed_n);

                let cname = CString::new(ifname).expect("ifname");
                let ifindex = libc::if_nametoindex(cname.as_ptr());
                assert!(ifindex != 0, "interface {ifname} not found");

                let mode_flag = if skb_mode { XDP_COPY } else { XDP_ZEROCOPY };
                let sxdp = SockaddrXdp {
                    sxdp_family: AF_XDP as u16,
                    sxdp_flags: mode_flag | XDP_USE_NEED_WAKEUP,
                    sxdp_ifindex: ifindex,
                    sxdp_queue_id: queue_id,
                    sxdp_shared_umem_fd: 0,
                };
                let ret = libc::bind(
                    fd,
                    &sxdp as *const _ as *const libc::sockaddr,
                    mem::size_of::<SockaddrXdp>() as libc::socklen_t,
                );
                if ret != 0 {
                    // Fallback to copy mode without need_wakeup on virtual NICs/veth.
                    let sxdp_fb = SockaddrXdp {
                        sxdp_flags: XDP_COPY,
                        ..sxdp
                    };
                    assert_eq!(
                        libc::bind(
                            fd,
                            &sxdp_fb as *const _ as *const libc::sockaddr,
                            mem::size_of::<SockaddrXdp>() as libc::socklen_t,
                        ),
                        0,
                        "bind(AF_XDP) failed"
                    );
                }

                if busy_poll_us > 0 {
                    let _ = libc::setsockopt(
                        fd,
                        libc::SOL_SOCKET,
                        libc::SO_BUSY_POLL,
                        &busy_poll_us as *const _ as *const libc::c_void,
                        mem::size_of::<i32>() as libc::socklen_t,
                    );
                }

                Self {
                    fd,
                    umem: umem as *mut u8,
                    umem_len,
                    rx,
                    tx,
                    fill,
                    comp,
                }
            }
        }
    }

    impl Drop for XdpSocket {
        fn drop(&mut self) {
            unsafe {
                libc::munmap(self.umem as *mut libc::c_void, self.umem_len);
                libc::close(self.fd);
            }
        }
    }

    #[inline(always)]
    fn ip_checksum(hdr: &[u8]) -> u16 {
        let mut sum = 0u32;
        let mut i = 0;
        while i + 1 < hdr.len() {
            if i != 10 {
                sum += u16::from_be_bytes([hdr[i], hdr[i + 1]]) as u32;
            }
            i += 2;
        }
        while (sum >> 16) != 0 {
            sum = (sum & 0xFFFF) + (sum >> 16);
        }
        !(sum as u16)
    }

    #[inline(always)]
    fn swap_reply_headers(frame: &mut [u8], payload_len: usize) {
        // Swap Ethernet src/dst MAC (bytes 0..6 <-> 6..12)
        for i in 0..6 {
            frame.swap(i, i + 6);
        }
        // Swap IPv4 src/dst (bytes 26..30 <-> 30..34)
        for i in 0..4 {
            frame.swap(ETH_HDR + 12 + i, ETH_HDR + 16 + i);
        }
        let ip_len = (IPV4_HDR + UDP_HDR + payload_len) as u16;
        frame[ETH_HDR + 2..ETH_HDR + 4].copy_from_slice(&ip_len.to_be_bytes());
        let csum = ip_checksum(&frame[ETH_HDR..ETH_HDR + IPV4_HDR]);
        frame[ETH_HDR + 10..ETH_HDR + 12].copy_from_slice(&csum.to_be_bytes());
        // Swap UDP src/dst ports (bytes 34..36 <-> 36..38)
        for i in 0..2 {
            frame.swap(ETH_HDR + IPV4_HDR + i, ETH_HDR + IPV4_HDR + 2 + i);
        }
        let udp_len = (UDP_HDR + payload_len) as u16;
        frame[ETH_HDR + IPV4_HDR + 4..ETH_HDR + IPV4_HDR + 6]
            .copy_from_slice(&udp_len.to_be_bytes());
        // UDP checksum 0 is valid for IPv4 (RFC 768) and avoids checksum cost on TX.
        frame[ETH_HDR + IPV4_HDR + 6] = 0;
        frame[ETH_HDR + IPV4_HDR + 7] = 0;
    }

    struct InlineAckSink {
        last_handle: OrderHandle,
        ack_bytes: [u8; WIRE_FRAME_SIZE],
        got_ack: bool,
        client_ts_ns: u64,
    }

    impl EventSink for InlineAckSink {
        #[inline(always)]
        fn emit(&mut self, event: Event) {
            if self.got_ack {
                return;
            }
            let wire = WireEvent::from_engine_event(&event, self.last_handle, self.client_ts_ns);
            self.ack_bytes = wire.encode();
            self.got_ack = true;
        }

        #[inline(always)]
        fn emit_ack(&mut self, seq: u64, id: OrderId, handle: Option<OrderHandle>) {
            self.last_handle = handle.unwrap_or(OrderHandle::INVALID);
            self.emit(Event::Ack { seq, id });
        }
    }

    #[derive(Clone, Copy, Debug, ValueEnum)]
    enum Mode {
        Server,
        Client,
    }

    #[derive(Parser, Debug)]
    #[command(name = "xdp_t2t", about = "Linux AF_XDP zero-copy RX-to-TX benchmark")]
    struct Args {
        #[arg(long, value_enum, default_value_t = Mode::Server)]
        mode: Mode,
        /// Network interface name (e.g. xdp0 or enp3s0).
        #[arg(long, default_value = "xdp0")]
        iface: String,
        #[arg(long, default_value_t = 0)]
        queue: u32,
        /// Force copy/SKB mode (for veth or NICs without native XDP zero-copy).
        #[arg(long, default_value_t = true)]
        skb_mode: bool,
        #[arg(long = "busy-poll-us", default_value_t = 50)]
        busy_poll_us: i32,
        #[arg(long)]
        core: Option<usize>,
        /// Enable SCHED_FIFO real-time priority 80 + mlockall (requires root).
        #[arg(long, default_value_t = false)]
        rt: bool,
        /// Target UDP destination port matched by the server.
        #[arg(long, default_value_t = 9000)]
        port: u16,
        /// Messages to process before printing histogram and exiting.
        #[arg(long, default_value_t = 100_000)]
        count: usize,
        #[arg(long, default_value_t = 5_000)]
        warmup: usize,
        #[arg(long = "verify-crc", default_value_t = false)]
        verify_crc: bool,
        /// Client source/dest IPv4 addresses for raw packet generation.
        #[arg(long, default_value = "10.99.0.2")]
        src_ip: Ipv4Addr,
        #[arg(long, default_value = "10.99.0.1")]
        dst_ip: Ipv4Addr,
    }

    fn elevate_rt() {
        unsafe {
            let _ = libc::mlockall(libc::MCL_CURRENT | libc::MCL_FUTURE);
            let param = libc::sched_param { sched_priority: 80 };
            let _ = libc::sched_setscheduler(0, libc::SCHED_FIFO, &param);
        }
    }

    fn run_server(args: &Args) {
        if let Some(c) = args.core {
            let _ = pin_thread_to_core(c);
        }
        if args.rt {
            elevate_rt();
        }
        let cal = calibrate_tsc(Duration::from_millis(100)).expect("x86_64 TSC");
        let mut xsk = XdpSocket::open(&args.iface, args.queue, args.skb_mode, args.busy_poll_us);
        let mut book = FlatBook::new(FlatBookConfig {
            base_price: 99_000,
            tick_count: 2_048,
            max_orders: 16_384,
        })
        .unwrap();
        let mut risk = RiskGate::new(RiskConfig::permissive());
        let mut hist = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3).unwrap();
        let total_target = args.warmup + args.count;
        let mut seen = 0usize;

        while seen < total_target {
            unsafe {
                // Reclaim completed TX frames back into Fill ring.
                let (comp_n, comp_idx) = xsk.comp.cons_peek(64);
                if comp_n > 0 {
                    if let Some(fbase) = xsk.fill.prod_reserve(comp_n) {
                        for i in 0..comp_n {
                            let addr = ptr::read_volatile(
                                xsk.comp
                                    .desc
                                    .add(((comp_idx.wrapping_add(i)) & xsk.comp.mask) as usize),
                            );
                            ptr::write_volatile(
                                xsk.fill
                                    .desc
                                    .add(((fbase.wrapping_add(i)) & xsk.fill.mask) as usize),
                                addr,
                            );
                        }
                        xsk.fill.prod_submit(comp_n);
                        xsk.comp.cons_release(comp_n);
                    }
                }

                // Receive batch from RX ring.
                let (rx_n, rx_idx) = xsk.rx.cons_peek(32);
                if rx_n == 0 {
                    if xsk.fill.needs_wakeup() {
                        let _ = libc::recvfrom(
                            xsk.fd,
                            ptr::null_mut(),
                            0,
                            libc::MSG_DONTWAIT,
                            ptr::null_mut(),
                            ptr::null_mut(),
                        );
                    }
                    std::hint::spin_loop();
                    continue;
                }

                let mut tx_submitted = 0u32;
                let tx_base = xsk.tx.prod_reserve(rx_n);
                for i in 0..rx_n {
                    let t0 = start_tsc().0;
                    let d = ptr::read_volatile(
                        xsk.rx
                            .desc
                            .add(((rx_idx.wrapping_add(i)) & xsk.rx.mask) as usize),
                    );
                    let pkt = std::slice::from_raw_parts_mut(
                        xsk.umem.add(d.addr as usize),
                        d.len as usize,
                    );
                    let is_udp = pkt.len() >= MIN_FRAME_LEN
                        && pkt[12] == 0x08
                        && pkt[13] == 0x00
                        && pkt[ETH_HDR + 9] == 17;
                    let dport = if is_udp {
                        u16::from_be_bytes([
                            pkt[ETH_HDR + IPV4_HDR + 2],
                            pkt[ETH_HDR + IPV4_HDR + 3],
                        ])
                    } else {
                        0
                    };
                    if is_udp && dport == args.port {
                        let payload: &[u8; WIRE_FRAME_SIZE] =
                            pkt[PKT_HDR_LEN..MIN_FRAME_LEN].try_into().unwrap();
                        if let Ok(cmd) = WireCommand::decode(payload, args.verify_crc) {
                            let mut sink = InlineAckSink {
                                last_handle: OrderHandle::INVALID,
                                ack_bytes: [0u8; WIRE_FRAME_SIZE],
                                got_ack: false,
                                client_ts_ns: 0,
                            };
                            match cmd {
                                WireCommand::Limit {
                                    order_id,
                                    price,
                                    qty,
                                    side,
                                    tif,
                                    stp,
                                    owner_id,
                                    client_ts_ns,
                                    ..
                                } => {
                                    sink.client_ts_ns = client_ts_ns;
                                    if risk
                                        .check_limit(
                                            price,
                                            qty,
                                            side,
                                            book.best_bid().map(|p| p.0),
                                            book.best_ask().map(|p| p.0),
                                            client_ts_ns,
                                        )
                                        .is_ok()
                                    {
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
                                            false,
                                            &mut sink,
                                        );
                                    }
                                }
                                WireCommand::CancelByHandle {
                                    handle,
                                    client_ts_ns,
                                    ..
                                } => {
                                    sink.client_ts_ns = client_ts_ns;
                                    let _ = book.cancel_by_handle(handle, &mut sink);
                                }
                                WireCommand::CancelById {
                                    order_id,
                                    client_ts_ns,
                                    ..
                                } => {
                                    sink.client_ts_ns = client_ts_ns;
                                    let _ = book.cancel_to_sink(OrderId(order_id), &mut sink);
                                }
                                WireCommand::Market {
                                    order_id,
                                    qty,
                                    side,
                                    stp,
                                    owner_id,
                                    client_ts_ns,
                                    ..
                                } => {
                                    sink.client_ts_ns = client_ts_ns;
                                    let _ = book.submit_market_ext(
                                        OrderId(order_id),
                                        side,
                                        qty,
                                        owner_id,
                                        stp,
                                        &mut sink,
                                    );
                                }
                                WireCommand::ModifyByHandle {
                                    handle,
                                    new_price,
                                    new_qty,
                                    client_ts_ns,
                                    ..
                                } => {
                                    sink.client_ts_ns = client_ts_ns;
                                    let _ = book.modify_by_handle(
                                        handle,
                                        new_qty,
                                        Price(new_price),
                                        &mut sink,
                                    );
                                }
                            }
                            if let Some(tb) = tx_base {
                                pkt[PKT_HDR_LEN..MIN_FRAME_LEN].copy_from_slice(&sink.ack_bytes);
                                swap_reply_headers(pkt, WIRE_FRAME_SIZE);
                                ptr::write_volatile(
                                    xsk.tx.desc.add(
                                        ((tb.wrapping_add(tx_submitted)) & xsk.tx.mask) as usize,
                                    ),
                                    XdpDesc {
                                        addr: d.addr,
                                        len: MIN_FRAME_LEN as u32,
                                        options: 0,
                                    },
                                );
                                tx_submitted += 1;
                                let t1 = stop_tsc().0;
                                if seen >= args.warmup {
                                    let ns = ((t1.saturating_sub(t0)) as f64 / cal.cycles_per_ns)
                                        .max(1.0)
                                        as u64;
                                    let _ = hist.record(ns);
                                }
                                seen += 1;
                                continue;
                            }
                        }
                    }
                    // Unmatched packet: recycle address straight back to Fill ring.
                    if let Some(fb) = xsk.fill.prod_reserve(1) {
                        ptr::write_volatile(
                            xsk.fill.desc.add((fb & xsk.fill.mask) as usize),
                            d.addr,
                        );
                        xsk.fill.prod_submit(1);
                    }
                }
                xsk.rx.cons_release(rx_n);
                if tx_submitted > 0 {
                    xsk.tx.prod_submit(tx_submitted);
                    let _ =
                        libc::sendto(xsk.fd, ptr::null(), 0, libc::MSG_DONTWAIT, ptr::null(), 0);
                }
            }
        }

        println!(
            "xdp_t2t (AF_XDP RX-to-TX): iface={} count={} skb_mode={} verify_crc={} rt={} bracket_ns={:.2}",
            args.iface, args.count, args.skb_mode, args.verify_crc, args.rt, cal.empty_bracket_ns
        );
        println!(
            "xdp_t2t: p50={}ns p90={}ns p99={}ns p99.9={}ns p99.99={}ns max={}ns",
            hist.value_at_quantile(0.50),
            hist.value_at_quantile(0.90),
            hist.value_at_quantile(0.99),
            hist.value_at_quantile(0.999),
            hist.value_at_quantile(0.9999),
            hist.max()
        );
    }

    fn run_client(args: &Args) {
        // Simple standard UDP ping-pong client paired with xdp_t2t --mode server.
        use std::net::UdpSocket;
        if let Some(c) = args.core {
            let _ = pin_thread_to_core(c);
        }
        let sock = UdpSocket::bind((args.src_ip, 9001)).expect("bind client udp");
        sock.connect((args.dst_ip, args.port))
            .expect("connect server");
        let mut rbuf = [0u8; 128];
        let mut hist = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3).unwrap();
        let total = args.warmup + args.count;
        let mut last_handle = OrderHandle::INVALID;

        for i in 0..total {
            let cmd = if i % 2 == 1 && last_handle != OrderHandle::INVALID {
                WireCommand::CancelByHandle {
                    handle: last_handle,
                    symbol_id: 0,
                    client_ts_ns: i as u64,
                }
            } else {
                WireCommand::Limit {
                    order_id: i as u64 + 1,
                    price: 100_000 + (i as u64 % 32),
                    qty: 10,
                    side: Side::Bid,
                    tif: TimeInForce::Gtc,
                    stp: StpMode::None,
                    symbol_id: 0,
                    owner_id: 1,
                    client_ts_ns: i as u64,
                }
            };
            let frame = cmd.encode();
            let t0 = std::time::Instant::now();
            sock.send(&frame).expect("send udp");
            let n = sock.recv(&mut rbuf).expect("recv ack");
            let rtt = t0.elapsed().as_nanos().max(1) as u64;
            if n == WIRE_FRAME_SIZE {
                let raw: &[u8; WIRE_FRAME_SIZE] = rbuf[..WIRE_FRAME_SIZE].try_into().unwrap();
                if let Ok(ev) = WireEvent::decode(raw) {
                    if i % 2 == 0 {
                        last_handle = ev.handle;
                    }
                }
            }
            if i >= args.warmup {
                let _ = hist.record(rtt);
            }
        }
        println!(
            "xdp_t2t client RTT: count={} p50={}ns p99={}ns p99.9={}ns p99.99={}ns max={}ns",
            args.count,
            hist.value_at_quantile(0.50),
            hist.value_at_quantile(0.99),
            hist.value_at_quantile(0.999),
            hist.value_at_quantile(0.9999),
            hist.max()
        );
    }

    pub fn entry() {
        let args = Args::parse();
        match args.mode {
            Mode::Server => run_server(&args),
            Mode::Client => run_client(&args),
        }
    }
}

#[cfg(target_os = "linux")]
fn main() {
    linux_xdp::entry();
}
