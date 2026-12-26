//! Fixed-layout 48-byte little-endian binary wire protocol for low-latency
//! UDP/ring ingress and egress (zero serde, zero heap allocations).
//!
//! Layout (48 bytes total for both [`WireCommand`] and [`WireEvent`]):
//! - Bytes `0..2`: Magic `0x4F42` (`"OB"` LE)
//! - Byte  `2`:    Version (`1`)
//! - Byte  `3`:    Message type tag
//! - Bytes `4..44`: Payload fields (LE integers)
//! - Bytes `44..48`: Reserved / flags / checksum trailer (CRC32 over bytes `0..44`)

use engine::{Event, Fill, OrderHandle, OrderId, Price, RejectReason, Side, StpMode, TimeInForce};

pub const WIRE_FRAME_SIZE: usize = 48;
pub const WIRE_MAGIC: u16 = 0x4F42;
pub const WIRE_VERSION: u8 = 1;

/// Standard IEEE 802.3 CRC32 (tableless bit-by-bit? Wait — static 256-entry LUT is fast and tiny!).
const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// Computes IEEE 802.3 CRC32 checksum.
#[inline]
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in bytes {
        let idx = ((crc ^ b as u32) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32_TABLE[idx];
    }
    !crc
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireError {
    BadMagic,
    BadVersion(u8),
    BadTag(u8),
    BadChecksum,
    BadSide(u8),
}

impl std::fmt::Display for WireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadMagic => write!(f, "invalid magic bytes"),
            Self::BadVersion(v) => write!(f, "unsupported wire version: {v}"),
            Self::BadTag(t) => write!(f, "unknown wire message tag: {t}"),
            Self::BadChecksum => write!(f, "crc32 checksum mismatch"),
            Self::BadSide(s) => write!(f, "invalid side byte: {s}"),
        }
    }
}

impl std::error::Error for WireError {}

/// Compact fixed-size inbound command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireCommand {
    Limit {
        order_id: u64,
        price: u64,
        qty: u64,
        side: Side,
        tif: TimeInForce,
        stp: StpMode,
        symbol_id: u16,
        owner_id: u32,
        client_ts_ns: u64,
    },
    Market {
        order_id: u64,
        qty: u64,
        side: Side,
        stp: StpMode,
        symbol_id: u16,
        owner_id: u32,
        client_ts_ns: u64,
    },
    CancelById {
        order_id: u64,
        symbol_id: u16,
        client_ts_ns: u64,
    },
    CancelByHandle {
        handle: OrderHandle,
        symbol_id: u16,
        client_ts_ns: u64,
    },
    ModifyById {
        order_id: u64,
        new_price: u64,
        new_qty: u64,
        symbol_id: u16,
        client_ts_ns: u64,
    },
    ModifyByHandle {
        handle: OrderHandle,
        new_price: u64,
        new_qty: u64,
        symbol_id: u16,
        client_ts_ns: u64,
    },
}

const CMD_LIMIT: u8 = 1;
const CMD_MARKET: u8 = 2;
const CMD_CANCEL_ID: u8 = 3;
const CMD_CANCEL_HANDLE: u8 = 4;
const CMD_MODIFY_ID: u8 = 5;
const CMD_MODIFY_HANDLE: u8 = 6;

const EVT_ACK: u8 = 10;
const EVT_FILL: u8 = 11;
const EVT_CANCEL: u8 = 12;
const EVT_REJECT: u8 = 13;
const EVT_DELTA: u8 = 14;

/// Compact fixed-size outbound event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireEvent {
    Ack {
        seq: u64,
        id: u64,
        handle: OrderHandle,
        client_ts_ns: u64,
    },
    Fill {
        seq: u64,
        maker_id: u64,
        taker_id: u64,
        price: u64,
        qty: u64,
        taker_side: Side,
    },
    Cancel {
        seq: u64,
        id: u64,
        client_ts_ns: u64,
    },
    Reject {
        seq: u64,
        id: u64,
        reason_code: u8,
        client_ts_ns: u64,
    },
    Delta {
        seq: u64,
        side: Side,
        price: u64,
        new_total_qty: u64,
    },
}

#[inline(always)]
fn side_to_u8(side: Side) -> u8 {
    match side {
        Side::Bid => 0,
        Side::Ask => 1,
    }
}

#[inline(always)]
fn u8_to_side(b: u8) -> Result<Side, WireError> {
    match b {
        0 => Ok(Side::Bid),
        1 => Ok(Side::Ask),
        other => Err(WireError::BadSide(other)),
    }
}

#[inline(always)]
fn tif_to_u8(tif: TimeInForce) -> u8 {
    match tif {
        TimeInForce::Gtc => 0,
        TimeInForce::Ioc => 1,
        TimeInForce::Fok => 2,
        TimeInForce::PostOnly => 3,
    }
}

#[inline(always)]
fn u8_to_tif(b: u8) -> TimeInForce {
    match b {
        1 => TimeInForce::Ioc,
        2 => TimeInForce::Fok,
        3 => TimeInForce::PostOnly,
        _ => TimeInForce::Gtc,
    }
}

#[inline(always)]
fn stp_to_u8(stp: StpMode) -> u8 {
    match stp {
        StpMode::None => 0,
        StpMode::CancelResting => 1,
        StpMode::CancelTaker => 2,
        StpMode::CancelBoth => 3,
    }
}

#[inline(always)]
fn u8_to_stp(b: u8) -> StpMode {
    match b {
        1 => StpMode::CancelResting,
        2 => StpMode::CancelTaker,
        3 => StpMode::CancelBoth,
        _ => StpMode::None,
    }
}

#[inline(always)]
pub fn reject_reason_to_u8(r: RejectReason) -> u8 {
    match r {
        RejectReason::ZeroQuantity => 1,
        RejectReason::ZeroPrice => 2,
        RejectReason::QuantityOutOfRange => 3,
        RejectReason::PriceOutOfRange => 4,
        RejectReason::OrderIdOutOfRange => 5,
        RejectReason::BookDepthExceeded => 6,
        RejectReason::LevelQuantityOverflow => 7,
        RejectReason::DuplicateOrderId => 8,
        RejectReason::UnknownCancel => 9,
        RejectReason::UnknownOrder => 10,
        RejectReason::MarketUnfilled => 11,
        RejectReason::PostOnlyWouldCross => 12,
        RejectReason::FokUnfilled => 13,
        RejectReason::IocUnfilled => 14,
        RejectReason::SelfTradePrevented => 15,
    }
}

#[inline(always)]
fn write_u16(buf: &mut [u8; WIRE_FRAME_SIZE], off: usize, v: u16) {
    buf[off..off + 2].copy_from_slice(&v.to_le_bytes());
}

#[inline(always)]
fn write_u32(buf: &mut [u8; WIRE_FRAME_SIZE], off: usize, v: u32) {
    buf[off..off + 4].copy_from_slice(&v.to_le_bytes());
}

#[inline(always)]
fn write_u64(buf: &mut [u8; WIRE_FRAME_SIZE], off: usize, v: u64) {
    buf[off..off + 8].copy_from_slice(&v.to_le_bytes());
}

#[inline(always)]
fn read_u16(buf: &[u8; WIRE_FRAME_SIZE], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

#[inline(always)]
fn read_u32(buf: &[u8; WIRE_FRAME_SIZE], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

#[inline(always)]
fn read_u64(buf: &[u8; WIRE_FRAME_SIZE], off: usize) -> u64 {
    u64::from_le_bytes([
        buf[off],
        buf[off + 1],
        buf[off + 2],
        buf[off + 3],
        buf[off + 4],
        buf[off + 5],
        buf[off + 6],
        buf[off + 7],
    ])
}

#[inline]
fn finalize(buf: &mut [u8; WIRE_FRAME_SIZE], tag: u8) {
    write_u16(buf, 0, WIRE_MAGIC);
    buf[2] = WIRE_VERSION;
    buf[3] = tag;
    let c = crc32(&buf[0..44]);
    write_u32(buf, 44, c);
}

#[inline]
fn verify_header(buf: &[u8; WIRE_FRAME_SIZE], verify_crc: bool) -> Result<u8, WireError> {
    let magic = read_u16(buf, 0);
    if magic != WIRE_MAGIC {
        return Err(WireError::BadMagic);
    }
    if buf[2] != WIRE_VERSION {
        return Err(WireError::BadVersion(buf[2]));
    }
    if verify_crc {
        let expected = read_u32(buf, 44);
        let actual = crc32(&buf[0..44]);
        if expected != actual {
            return Err(WireError::BadChecksum);
        }
    }
    Ok(buf[3])
}

impl WireCommand {
    /// Encodes this command into a fixed 48-byte little-endian frame with CRC32 trailer.
    #[inline]
    pub fn encode(&self) -> [u8; WIRE_FRAME_SIZE] {
        let mut buf = [0u8; WIRE_FRAME_SIZE];
        let tag = match *self {
            WireCommand::Limit {
                order_id,
                price,
                qty,
                side,
                tif,
                stp,
                symbol_id,
                owner_id,
                client_ts_ns,
            } => {
                write_u64(&mut buf, 4, order_id);
                write_u64(&mut buf, 12, price);
                write_u64(&mut buf, 20, qty);
                write_u64(&mut buf, 28, client_ts_ns);
                write_u32(&mut buf, 36, owner_id);
                write_u16(&mut buf, 40, symbol_id);
                buf[42] = side_to_u8(side);
                buf[43] = tif_to_u8(tif) | (stp_to_u8(stp) << 4);
                CMD_LIMIT
            }
            WireCommand::Market {
                order_id,
                qty,
                side,
                stp,
                symbol_id,
                owner_id,
                client_ts_ns,
            } => {
                write_u64(&mut buf, 4, order_id);
                write_u64(&mut buf, 20, qty);
                write_u64(&mut buf, 28, client_ts_ns);
                write_u32(&mut buf, 36, owner_id);
                write_u16(&mut buf, 40, symbol_id);
                buf[42] = side_to_u8(side);
                buf[43] = stp_to_u8(stp) << 4;
                CMD_MARKET
            }
            WireCommand::CancelById {
                order_id,
                symbol_id,
                client_ts_ns,
            } => {
                write_u64(&mut buf, 4, order_id);
                write_u64(&mut buf, 28, client_ts_ns);
                write_u16(&mut buf, 40, symbol_id);
                CMD_CANCEL_ID
            }
            WireCommand::CancelByHandle {
                handle,
                symbol_id,
                client_ts_ns,
            } => {
                write_u32(&mut buf, 4, handle.slot);
                write_u32(&mut buf, 8, handle.gen);
                write_u64(&mut buf, 28, client_ts_ns);
                write_u16(&mut buf, 40, symbol_id);
                CMD_CANCEL_HANDLE
            }
            WireCommand::ModifyById {
                order_id,
                new_price,
                new_qty,
                symbol_id,
                client_ts_ns,
            } => {
                write_u64(&mut buf, 4, order_id);
                write_u64(&mut buf, 12, new_price);
                write_u64(&mut buf, 20, new_qty);
                write_u64(&mut buf, 28, client_ts_ns);
                write_u16(&mut buf, 40, symbol_id);
                CMD_MODIFY_ID
            }
            WireCommand::ModifyByHandle {
                handle,
                new_price,
                new_qty,
                symbol_id,
                client_ts_ns,
            } => {
                write_u32(&mut buf, 4, handle.slot);
                write_u32(&mut buf, 8, handle.gen);
                write_u64(&mut buf, 12, new_price);
                write_u64(&mut buf, 20, new_qty);
                write_u64(&mut buf, 28, client_ts_ns);
                write_u16(&mut buf, 40, symbol_id);
                CMD_MODIFY_HANDLE
            }
        };
        finalize(&mut buf, tag);
        buf
    }

    /// Decodes a 48-byte frame with optional CRC32 validation.
    #[inline]
    pub fn decode(buf: &[u8; WIRE_FRAME_SIZE], verify_crc: bool) -> Result<Self, WireError> {
        let tag = verify_header(buf, verify_crc)?;
        match tag {
            CMD_LIMIT => Ok(WireCommand::Limit {
                order_id: read_u64(buf, 4),
                price: read_u64(buf, 12),
                qty: read_u64(buf, 20),
                client_ts_ns: read_u64(buf, 28),
                owner_id: read_u32(buf, 36),
                symbol_id: read_u16(buf, 40),
                side: u8_to_side(buf[42])?,
                tif: u8_to_tif(buf[43] & 0x0F),
                stp: u8_to_stp(buf[43] >> 4),
            }),
            CMD_MARKET => Ok(WireCommand::Market {
                order_id: read_u64(buf, 4),
                qty: read_u64(buf, 20),
                client_ts_ns: read_u64(buf, 28),
                owner_id: read_u32(buf, 36),
                symbol_id: read_u16(buf, 40),
                side: u8_to_side(buf[42])?,
                stp: u8_to_stp(buf[43] >> 4),
            }),
            CMD_CANCEL_ID => Ok(WireCommand::CancelById {
                order_id: read_u64(buf, 4),
                client_ts_ns: read_u64(buf, 28),
                symbol_id: read_u16(buf, 40),
            }),
            CMD_CANCEL_HANDLE => Ok(WireCommand::CancelByHandle {
                handle: OrderHandle {
                    slot: read_u32(buf, 4),
                    gen: read_u32(buf, 8),
                },
                client_ts_ns: read_u64(buf, 28),
                symbol_id: read_u16(buf, 40),
            }),
            CMD_MODIFY_ID => Ok(WireCommand::ModifyById {
                order_id: read_u64(buf, 4),
                new_price: read_u64(buf, 12),
                new_qty: read_u64(buf, 20),
                client_ts_ns: read_u64(buf, 28),
                symbol_id: read_u16(buf, 40),
            }),
            CMD_MODIFY_HANDLE => Ok(WireCommand::ModifyByHandle {
                handle: OrderHandle {
                    slot: read_u32(buf, 4),
                    gen: read_u32(buf, 8),
                },
                new_price: read_u64(buf, 12),
                new_qty: read_u64(buf, 20),
                client_ts_ns: read_u64(buf, 28),
                symbol_id: read_u16(buf, 40),
            }),
            other => Err(WireError::BadTag(other)),
        }
    }
}

impl WireEvent {
    #[inline]
    pub fn from_engine_event(ev: &Event, handle: OrderHandle, client_ts_ns: u64) -> Self {
        match *ev {
            Event::Ack { seq, id } => WireEvent::Ack {
                seq,
                id: id.0,
                handle,
                client_ts_ns,
            },
            Event::Fill {
                seq,
                ref fill,
                taker_side,
            } => WireEvent::Fill {
                seq,
                maker_id: fill.maker_id.0,
                taker_id: fill.taker_id.0,
                price: fill.price.0,
                qty: fill.qty,
                taker_side,
            },
            Event::Cancel { seq, id } => WireEvent::Cancel {
                seq,
                id: id.0,
                client_ts_ns,
            },
            Event::Reject { seq, id, reason } => WireEvent::Reject {
                seq,
                id: id.0,
                reason_code: reject_reason_to_u8(reason),
                client_ts_ns,
            },
            Event::Delta {
                seq,
                side,
                price,
                new_total_qty,
            } => WireEvent::Delta {
                seq,
                side,
                price: price.0,
                new_total_qty,
            },
        }
    }

    #[inline]
    pub fn encode(&self) -> [u8; WIRE_FRAME_SIZE] {
        let mut buf = [0u8; WIRE_FRAME_SIZE];
        let tag = match *self {
            WireEvent::Ack {
                seq,
                id,
                handle,
                client_ts_ns,
            } => {
                write_u64(&mut buf, 4, seq);
                write_u64(&mut buf, 12, id);
                write_u32(&mut buf, 20, handle.slot);
                write_u32(&mut buf, 24, handle.gen);
                write_u64(&mut buf, 28, client_ts_ns);
                EVT_ACK
            }
            WireEvent::Fill {
                seq,
                maker_id,
                taker_id,
                price,
                qty,
                taker_side,
            } => {
                write_u64(&mut buf, 4, seq);
                write_u64(&mut buf, 12, maker_id);
                write_u64(&mut buf, 20, taker_id);
                write_u64(&mut buf, 28, price);
                write_u32(&mut buf, 36, qty.min(u32::MAX as u64) as u32);
                buf[42] = side_to_u8(taker_side);
                EVT_FILL
            }
            WireEvent::Cancel {
                seq,
                id,
                client_ts_ns,
            } => {
                write_u64(&mut buf, 4, seq);
                write_u64(&mut buf, 12, id);
                write_u64(&mut buf, 28, client_ts_ns);
                EVT_CANCEL
            }
            WireEvent::Reject {
                seq,
                id,
                reason_code,
                client_ts_ns,
            } => {
                write_u64(&mut buf, 4, seq);
                write_u64(&mut buf, 12, id);
                write_u64(&mut buf, 28, client_ts_ns);
                buf[42] = reason_code;
                EVT_REJECT
            }
            WireEvent::Delta {
                seq,
                side,
                price,
                new_total_qty,
            } => {
                write_u64(&mut buf, 4, seq);
                write_u64(&mut buf, 12, price);
                write_u64(&mut buf, 20, new_total_qty);
                buf[42] = side_to_u8(side);
                EVT_DELTA
            }
        };
        finalize(&mut buf, tag);
        buf
    }

    #[inline]
    pub fn decode(buf: &[u8; WIRE_FRAME_SIZE], verify_crc: bool) -> Result<Self, WireError> {
        let tag = verify_header(buf, verify_crc)?;
        match tag {
            EVT_ACK => Ok(WireEvent::Ack {
                seq: read_u64(buf, 4),
                id: read_u64(buf, 12),
                handle: OrderHandle {
                    slot: read_u32(buf, 20),
                    gen: read_u32(buf, 24),
                },
                client_ts_ns: read_u64(buf, 28),
            }),
            EVT_FILL => Ok(WireEvent::Fill {
                seq: read_u64(buf, 4),
                maker_id: read_u64(buf, 12),
                taker_id: read_u64(buf, 20),
                price: read_u64(buf, 28),
                qty: read_u32(buf, 36) as u64,
                taker_side: u8_to_side(buf[42])?,
            }),
            EVT_CANCEL => Ok(WireEvent::Cancel {
                seq: read_u64(buf, 4),
                id: read_u64(buf, 12),
                client_ts_ns: read_u64(buf, 28),
            }),
            EVT_REJECT => Ok(WireEvent::Reject {
                seq: read_u64(buf, 4),
                id: read_u64(buf, 12),
                client_ts_ns: read_u64(buf, 28),
                reason_code: buf[42],
            }),
            EVT_DELTA => Ok(WireEvent::Delta {
                seq: read_u64(buf, 4),
                price: read_u64(buf, 12),
                new_total_qty: read_u64(buf, 20),
                side: u8_to_side(buf[42])?,
            }),
            other => Err(WireError::BadTag(other)),
        }
    }
}

/// Converts a decoded `WireEvent::Fill` back to an engine `Fill` helper when needed.
pub fn wire_fill_to_engine(maker_id: u64, taker_id: u64, price: u64, qty: u64) -> Fill {
    Fill {
        maker_id: OrderId(maker_id),
        taker_id: OrderId(taker_id),
        price: Price(price),
        qty,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_and_event_roundtrip_with_crc() {
        let cmd = WireCommand::Limit {
            order_id: 99,
            price: 100_005,
            qty: 25,
            side: Side::Bid,
            tif: TimeInForce::PostOnly,
            stp: StpMode::CancelResting,
            symbol_id: 7,
            owner_id: 1234,
            client_ts_ns: 987_654_321,
        };
        let bytes = cmd.encode();
        assert_eq!(bytes.len(), WIRE_FRAME_SIZE);
        assert_eq!(WireCommand::decode(&bytes, true), Ok(cmd));

        let mut corrupted = bytes;
        corrupted[15] ^= 0xFF;
        assert_eq!(
            WireCommand::decode(&corrupted, true),
            Err(WireError::BadChecksum)
        );

        let evt = WireEvent::Ack {
            seq: 12,
            id: 99,
            handle: OrderHandle { slot: 3, gen: 4 },
            client_ts_ns: 987_654_321,
        };
        assert_eq!(WireEvent::decode(&evt.encode(), true), Ok(evt));
    }
}
