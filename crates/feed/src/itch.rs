//! Zero-copy Nasdaq TotalView-ITCH 5.0 binary decoder, length-prefixed frame
//! iterator, and synthetic stream encoder for reproducible local testing.
//!
//! Strictly follows Nasdaq TotalView-ITCH 5.0 big-endian fixed layouts without
//! heap allocation on decode. Enforces `#![forbid(unsafe_code)]`.
//!
//! Supported message types:
//! - `'S'` (12 B): System Event
//! - `'R'` (39 B): Stock Directory
//! - `'A'` (36 B): Add Order (No MPID Attribution)
//! - `'F'` (40 B): Add Order (With MPID Attribution)
//! - `'E'` (31 B): Order Executed
//! - `'C'` (36 B): Order Executed With Price
//! - `'X'` (23 B): Order Cancel
//! - `'D'` (19 B): Order Delete
//! - `'U'` (35 B): Order Replace
//! - `'P'` (44 B): Trade (Non-Cross)

#![forbid(unsafe_code)]

use engine::Side;

/// Errors returned while decoding ITCH 5.0 frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ItchError {
    EmptyFrame,
    Truncated {
        msg_type: char,
        expected: usize,
        actual: usize,
    },
    InvalidSide(u8),
}

impl std::fmt::Display for ItchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyFrame => write!(f, "empty ITCH frame"),
            Self::Truncated {
                msg_type,
                expected,
                actual,
            } => write!(
                f,
                "truncated ITCH message '{msg_type}': expected {expected} bytes, got {actual}"
            ),
            Self::InvalidSide(b) => write!(f, "invalid side indicator byte: {b:#04x}"),
        }
    }
}

impl std::error::Error for ItchError {}

/// Decoded zero-copy Nasdaq TotalView-ITCH 5.0 message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ItchMessage<'a> {
    SystemEvent {
        stock_locate: u16,
        tracking_number: u16,
        timestamp_ns: u64,
        event_code: u8,
    },
    StockDirectory {
        stock_locate: u16,
        tracking_number: u16,
        timestamp_ns: u64,
        stock: &'a [u8; 8],
        market_category: u8,
    },
    AddOrder {
        stock_locate: u16,
        tracking_number: u16,
        timestamp_ns: u64,
        order_ref: u64,
        side: Side,
        shares: u32,
        stock: &'a [u8; 8],
        price: u32,
        mpid: Option<&'a [u8; 4]>,
    },
    OrderExecuted {
        stock_locate: u16,
        tracking_number: u16,
        timestamp_ns: u64,
        order_ref: u64,
        executed_shares: u32,
        match_number: u64,
    },
    OrderExecutedWithPrice {
        stock_locate: u16,
        tracking_number: u16,
        timestamp_ns: u64,
        order_ref: u64,
        executed_shares: u32,
        match_number: u64,
        printable: u8,
        execution_price: u32,
    },
    OrderCancel {
        stock_locate: u16,
        tracking_number: u16,
        timestamp_ns: u64,
        order_ref: u64,
        canceled_shares: u32,
    },
    OrderDelete {
        stock_locate: u16,
        tracking_number: u16,
        timestamp_ns: u64,
        order_ref: u64,
    },
    OrderReplace {
        stock_locate: u16,
        tracking_number: u16,
        timestamp_ns: u64,
        original_order_ref: u64,
        new_order_ref: u64,
        shares: u32,
        price: u32,
    },
    Trade {
        stock_locate: u16,
        tracking_number: u16,
        timestamp_ns: u64,
        order_ref: u64,
        side: Side,
        shares: u32,
        stock: &'a [u8; 8],
        price: u32,
        match_number: u64,
    },
    /// Valid ITCH message type not modeled by this decoder.
    Other { msg_type: u8, len: usize },
}

#[inline(always)]
fn read_u16_be(b: &[u8], off: usize) -> u16 {
    u16::from_be_bytes([b[off], b[off + 1]])
}

#[inline(always)]
fn read_u32_be(b: &[u8], off: usize) -> u32 {
    u32::from_be_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

#[inline(always)]
fn read_u48_be(b: &[u8], off: usize) -> u64 {
    u64::from_be_bytes([
        0,
        0,
        b[off],
        b[off + 1],
        b[off + 2],
        b[off + 3],
        b[off + 4],
        b[off + 5],
    ])
}

#[inline(always)]
fn read_u64_be(b: &[u8], off: usize) -> u64 {
    u64::from_be_bytes([
        b[off],
        b[off + 1],
        b[off + 2],
        b[off + 3],
        b[off + 4],
        b[off + 5],
        b[off + 6],
        b[off + 7],
    ])
}

#[inline(always)]
fn read_arr8(b: &[u8], off: usize) -> &[u8; 8] {
    b[off..off + 8].try_into().expect("slice checked")
}

#[inline(always)]
fn read_arr4(b: &[u8], off: usize) -> &[u8; 4] {
    b[off..off + 4].try_into().expect("slice checked")
}

#[inline(always)]
fn parse_side(byte: u8) -> Result<Side, ItchError> {
    match byte {
        b'B' => Ok(Side::Bid),
        b'S' => Ok(Side::Ask),
        other => Err(ItchError::InvalidSide(other)),
    }
}

#[inline(always)]
fn check_len(buf: &[u8], msg_type: char, expected: usize) -> Result<(), ItchError> {
    if buf.len() < expected {
        return Err(ItchError::Truncated {
            msg_type,
            expected,
            actual: buf.len(),
        });
    }
    Ok(())
}

/// Decodes one Nasdaq ITCH 5.0 message from a raw message slice (without the
/// 2-byte big-endian length prefix). Performs zero heap allocations.
#[inline]
pub fn decode_message(buf: &[u8]) -> Result<ItchMessage<'_>, ItchError> {
    let Some(&msg_type) = buf.first() else {
        return Err(ItchError::EmptyFrame);
    };

    match msg_type {
        b'S' => {
            check_len(buf, 'S', 12)?;
            Ok(ItchMessage::SystemEvent {
                stock_locate: read_u16_be(buf, 1),
                tracking_number: read_u16_be(buf, 3),
                timestamp_ns: read_u48_be(buf, 5),
                event_code: buf[11],
            })
        }
        b'R' => {
            check_len(buf, 'R', 39)?;
            Ok(ItchMessage::StockDirectory {
                stock_locate: read_u16_be(buf, 1),
                tracking_number: read_u16_be(buf, 3),
                timestamp_ns: read_u48_be(buf, 5),
                stock: read_arr8(buf, 11),
                market_category: buf[19],
            })
        }
        b'A' => {
            check_len(buf, 'A', 36)?;
            Ok(ItchMessage::AddOrder {
                stock_locate: read_u16_be(buf, 1),
                tracking_number: read_u16_be(buf, 3),
                timestamp_ns: read_u48_be(buf, 5),
                order_ref: read_u64_be(buf, 11),
                side: parse_side(buf[19])?,
                shares: read_u32_be(buf, 20),
                stock: read_arr8(buf, 24),
                price: read_u32_be(buf, 32),
                mpid: None,
            })
        }
        b'F' => {
            check_len(buf, 'F', 40)?;
            Ok(ItchMessage::AddOrder {
                stock_locate: read_u16_be(buf, 1),
                tracking_number: read_u16_be(buf, 3),
                timestamp_ns: read_u48_be(buf, 5),
                order_ref: read_u64_be(buf, 11),
                side: parse_side(buf[19])?,
                shares: read_u32_be(buf, 20),
                stock: read_arr8(buf, 24),
                price: read_u32_be(buf, 32),
                mpid: Some(read_arr4(buf, 36)),
            })
        }
        b'E' => {
            check_len(buf, 'E', 31)?;
            Ok(ItchMessage::OrderExecuted {
                stock_locate: read_u16_be(buf, 1),
                tracking_number: read_u16_be(buf, 3),
                timestamp_ns: read_u48_be(buf, 5),
                order_ref: read_u64_be(buf, 11),
                executed_shares: read_u32_be(buf, 19),
                match_number: read_u64_be(buf, 23),
            })
        }
        b'C' => {
            check_len(buf, 'C', 36)?;
            Ok(ItchMessage::OrderExecutedWithPrice {
                stock_locate: read_u16_be(buf, 1),
                tracking_number: read_u16_be(buf, 3),
                timestamp_ns: read_u48_be(buf, 5),
                order_ref: read_u64_be(buf, 11),
                executed_shares: read_u32_be(buf, 19),
                match_number: read_u64_be(buf, 23),
                printable: buf[31],
                execution_price: read_u32_be(buf, 32),
            })
        }
        b'X' => {
            check_len(buf, 'X', 23)?;
            Ok(ItchMessage::OrderCancel {
                stock_locate: read_u16_be(buf, 1),
                tracking_number: read_u16_be(buf, 3),
                timestamp_ns: read_u48_be(buf, 5),
                order_ref: read_u64_be(buf, 11),
                canceled_shares: read_u32_be(buf, 19),
            })
        }
        b'D' => {
            check_len(buf, 'D', 19)?;
            Ok(ItchMessage::OrderDelete {
                stock_locate: read_u16_be(buf, 1),
                tracking_number: read_u16_be(buf, 3),
                timestamp_ns: read_u48_be(buf, 5),
                order_ref: read_u64_be(buf, 11),
            })
        }
        b'U' => {
            check_len(buf, 'U', 35)?;
            Ok(ItchMessage::OrderReplace {
                stock_locate: read_u16_be(buf, 1),
                tracking_number: read_u16_be(buf, 3),
                timestamp_ns: read_u48_be(buf, 5),
                original_order_ref: read_u64_be(buf, 11),
                new_order_ref: read_u64_be(buf, 19),
                shares: read_u32_be(buf, 27),
                price: read_u32_be(buf, 31),
            })
        }
        b'P' => {
            check_len(buf, 'P', 44)?;
            Ok(ItchMessage::Trade {
                stock_locate: read_u16_be(buf, 1),
                tracking_number: read_u16_be(buf, 3),
                timestamp_ns: read_u48_be(buf, 5),
                order_ref: read_u64_be(buf, 11),
                side: parse_side(buf[19])?,
                shares: read_u32_be(buf, 20),
                stock: read_arr8(buf, 24),
                price: read_u32_be(buf, 32),
                match_number: read_u64_be(buf, 36),
            })
        }
        other => Ok(ItchMessage::Other {
            msg_type: other,
            len: buf.len(),
        }),
    }
}

/// Zero-copy iterator over length-prefixed ITCH 5.0 records (`[u16_be len][body...]`),
/// matching standard Nasdaq TotalView historical binary sample files.
pub struct ItchFrameIter<'a> {
    data: &'a [u8],
    offset: usize,
}

impl<'a> ItchFrameIter<'a> {
    #[inline]
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, offset: 0 }
    }

    #[inline]
    pub fn bytes_consumed(&self) -> usize {
        self.offset
    }
}

impl<'a> Iterator for ItchFrameIter<'a> {
    type Item = Result<ItchMessage<'a>, ItchError>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.offset >= self.data.len() {
            return None;
        }
        if self.data.len() - self.offset < 2 {
            let actual = self.data.len() - self.offset;
            self.offset = self.data.len();
            return Some(Err(ItchError::Truncated {
                msg_type: '?',
                expected: 2,
                actual,
            }));
        }
        let frame_len = read_u16_be(self.data, self.offset) as usize;
        self.offset += 2;
        if self.data.len() - self.offset < frame_len {
            let actual = self.data.len() - self.offset;
            self.offset = self.data.len();
            return Some(Err(ItchError::Truncated {
                msg_type: '?',
                expected: frame_len,
                actual,
            }));
        }
        let frame = &self.data[self.offset..self.offset + frame_len];
        self.offset += frame_len;
        Some(decode_message(frame))
    }
}

/// Encodes a length-prefixed ITCH `'A'` (Add Order) frame into `out`.
#[allow(clippy::too_many_arguments)]
pub fn encode_add_order(
    out: &mut Vec<u8>,
    stock_locate: u16,
    tracking_number: u16,
    timestamp_ns: u64,
    order_ref: u64,
    side: Side,
    shares: u32,
    stock: &[u8; 8],
    price: u32,
) {
    out.extend_from_slice(&36u16.to_be_bytes());
    out.push(b'A');
    out.extend_from_slice(&stock_locate.to_be_bytes());
    out.extend_from_slice(&tracking_number.to_be_bytes());
    out.extend_from_slice(&timestamp_ns.to_be_bytes()[2..8]);
    out.extend_from_slice(&order_ref.to_be_bytes());
    out.push(match side {
        Side::Bid => b'B',
        Side::Ask => b'S',
    });
    out.extend_from_slice(&shares.to_be_bytes());
    out.extend_from_slice(stock);
    out.extend_from_slice(&price.to_be_bytes());
}

/// Encodes a length-prefixed ITCH `'D'` (Order Delete) frame into `out`.
pub fn encode_order_delete(
    out: &mut Vec<u8>,
    stock_locate: u16,
    tracking_number: u16,
    timestamp_ns: u64,
    order_ref: u64,
) {
    out.extend_from_slice(&19u16.to_be_bytes());
    out.push(b'D');
    out.extend_from_slice(&stock_locate.to_be_bytes());
    out.extend_from_slice(&tracking_number.to_be_bytes());
    out.extend_from_slice(&timestamp_ns.to_be_bytes()[2..8]);
    out.extend_from_slice(&order_ref.to_be_bytes());
}

/// Encodes a length-prefixed ITCH `'X'` (Order Cancel) frame into `out`.
pub fn encode_order_cancel(
    out: &mut Vec<u8>,
    stock_locate: u16,
    tracking_number: u16,
    timestamp_ns: u64,
    order_ref: u64,
    canceled_shares: u32,
) {
    out.extend_from_slice(&23u16.to_be_bytes());
    out.push(b'X');
    out.extend_from_slice(&stock_locate.to_be_bytes());
    out.extend_from_slice(&tracking_number.to_be_bytes());
    out.extend_from_slice(&timestamp_ns.to_be_bytes()[2..8]);
    out.extend_from_slice(&order_ref.to_be_bytes());
    out.extend_from_slice(&canceled_shares.to_be_bytes());
}

/// Encodes a length-prefixed ITCH `'E'` (Order Executed) frame into `out`.
pub fn encode_order_executed(
    out: &mut Vec<u8>,
    stock_locate: u16,
    tracking_number: u16,
    timestamp_ns: u64,
    order_ref: u64,
    executed_shares: u32,
    match_number: u64,
) {
    out.extend_from_slice(&31u16.to_be_bytes());
    out.push(b'E');
    out.extend_from_slice(&stock_locate.to_be_bytes());
    out.extend_from_slice(&tracking_number.to_be_bytes());
    out.extend_from_slice(&timestamp_ns.to_be_bytes()[2..8]);
    out.extend_from_slice(&order_ref.to_be_bytes());
    out.extend_from_slice(&executed_shares.to_be_bytes());
    out.extend_from_slice(&match_number.to_be_bytes());
}

/// Encodes a length-prefixed ITCH `'U'` (Order Replace) frame into `out`.
#[allow(clippy::too_many_arguments)]
pub fn encode_order_replace(
    out: &mut Vec<u8>,
    stock_locate: u16,
    tracking_number: u16,
    timestamp_ns: u64,
    original_order_ref: u64,
    new_order_ref: u64,
    shares: u32,
    price: u32,
) {
    out.extend_from_slice(&35u16.to_be_bytes());
    out.push(b'U');
    out.extend_from_slice(&stock_locate.to_be_bytes());
    out.extend_from_slice(&tracking_number.to_be_bytes());
    out.extend_from_slice(&timestamp_ns.to_be_bytes()[2..8]);
    out.extend_from_slice(&original_order_ref.to_be_bytes());
    out.extend_from_slice(&new_order_ref.to_be_bytes());
    out.extend_from_slice(&shares.to_be_bytes());
    out.extend_from_slice(&price.to_be_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_itch_frames() {
        let mut buf = Vec::new();
        encode_add_order(
            &mut buf,
            42,
            7,
            1_234_567,
            1001,
            Side::Bid,
            250,
            b"AAPL    ",
            1_900_000,
        );
        encode_order_executed(&mut buf, 42, 8, 1_234_568, 1001, 50, 999);
        encode_order_cancel(&mut buf, 42, 9, 1_234_569, 1001, 100);
        encode_order_replace(&mut buf, 42, 10, 1_234_570, 1001, 1002, 150, 1_900_500);
        encode_order_delete(&mut buf, 42, 11, 1_234_571, 1002);

        let msgs: Vec<_> = ItchFrameIter::new(&buf).map(|r| r.unwrap()).collect();
        assert_eq!(msgs.len(), 5);
        assert_eq!(
            msgs[0],
            ItchMessage::AddOrder {
                stock_locate: 42,
                tracking_number: 7,
                timestamp_ns: 1_234_567,
                order_ref: 1001,
                side: Side::Bid,
                shares: 250,
                stock: b"AAPL    ",
                price: 1_900_000,
                mpid: None,
            }
        );
        assert!(matches!(
            msgs[1],
            ItchMessage::OrderExecuted {
                order_ref: 1001,
                executed_shares: 50,
                match_number: 999,
                ..
            }
        ));
        assert!(matches!(
            msgs[2],
            ItchMessage::OrderCancel {
                order_ref: 1001,
                canceled_shares: 100,
                ..
            }
        ));
        assert!(matches!(
            msgs[3],
            ItchMessage::OrderReplace {
                original_order_ref: 1001,
                new_order_ref: 1002,
                shares: 150,
                price: 1_900_500,
                ..
            }
        ));
        assert!(matches!(
            msgs[4],
            ItchMessage::OrderDelete {
                order_ref: 1002,
                ..
            }
        ));
    }

    #[test]
    fn rejects_truncated_and_invalid_side() {
        assert!(matches!(decode_message(&[]), Err(ItchError::EmptyFrame)));
        assert!(matches!(
            decode_message(&[b'A', 0, 1]),
            Err(ItchError::Truncated {
                msg_type: 'A',
                expected: 36,
                actual: 3
            })
        ));
        let mut bad = [0u8; 36];
        bad[0] = b'A';
        bad[19] = b'Z';
        assert!(matches!(
            decode_message(&bad),
            Err(ItchError::InvalidSide(b'Z'))
        ));
    }
}
