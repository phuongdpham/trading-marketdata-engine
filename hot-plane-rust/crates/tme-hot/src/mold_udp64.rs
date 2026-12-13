//! Zero-copy MoldUDP64 + ITCH + NAK/TCP Snapshot wire codecs matching Java `MoldUdp64Codec` & `SnapshotProtocol`.

pub const HEADER_LEN: usize = 20;
pub const SESSION_LEN: usize = 10;
pub const DEFAULT_SESSION: &[u8; SESSION_LEN] = b"TMESESS001";

pub const ITCH_BODY_LEN: usize = 38;
pub const ITCH_FRAME_LEN: usize = 2 + ITCH_BODY_LEN;

pub const NAK_MAGIC: u32 = 0x4E41_4B31; // "NAK1"
pub const NAK_PACKET_LEN: usize = 16;

pub const SNAPSHOT_REQ_MAGIC: u32 = 0x534E_4150; // "SNAP"
pub const SNAPSHOT_REQ_LEN: usize = 8;

pub const SNAPSHOT_RESP_MAGIC: u32 = 0x534E_5231; // "SNR1"
pub const SNAPSHOT_HEADER_LEN: usize = 16;
pub const SNAPSHOT_ORDER_LEN: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ItchMsgType {
    Add = b'A',
    Modify = b'M',
    Cancel = b'X',
    Execute = b'E',
}

impl ItchMsgType {
    #[inline]
    #[must_use]
    pub const fn from_byte(b: u8) -> Option<Self> {
        match b {
            b'A' => Some(Self::Add),
            b'M' => Some(Self::Modify),
            b'X' => Some(Self::Cancel),
            b'E' => Some(Self::Execute),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ItchEvent {
    pub msg_type: u8,
    pub side: u8,
    pub symbol_id: u32,
    pub order_id: u64,
    pub price_ticks: i64,
    pub qty: i64,
    pub exchange_ts_ns: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SnapshotOrder {
    pub order_id: u64,
    pub symbol_id: u32,
    pub side: u8,
    pub price_ticks: i64,
    pub qty: i64,
}

#[inline]
#[must_use]
pub fn parse_header(buf: &[u8]) -> Option<(u64, u16)> {
    if buf.len() < HEADER_LEN {
        return None;
    }
    let first_seq = u64::from_be_bytes(buf[10..18].try_into().ok()?);
    let msg_count = u16::from_be_bytes(buf[18..20].try_into().ok()?);
    Some((first_seq, msg_count))
}

#[inline]
pub fn write_header(buf: &mut [u8], first_seq: u64, msg_count: u16) {
    buf[..SESSION_LEN].copy_from_slice(DEFAULT_SESSION);
    buf[10..18].copy_from_slice(&first_seq.to_be_bytes());
    buf[18..20].copy_from_slice(&msg_count.to_be_bytes());
}

#[inline]
#[must_use]
pub fn parse_itch_frame(frame: &[u8]) -> Option<ItchEvent> {
    if frame.len() < ITCH_FRAME_LEN {
        return None;
    }
    let body_len = u16::from_be_bytes(frame[0..2].try_into().ok()?) as usize;
    if body_len < ITCH_BODY_LEN || frame.len() < 2 + body_len {
        return None;
    }
    let body = &frame[2..2 + ITCH_BODY_LEN];
    Some(ItchEvent {
        msg_type: body[0],
        symbol_id: u32::from_le_bytes(body[1..5].try_into().ok()?),
        side: body[5],
        order_id: u64::from_le_bytes(body[6..14].try_into().ok()?),
        price_ticks: i64::from_le_bytes(body[14..22].try_into().ok()?),
        qty: i64::from_le_bytes(body[22..30].try_into().ok()?),
        exchange_ts_ns: i64::from_le_bytes(body[30..38].try_into().ok()?),
    })
}

#[inline]
pub fn write_itch_frame(buf: &mut [u8], ev: ItchEvent) -> usize {
    buf[0..2].copy_from_slice(&(ITCH_BODY_LEN as u16).to_be_bytes());
    let body = &mut buf[2..ITCH_FRAME_LEN];
    body[0] = ev.msg_type;
    body[1..5].copy_from_slice(&ev.symbol_id.to_le_bytes());
    body[5] = ev.side;
    body[6..14].copy_from_slice(&ev.order_id.to_le_bytes());
    body[14..22].copy_from_slice(&ev.price_ticks.to_le_bytes());
    body[22..30].copy_from_slice(&ev.qty.to_le_bytes());
    body[30..38].copy_from_slice(&ev.exchange_ts_ns.to_le_bytes());
    ITCH_FRAME_LEN
}

#[inline]
#[must_use]
pub fn encode_nak_request(from_seq: u64, count: u32) -> [u8; NAK_PACKET_LEN] {
    let mut buf = [0u8; NAK_PACKET_LEN];
    buf[0..4].copy_from_slice(&NAK_MAGIC.to_be_bytes());
    buf[4..12].copy_from_slice(&from_seq.to_be_bytes());
    buf[12..16].copy_from_slice(&count.to_be_bytes());
    buf
}

#[inline]
#[must_use]
pub fn parse_nak_request(buf: &[u8]) -> Option<(u64, u32)> {
    if buf.len() < NAK_PACKET_LEN {
        return None;
    }
    let magic = u32::from_be_bytes(buf[0..4].try_into().ok()?);
    if magic != NAK_MAGIC {
        return None;
    }
    let from_seq = u64::from_be_bytes(buf[4..12].try_into().ok()?);
    let count = u32::from_be_bytes(buf[12..16].try_into().ok()?);
    Some((from_seq, count))
}

#[inline]
#[must_use]
pub fn encode_snapshot_request() -> [u8; SNAPSHOT_REQ_LEN] {
    let mut buf = [0u8; SNAPSHOT_REQ_LEN];
    buf[0..4].copy_from_slice(&SNAPSHOT_REQ_MAGIC.to_be_bytes());
    buf[4..8].copy_from_slice(&1u32.to_be_bytes());
    buf
}

#[inline]
#[must_use]
pub fn parse_snapshot_header(buf: &[u8]) -> Option<(u64, u32)> {
    if buf.len() < SNAPSHOT_HEADER_LEN {
        return None;
    }
    let magic = u32::from_be_bytes(buf[0..4].try_into().ok()?);
    if magic != SNAPSHOT_RESP_MAGIC {
        return None;
    }
    let as_of_seq = u64::from_be_bytes(buf[4..12].try_into().ok()?);
    let order_count = u32::from_be_bytes(buf[12..16].try_into().ok()?);
    Some((as_of_seq, order_count))
}

#[inline]
pub fn write_snapshot_header(buf: &mut [u8], as_of_seq: u64, order_count: u32) {
    buf[0..4].copy_from_slice(&SNAPSHOT_RESP_MAGIC.to_be_bytes());
    buf[4..12].copy_from_slice(&as_of_seq.to_be_bytes());
    buf[12..16].copy_from_slice(&order_count.to_be_bytes());
}

#[inline]
#[must_use]
pub fn parse_snapshot_order(buf: &[u8]) -> Option<SnapshotOrder> {
    if buf.len() < SNAPSHOT_ORDER_LEN {
        return None;
    }
    Some(SnapshotOrder {
        order_id: u64::from_le_bytes(buf[0..8].try_into().ok()?),
        symbol_id: u32::from_le_bytes(buf[8..12].try_into().ok()?),
        side: buf[12],
        price_ticks: i64::from_le_bytes(buf[16..24].try_into().ok()?),
        qty: i64::from_le_bytes(buf[24..32].try_into().ok()?),
    })
}

#[inline]
pub fn write_snapshot_order(buf: &mut [u8], order: SnapshotOrder) {
    buf[0..8].copy_from_slice(&order.order_id.to_le_bytes());
    buf[8..12].copy_from_slice(&order.symbol_id.to_le_bytes());
    buf[12] = order.side;
    buf[13..16].fill(0);
    buf[16..24].copy_from_slice(&order.price_ticks.to_le_bytes());
    buf[24..32].copy_from_slice(&order.qty.to_le_bytes());
}
