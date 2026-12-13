//! MoldUDP64 ingress + type-safe gap-recovery FSM (unicast NAK + buffer-live-before-snapshot)
//! and zero-copy Aeron SBE publisher (`try_claim_owned`).

use std::hint::spin_loop;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::time::Instant;

use com_tme_sbe::add_order_codec::{self, AddOrderEncoder};
use com_tme_sbe::cancel_order_codec::{self, CancelOrderEncoder};
use com_tme_sbe::execute_order_codec::{self, ExecuteOrderEncoder};
use com_tme_sbe::message_header_codec;
use com_tme_sbe::modify_order_codec::{self, ModifyOrderEncoder};
use com_tme_sbe::side::Side;
use com_tme_sbe::WriteBuf;
use rusteron_client::{AeronExclusivePublication, AeronOfferError};

use crate::mold_udp64::{
    self, ITCH_FRAME_LEN, ItchEvent, ItchMsgType, SNAPSHOT_HEADER_LEN, SNAPSHOT_ORDER_LEN,
};
use crate::reorder_buffer::ReorderBuffer;

pub const SMALL_GAP_THRESHOLD: u64 = 100;
const NAK_GRACE_NS: u64 = 2_000_000;
const NAK_RETRY_NS: u64 = 15_000_000;
const SNAPSHOT_LIVE_BUFFER_CAP: usize = 8_192;

pub const ADD_FRAME_LEN: usize =
    message_header_codec::ENCODED_LENGTH + add_order_codec::SBE_BLOCK_LENGTH as usize;
pub const MODIFY_FRAME_LEN: usize =
    message_header_codec::ENCODED_LENGTH + modify_order_codec::SBE_BLOCK_LENGTH as usize;
pub const CANCEL_FRAME_LEN: usize =
    message_header_codec::ENCODED_LENGTH + cancel_order_codec::SBE_BLOCK_LENGTH as usize;
pub const EXECUTE_FRAME_LEN: usize =
    message_header_codec::ENCODED_LENGTH + execute_order_codec::SBE_BLOCK_LENGTH as usize;

/// Downstream L3 event sink (implemented by `AeronL3Sink` in production and mock sinks in tests).
pub trait L3Sink {
    fn publish(&mut self, seq: u64, ingest_ts_ns: i64, ev: ItchEvent);
}

#[derive(Default)]
pub struct AeronPublishStats {
    pub published: u64,
    pub backpressure: u64,
    pub admin_action: u64,
}

/// Zero-copy Aeron SBE publisher writing directly into `/dev/shm` term buffers via `try_claim_owned`.
pub struct AeronL3Sink<'a> {
    ipc_pub: Option<&'a AeronExclusivePublication>,
    mdc_pub: Option<&'a AeronExclusivePublication>,
    pub stats: AeronPublishStats,
}

impl<'a> AeronL3Sink<'a> {
    #[must_use]
    pub const fn new(
        ipc_pub: Option<&'a AeronExclusivePublication>,
        mdc_pub: Option<&'a AeronExclusivePublication>,
    ) -> Self {
        Self {
            ipc_pub,
            mdc_pub,
            stats: AeronPublishStats {
                published: 0,
                backpressure: 0,
                admin_action: 0,
            },
        }
    }

    #[inline]
    fn claim_and_encode(
        pub_handle: &AeronExclusivePublication,
        seq: u64,
        ingest_ts_ns: i64,
        ev: ItchEvent,
        stats: &mut AeronPublishStats,
    ) {
        let Some(msg_type) = ItchMsgType::from_byte(ev.msg_type) else {
            return;
        };
        let frame_len = match msg_type {
            ItchMsgType::Add => ADD_FRAME_LEN,
            ItchMsgType::Modify => MODIFY_FRAME_LEN,
            ItchMsgType::Cancel => CANCEL_FRAME_LEN,
            ItchMsgType::Execute => EXECUTE_FRAME_LEN,
        };

        loop {
            match pub_handle.try_claim_owned(frame_len) {
                Ok(mut claim) => {
                    encode_itch_sbe(claim.data(), msg_type, seq, ingest_ts_ns, ev);
                    let _ = claim.commit();
                    stats.published += 1;
                    return;
                }
                Err(AeronOfferError::AdminAction) => {
                    stats.admin_action += 1;
                    spin_loop();
                }
                Err(AeronOfferError::BackPressured) => {
                    stats.backpressure += 1;
                    spin_loop();
                }
                Err(AeronOfferError::NotConnected) => {
                    spin_loop();
                }
                Err(_) => return,
            }
        }
    }
}

impl L3Sink for AeronL3Sink<'_> {
    #[inline]
    fn publish(&mut self, seq: u64, ingest_ts_ns: i64, ev: ItchEvent) {
        if let Some(ipc) = self.ipc_pub {
            Self::claim_and_encode(ipc, seq, ingest_ts_ns, ev, &mut self.stats);
        }
        if let Some(mdc) = self.mdc_pub {
            Self::claim_and_encode(mdc, seq, ingest_ts_ns, ev, &mut self.stats);
        }
    }
}

#[inline]
pub fn encode_itch_sbe(
    dst: &mut [u8],
    msg_type: ItchMsgType,
    seq: u64,
    ingest_ts_ns: i64,
    ev: ItchEvent,
) {
    let hdr_len = message_header_codec::ENCODED_LENGTH;
    match msg_type {
        ItchMsgType::Add => {
            let mut enc = AddOrderEncoder::default().wrap(WriteBuf::new(dst), hdr_len);
            let mut hdr = enc.header(0);
            enc = hdr.parent().expect("SBE header parent");
            enc.seq_num(seq)
                .ingest_ts_ns(ingest_ts_ns)
                .exchange_ts_ns(ev.exchange_ts_ns)
                .order_id(ev.order_id)
                .price_ticks(ev.price_ticks)
                .qty(ev.qty)
                .symbol_id(ev.symbol_id)
                .side(if ev.side == 0 { Side::BID } else { Side::ASK });
        }
        ItchMsgType::Modify => {
            let mut enc = ModifyOrderEncoder::default().wrap(WriteBuf::new(dst), hdr_len);
            let mut hdr = enc.header(0);
            enc = hdr.parent().expect("SBE header parent");
            enc.seq_num(seq)
                .ingest_ts_ns(ingest_ts_ns)
                .exchange_ts_ns(ev.exchange_ts_ns)
                .order_id(ev.order_id)
                .new_price_ticks(ev.price_ticks)
                .new_qty(ev.qty)
                .symbol_id(ev.symbol_id);
        }
        ItchMsgType::Cancel => {
            let mut enc = CancelOrderEncoder::default().wrap(WriteBuf::new(dst), hdr_len);
            let mut hdr = enc.header(0);
            enc = hdr.parent().expect("SBE header parent");
            enc.seq_num(seq)
                .ingest_ts_ns(ingest_ts_ns)
                .exchange_ts_ns(ev.exchange_ts_ns)
                .order_id(ev.order_id)
                .cancel_qty(ev.qty)
                .symbol_id(ev.symbol_id);
        }
        ItchMsgType::Execute => {
            let mut enc = ExecuteOrderEncoder::default().wrap(WriteBuf::new(dst), hdr_len);
            let mut hdr = enc.header(0);
            enc = hdr.parent().expect("SBE header parent");
            enc.seq_num(seq)
                .ingest_ts_ns(ingest_ts_ns)
                .exchange_ts_ns(ev.exchange_ts_ns)
                .order_id(ev.order_id)
                .exec_price_ticks(ev.price_ticks)
                .exec_qty(ev.qty)
                .match_id(seq)
                .symbol_id(ev.symbol_id);
        }
    }
}

enum RecoveryState {
    Live,
    SnapshotReadingHeader {
        stream: TcpStream,
        buf: [u8; SNAPSHOT_HEADER_LEN],
        filled: usize,
    },
    SnapshotReadingOrders {
        stream: TcpStream,
        as_of_seq: u64,
        remaining_orders: u32,
        buf: [u8; SNAPSHOT_ORDER_LEN],
        filled: usize,
    },
}

#[derive(Default, Debug, Clone, Copy)]
pub struct FeedMetrics {
    pub processed_events: u64,
    pub naks_sent: u64,
    pub snapshots_completed: u64,
    pub duplicate_or_stale: u64,
}

pub struct FeedHandler<S: L3Sink> {
    feed_sock: UdpSocket,
    nak_sock: Option<UdpSocket>,
    snapshot_addr: Option<SocketAddr>,
    sink: S,
    reorder: ReorderBuffer,
    live_buf: Vec<(u64, ItchEvent)>,
    epoch: Instant,

    expected_seq: u64,
    highest_seen_seq: u64,
    gap_detected_ns: Option<u64>,
    last_nak_sent_ns: u64,
    state: RecoveryState,
    metrics: FeedMetrics,
}

impl<S: L3Sink> FeedHandler<S> {
    pub fn new(
        bind_addr: SocketAddr,
        nak_server: Option<SocketAddr>,
        snapshot_addr: Option<SocketAddr>,
        sink: S,
    ) -> io::Result<Self> {
        let feed_sock = UdpSocket::bind(bind_addr)?;
        feed_sock.set_nonblocking(true)?;

        let nak_sock = if let Some(addr) = nak_server {
            let sock = UdpSocket::bind("127.0.0.1:0")?;
            sock.set_nonblocking(true)?;
            sock.connect(addr)?;
            Some(sock)
        } else {
            None
        };

        Ok(Self {
            feed_sock,
            nak_sock,
            snapshot_addr,
            sink,
            reorder: ReorderBuffer::default(),
            live_buf: Vec::with_capacity(SNAPSHOT_LIVE_BUFFER_CAP),
            epoch: Instant::now(),
            expected_seq: 1,
            highest_seen_seq: 0,
            gap_detected_ns: None,
            last_nak_sent_ns: 0,
            state: RecoveryState::Live,
            metrics: FeedMetrics::default(),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.feed_sock.local_addr()
    }

    pub fn connect_sender(&self, sender: SocketAddr) -> io::Result<()> {
        self.feed_sock.connect(sender)
    }

    #[must_use]
    pub const fn metrics(&self) -> FeedMetrics {
        self.metrics
    }

    #[must_use]
    pub const fn expected_seq(&self) -> u64 {
        self.expected_seq
    }

    #[must_use]
    pub const fn sink(&self) -> &S {
        &self.sink
    }

    #[inline]
    fn now_ns(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    /// Single non-blocking duty cycle: drain live UDP + NAK UDP + advance snapshot FSM.
    pub fn do_work(&mut self) -> usize {
        let mut work = 0;

        // 1. Drain live MoldUDP64 feed packets (even during snapshot recovery: buffer-live-before-snapshot).
        let mut pkt_buf = [0u8; 2048];
        for _ in 0..32 {
            match self.feed_sock.recv(&mut pkt_buf) {
                Ok(n) if n >= mold_udp64::HEADER_LEN => {
                    work += 1;
                    self.handle_packet(&pkt_buf[..n]);
                }
                Ok(_) => break,
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }

        // 2. Drain unicast NAK retransmits.
        if self.nak_sock.is_some() {
            for _ in 0..32 {
                let recv_res = self.nak_sock.as_ref().unwrap().recv(&mut pkt_buf);
                match recv_res {
                    Ok(n) if n >= mold_udp64::HEADER_LEN => {
                        work += 1;
                        self.handle_packet(&pkt_buf[..n]);
                    }
                    Ok(_) => break,
                    Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(_) => break,
                }
            }
        }

        // 3. Advance non-blocking recovery state machine.
        if !matches!(self.state, RecoveryState::Live) {
            work += self.advance_snapshot();
        } else if let Some(gap_since) = self.gap_detected_ns {
            let now = self.now_ns();
            if now.saturating_sub(gap_since) >= NAK_GRACE_NS
                && now.saturating_sub(self.last_nak_sent_ns) >= NAK_RETRY_NS
            {
                let mut missing = 0u32;
                while missing < SMALL_GAP_THRESHOLD as u32
                    && self.expected_seq + u64::from(missing) <= self.highest_seen_seq
                    && !self.reorder.contains(self.expected_seq + u64::from(missing))
                {
                    missing += 1;
                }
                if missing > 0 && self.send_nak(self.expected_seq, missing) {
                    self.last_nak_sent_ns = now;
                    work += 1;
                }
            }
        }

        work
    }

    fn handle_packet(&mut self, pkt: &[u8]) {
        let Some((first_seq, msg_count)) = mold_udp64::parse_header(pkt) else {
            return;
        };
        let mut offset = mold_udp64::HEADER_LEN;
        for i in 0..msg_count {
            if offset + ITCH_FRAME_LEN > pkt.len() {
                break;
            }
            let Some(ev) = mold_udp64::parse_itch_frame(&pkt[offset..]) else {
                break;
            };
            offset += ITCH_FRAME_LEN;
            self.on_event(first_seq + u64::from(i), ev);
        }
    }

    fn on_event(&mut self, seq: u64, ev: ItchEvent) {
        if !matches!(self.state, RecoveryState::Live) {
            // Buffer live events first so none are lost while TCP snapshot streams in.
            if self.live_buf.len() < SNAPSHOT_LIVE_BUFFER_CAP {
                self.live_buf.push((seq, ev));
            }
            return;
        }

        if seq < self.expected_seq {
            self.metrics.duplicate_or_stale += 1;
            return;
        }

        if seq == self.expected_seq {
            let now_u64 = self.now_ns();
            let now = now_u64 as i64;
            self.sink.publish(seq, now, ev);
            self.metrics.processed_events += 1;
            self.expected_seq += 1;
            self.drain_reorder(now);
            self.last_nak_sent_ns = 0;
            if self.reorder.is_empty() && self.expected_seq > self.highest_seen_seq {
                self.gap_detected_ns = None;
            } else if self.gap_detected_ns.is_some() {
                // Fresh grace window for any subsequent distinct gap.
                self.gap_detected_ns = Some(now_u64);
            }
            return;
        }

        // Gap detected: seq > expected_seq
        let gap = seq - self.expected_seq;
        if gap > SMALL_GAP_THRESHOLD && self.snapshot_addr.is_some() {
            self.begin_snapshot_recovery(seq, ev);
            return;
        }

        if seq > self.highest_seen_seq {
            self.highest_seen_seq = seq;
        }
        if self.gap_detected_ns.is_none() {
            self.gap_detected_ns = Some(self.now_ns());
        }
        let _ = self.reorder.store(seq, ev);
    }

    fn drain_reorder(&mut self, ingest_ts_ns: i64) {
        while let Some(ev) = self.reorder.take(self.expected_seq) {
            self.sink.publish(self.expected_seq, ingest_ts_ns, ev);
            self.metrics.processed_events += 1;
            self.expected_seq += 1;
        }
    }

    fn send_nak(&mut self, from_seq: u64, count: u32) -> bool {
        let Some(ref sock) = self.nak_sock else {
            return false;
        };
        let pkt = mold_udp64::encode_nak_request(from_seq, count);
        if sock.send(&pkt).is_ok() {
            self.metrics.naks_sent += 1;
            return true;
        }
        false
    }

    fn begin_snapshot_recovery(&mut self, trigger_seq: u64, trigger_ev: ItchEvent) {
        let Some(addr) = self.snapshot_addr else {
            return;
        };
        self.reorder.clear();
        self.live_buf.clear();
        self.live_buf.push((trigger_seq, trigger_ev));
        self.gap_detected_ns = None;

        if let Ok(mut stream) = TcpStream::connect(addr) {
            let _ = stream.set_nodelay(true);
            let req = mold_udp64::encode_snapshot_request();
            if stream.write_all(&req).is_ok() && stream.set_nonblocking(true).is_ok() {
                self.state = RecoveryState::SnapshotReadingHeader {
                    stream,
                    buf: [0u8; SNAPSHOT_HEADER_LEN],
                    filled: 0,
                };
            }
        }
    }

    fn advance_snapshot(&mut self) -> usize {
        let mut work = 0;
        let state = std::mem::replace(&mut self.state, RecoveryState::Live);
        match state {
            RecoveryState::Live => {}
            RecoveryState::SnapshotReadingHeader {
                mut stream,
                mut buf,
                mut filled,
            } => {
                match stream.read(&mut buf[filled..]) {
                    Ok(0) => {
                        self.state = RecoveryState::Live;
                    }
                    Ok(n) => {
                        filled += n;
                        work += 1;
                        if filled == SNAPSHOT_HEADER_LEN {
                            if let Some((as_of_seq, order_count)) =
                                mold_udp64::parse_snapshot_header(&buf)
                            {
                                // Emit CancelOrder(orderId=0, cancelQty=0) BOOK_RESET sentinel.
                                let now = self.now_ns() as i64;
                                self.sink.publish(
                                    as_of_seq,
                                    now,
                                    ItchEvent {
                                        msg_type: ItchMsgType::Cancel as u8,
                                        side: 0,
                                        symbol_id: 0,
                                        order_id: 0,
                                        price_ticks: 0,
                                        qty: 0,
                                        exchange_ts_ns: now,
                                    },
                                );
                                if order_count == 0 {
                                    self.finish_snapshot(as_of_seq);
                                } else {
                                    self.state = RecoveryState::SnapshotReadingOrders {
                                        stream,
                                        as_of_seq,
                                        remaining_orders: order_count,
                                        buf: [0u8; SNAPSHOT_ORDER_LEN],
                                        filled: 0,
                                    };
                                }
                            }
                        } else {
                            self.state = RecoveryState::SnapshotReadingHeader {
                                stream,
                                buf,
                                filled,
                            };
                        }
                    }
                    Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                        self.state = RecoveryState::SnapshotReadingHeader {
                            stream,
                            buf,
                            filled,
                        };
                    }
                    Err(_) => {
                        self.state = RecoveryState::Live;
                    }
                }
            }
            RecoveryState::SnapshotReadingOrders {
                mut stream,
                as_of_seq,
                mut remaining_orders,
                mut buf,
                mut filled,
            } => {
                let mut done = false;
                let mut broken = false;
                for _ in 0..64 {
                    match stream.read(&mut buf[filled..]) {
                        Ok(0) => {
                            broken = true;
                            break;
                        }
                        Ok(n) => {
                            filled += n;
                            work += 1;
                            if filled == SNAPSHOT_ORDER_LEN {
                                if let Some(ord) = mold_udp64::parse_snapshot_order(&buf) {
                                    let now = self.now_ns() as i64;
                                    self.sink.publish(
                                        as_of_seq,
                                        now,
                                        ItchEvent {
                                            msg_type: ItchMsgType::Add as u8,
                                            side: ord.side,
                                            symbol_id: ord.symbol_id,
                                            order_id: ord.order_id,
                                            price_ticks: ord.price_ticks,
                                            qty: ord.qty,
                                            exchange_ts_ns: now,
                                        },
                                    );
                                }
                                filled = 0;
                                remaining_orders -= 1;
                                if remaining_orders == 0 {
                                    done = true;
                                    break;
                                }
                            }
                        }
                        Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(_) => {
                            broken = true;
                            break;
                        }
                    }
                }
                if done {
                    self.finish_snapshot(as_of_seq);
                } else if !broken {
                    self.state = RecoveryState::SnapshotReadingOrders {
                        stream,
                        as_of_seq,
                        remaining_orders,
                        buf,
                        filled,
                    };
                }
            }
        }
        work
    }

    fn finish_snapshot(&mut self, as_of_seq: u64) {
        self.expected_seq = as_of_seq + 1;
        self.highest_seen_seq = as_of_seq;
        self.metrics.snapshots_completed += 1;
        self.state = RecoveryState::Live;

        // Sort buffered live events by sequence, discard <= as_of_seq, and replay > as_of_seq monotonically.
        self.live_buf.sort_unstable_by_key(|&(seq, _)| seq);
        let now = self.now_ns() as i64;
        for i in 0..self.live_buf.len() {
            let (seq, ev) = self.live_buf[i];
            if seq <= as_of_seq {
                continue;
            }
            if seq == self.expected_seq {
                self.sink.publish(seq, now, ev);
                self.metrics.processed_events += 1;
                self.expected_seq += 1;
                self.drain_reorder(now);
            } else if seq > self.expected_seq {
                if seq > self.highest_seen_seq {
                    self.highest_seen_seq = seq;
                }
                if self.gap_detected_ns.is_none() {
                    self.gap_detected_ns = Some(self.now_ns());
                }
                let _ = self.reorder.store(seq, ev);
            }
        }
        self.live_buf.clear();
    }
}
