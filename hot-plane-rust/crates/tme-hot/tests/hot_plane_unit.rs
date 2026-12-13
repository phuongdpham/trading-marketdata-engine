use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use com_tme_sbe::book_update_l2_codec::BookUpdateL2Decoder;
use com_tme_sbe::message_header_codec::MessageHeaderDecoder;
use com_tme_sbe::top_of_book_l1_codec::TopOfBookL1Decoder;
use com_tme_sbe::ReadBuf;
use tme_hot::book_builder::BookBuilder;
use tme_hot::feed_handler::{FeedHandler, L3Sink, encode_itch_sbe};
use tme_hot::mold_udp64::{
    self, HEADER_LEN, ITCH_FRAME_LEN, ItchEvent, ItchMsgType, SNAPSHOT_HEADER_LEN,
    SNAPSHOT_ORDER_LEN, SNAPSHOT_REQ_LEN, SnapshotOrder,
};
use tme_hot::order_slab::{NULL_SLOT, OrderSlab};
use tme_hot::symbol_book::SymbolBook;

struct VecSink {
    events: Vec<(u64, ItchEvent)>,
}

impl VecSink {
    fn new() -> Self {
        Self { events: Vec::new() }
    }
}

impl L3Sink for VecSink {
    fn publish(&mut self, seq: u64, _ingest_ts_ns: i64, ev: ItchEvent) {
        self.events.push((seq, ev));
    }
}

fn make_add(seq: u64) -> ItchEvent {
    ItchEvent {
        msg_type: ItchMsgType::Add as u8,
        side: (seq & 1) as u8,
        symbol_id: (seq & 3) as u32,
        order_id: 10_000 + seq,
        price_ticks: 1_000_000 + ((seq % 20) as i64 * 100),
        qty: 100,
        exchange_ts_ns: (seq as i64) * 1_000_000,
    }
}

fn encode_single_pkt(seq: u64, ev: ItchEvent) -> [u8; HEADER_LEN + ITCH_FRAME_LEN] {
    let mut pkt = [0u8; HEADER_LEN + ITCH_FRAME_LEN];
    mold_udp64::write_header(&mut pkt, seq, 1);
    mold_udp64::write_itch_frame(&mut pkt[HEADER_LEN..], ev);
    pkt
}

#[test]
fn order_slab_handles_churn_and_backward_shift_deletions() {
    let mut slab = OrderSlab::new(64);
    for i in 1..=64u64 {
        let slot = slab.add(i, (i % 4) as u32, (i & 1) as u8, 100_000 + i as i64, 50);
        assert!(slot.is_some());
    }
    assert_eq!(slab.active_count(), 64);
    assert!(slab.add(999, 0, 0, 100, 10).is_none(), "slab full");

    // Remove every even order and verify all odd orders remain findable after backward-shift delete.
    for i in (2..=64u64).step_by(2) {
        let slot = slab.find_slot(i);
        assert_ne!(slot, NULL_SLOT);
        slab.remove_slot(slot);
        assert_eq!(slab.find_slot(i), NULL_SLOT);
    }
    assert_eq!(slab.active_count(), 32);
    for i in (1..=63u64).step_by(2) {
        let slot = slab.find_slot(i);
        assert_ne!(slot, NULL_SLOT, "odd order {i} vanished after delete");
        assert_eq!(slab.slot(slot).order_id, i);
    }

    // Reuse freed slots cleanly.
    for i in 101..=132u64 {
        assert!(slab.add(i, 1, 0, 200_000, 75).is_some());
    }
    assert_eq!(slab.active_count(), 64);
    slab.clear();
    assert_eq!(slab.active_count(), 0);
}

#[test]
fn symbol_book_aggregates_l3_to_l2_and_rolls_5m_volume() {
    let mut book = SymbolBook::new(7);
    book.add_order(0, 100_000, 200);
    book.add_order(0, 100_100, 150);
    book.add_order(0, 100_100, 50);
    book.add_order(1, 100_200, 300);
    book.add_order(1, 100_300, 400);

    assert_eq!((book.best_bid_ticks(), book.best_bid_qty()), (100_100, 200));
    assert_eq!((book.best_ask_ticks(), book.best_ask_qty()), (100_200, 300));

    // Rolling 5m volume window expires old 1s buckets after 300s.
    book.record_trade(100_100, 120, 1_000_000_000);
    book.record_trade(100_200, 80, 100_000_000_000);
    assert_eq!(book.rolling_vol_5m(), 200);
    book.record_trade(100_200, 50, 302_000_000_000);
    assert_eq!(book.rolling_vol_5m(), 130);

    // Verify SBE L1 & L2 direct encode/decode round-trip.
    let mut l1_buf = vec![0u8; SymbolBook::l1_frame_len()];
    book.encode_l1(&mut l1_buf, 42, 4096, 111, 222);
    let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(&l1_buf), 0);
    let l1 = TopOfBookL1Decoder::default().header(hdr, 0);
    assert_eq!(l1.book_seq_num(), 42);
    assert_eq!(l1.best_bid_ticks(), 100_100);
    assert_eq!(l1.best_bid_qty(), 200);
    assert_eq!(l1.best_ask_ticks(), 100_200);
    assert_eq!(l1.rolling_vol_5m(), 130);

    let mut l2_buf = vec![0u8; book.l2_frame_len()];
    book.encode_l2(&mut l2_buf, 43, 8192, 111, 222, 1);
    let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(&l2_buf), 0);
    let l2 = BookUpdateL2Decoder::default().header(hdr, 0);
    assert_eq!(l2.book_seq_num(), 43);
    let mut bids = l2.bids_decoder();
    assert_eq!(bids.count(), 2);
    assert_eq!(bids.advance().unwrap(), Some(0));
    assert_eq!((bids.price_ticks(), bids.qty(), bids.order_count()), (100_100, 200, 2));
}

#[test]
fn feed_handler_recovers_small_gap_and_reorders_via_unicast_nak() {
    let nak_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    nak_sock.set_nonblocking(true).unwrap();
    let nak_addr = nak_sock.local_addr().unwrap();

    let mut fh = FeedHandler::new(
        "127.0.0.1:0".parse().unwrap(),
        Some(nak_addr),
        None,
        VecSink::new(),
    )
    .unwrap();
    let feed_addr = fh.local_addr().unwrap();

    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    let total = 200u64;
    let dropped: [u64; 5] = [20, 45, 77, 110, 155];
    let mut history = HashMap::new();
    for seq in 1..=total {
        history.insert(seq, encode_single_pkt(seq, make_add(seq)));
    }

    let stop = Arc::new(AtomicBool::new(false));
    let naks_served = Arc::new(AtomicU64::new(0));
    let stop_c = Arc::clone(&stop);
    let served_c = Arc::clone(&naks_served);
    let nak_thread = thread::spawn(move || {
        let mut buf = [0u8; 64];
        while !stop_c.load(Ordering::Relaxed) {
            match nak_sock.recv_from(&mut buf) {
                Ok((n, src)) => {
                    if let Some((from_seq, count)) = mold_udp64::parse_nak_request(&buf[..n]) {
                        for seq in from_seq..from_seq + u64::from(count) {
                            if let Some(pkt) = history.get(&seq) {
                                let _ = nak_sock.send_to(pkt, src);
                                served_c.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
                Err(_) => thread::sleep(Duration::from_micros(200)),
            }
        }
    });

    // Send 1..=200 with 5 drops and 3 out-of-order packets (90, 91, 92 reversed).
    let mut seq = 1u64;
    while seq <= total {
        if seq == 90 {
            for s in [92u64, 91, 90] {
                sender.send_to(&encode_single_pkt(s, make_add(s)), feed_addr).unwrap();
            }
            seq = 93;
            continue;
        }
        if !dropped.contains(&seq) {
            sender
                .send_to(&encode_single_pkt(seq, make_add(seq)), feed_addr)
                .unwrap();
        }
        seq += 1;
    }

    let deadline = Instant::now() + Duration::from_secs(3);
    while fh.metrics().processed_events < total && Instant::now() < deadline {
        if fh.do_work() == 0 {
            thread::sleep(Duration::from_micros(100));
        }
    }
    stop.store(true, Ordering::Relaxed);
    nak_thread.join().unwrap();

    assert_eq!(fh.metrics().processed_events, total);
    assert!(fh.metrics().naks_sent >= 5);
    assert!(naks_served.load(Ordering::Relaxed) >= 5);
    for (idx, &(s, _)) in fh.sink().events.iter().enumerate() {
        assert_eq!(s, (idx as u64) + 1, "strict monotonic sequence broken");
    }
}

#[test]
fn feed_handler_recovers_large_gap_via_buffer_live_before_snapshot_with_exact_book_hash() {
    let snap_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let snap_addr = snap_listener.local_addr().unwrap();

    let mut fh = FeedHandler::new(
        "127.0.0.1:0".parse().unwrap(),
        None,
        Some(snap_addr),
        VecSink::new(),
    )
    .unwrap();
    let feed_addr = fh.local_addr().unwrap();
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();

    // Snapshot holds all resting orders asOfSeq = 210 (every add 1..=210).
    let as_of_seq = 210u64;
    let total = 250u64;

    let snap_thread = thread::spawn(move || {
        let (mut stream, _) = snap_listener.accept().unwrap();
        let mut req = [0u8; SNAPSHOT_REQ_LEN];
        stream.read_exact(&mut req).unwrap();
        let mut hdr = [0u8; SNAPSHOT_HEADER_LEN];
        mold_udp64::write_snapshot_header(&mut hdr, as_of_seq, as_of_seq as u32);
        stream.write_all(&hdr).unwrap();
        let mut rec = [0u8; SNAPSHOT_ORDER_LEN];
        for seq in 1..=as_of_seq {
            let ev = make_add(seq);
            mold_udp64::write_snapshot_order(
                &mut rec,
                SnapshotOrder {
                    order_id: ev.order_id,
                    symbol_id: ev.symbol_id,
                    side: ev.side,
                    price_ticks: ev.price_ticks,
                    qty: ev.qty,
                },
            );
            stream.write_all(&rec).unwrap();
        }
        stream.flush().unwrap();
    });

    // Reference book applies 1..=250 uninterrupted.
    let mut ref_book = BookBuilder::new(4, 1024, None);
    let mut sbe_buf = [0u8; 128];
    for seq in 1..=total {
        let ev = make_add(seq);
        encode_itch_sbe(&mut sbe_buf, ItchMsgType::Add, seq, 0, ev);
        ref_book.on_sbe_frame(&sbe_buf, seq as i64);
    }

    // Send 1..=50, drop 51..=200 (150-packet large gap > 100), then send live 201..=250.
    for seq in 1..=50u64 {
        sender.send_to(&encode_single_pkt(seq, make_add(seq)), feed_addr).unwrap();
    }
    for seq in 201..=total {
        sender.send_to(&encode_single_pkt(seq, make_add(seq)), feed_addr).unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(3);
    while fh.expected_seq() <= total && Instant::now() < deadline {
        if fh.do_work() == 0 {
            thread::sleep(Duration::from_micros(100));
        }
    }
    snap_thread.join().unwrap();

    assert_eq!(fh.metrics().snapshots_completed, 1);
    assert_eq!(fh.expected_seq(), total + 1);

    // Feed all emitted events (including CancelOrder(0,0) reset + snapshot + buffered live > 210) into BookBuilder.
    let mut recovered_book = BookBuilder::new(4, 1024, None);
    for &(seq, ev) in &fh.sink().events {
        let mt = ItchMsgType::from_byte(ev.msg_type).unwrap();
        encode_itch_sbe(&mut sbe_buf, mt, seq, 0, ev);
        recovered_book.on_sbe_frame(&sbe_buf, seq as i64);
    }

    assert_eq!(recovered_book.active_order_count(), ref_book.active_order_count());
    assert_eq!(recovered_book.compute_depth_hash(), ref_book.compute_depth_hash());
}
