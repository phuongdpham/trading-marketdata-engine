//! Zero-allocation L3/L2/L1 BookBuilder consuming SBE L3 frames from Aeron and publishing L1/L2 to Stream 2001.

use std::hint::spin_loop;
use std::time::Instant;

use com_tme_sbe::add_order_codec::{self, AddOrderDecoder};
use com_tme_sbe::cancel_order_codec::{self, CancelOrderDecoder};
use com_tme_sbe::execute_order_codec::{self, ExecuteOrderDecoder};
use com_tme_sbe::message_header_codec::MessageHeaderDecoder;
use com_tme_sbe::modify_order_codec::{self, ModifyOrderDecoder};
use com_tme_sbe::side::Side;
use com_tme_sbe::ReadBuf;
use rusteron_client::bindings::aeron_header_t;
use rusteron_client::{
    AeronExclusivePublication, AeronFragmentHandlerCallback, AeronHeader, AeronOfferError, Borrowed,
};

use crate::order_slab::{NULL_SLOT, OrderSlab};
use crate::symbol_book::{FNV_OFFSET_BASIS, FNV_PRIME, SymbolBook};

pub struct BookBuilder<'a> {
    slab: OrderSlab,
    books: Vec<SymbolBook>,
    out_pub: Option<&'a AeronExclusivePublication>,
    out_max_payload: usize,
    epoch: Instant,

    processed_events: u64,
    book_seq_num: u64,
    last_seq_num: u64,
    published_l1: u64,
    published_l2: u64,
    out_backpressure: u64,
    out_admin_action: u64,
    fallback_buf: [u8; 1024],
}

impl<'a> BookBuilder<'a> {
    #[must_use]
    pub fn new(
        symbol_count: usize,
        max_orders: usize,
        out_pub: Option<&'a AeronExclusivePublication>,
    ) -> Self {
        let books = (0..symbol_count)
            .map(|i| SymbolBook::new(i as u32))
            .collect();
        let out_max_payload = out_pub
            .and_then(|p| p.get_constants().ok())
            .map_or(usize::MAX, |c| c.max_payload_length());
        Self {
            slab: OrderSlab::new(max_orders),
            books,
            out_pub,
            out_max_payload,
            epoch: Instant::now(),
            processed_events: 0,
            book_seq_num: 0,
            last_seq_num: 0,
            published_l1: 0,
            published_l2: 0,
            out_backpressure: 0,
            out_admin_action: 0,
            fallback_buf: [0u8; 1024],
        }
    }

    #[inline]
    pub fn on_sbe_frame(&mut self, buffer: &[u8], aeron_position: i64) {
        if buffer.len() < 8 {
            return;
        }
        let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(buffer), 0);
        let template_id = hdr.template_id();

        let mut touched_symbol: Option<usize> = None;
        let ingest_ts_ns: i64;
        let seq_num: u64;
        let mut flags: u8 = 0;

        match template_id {
            add_order_codec::SBE_TEMPLATE_ID => {
                let dec = AddOrderDecoder::default().header(hdr, 0);
                seq_num = dec.seq_num();
                ingest_ts_ns = dec.ingest_ts_ns();
                let sym = dec.symbol_id() as usize;
                let side = if dec.side() == Side::BID { 0 } else { 1 };
                let oid = dec.order_id();
                let px = dec.price_ticks();
                let qty = dec.qty();
                if sym < self.books.len() {
                    let _ = self.slab.add(oid, sym as u32, side, px, qty);
                    self.books[sym].add_order(side, px, qty);
                    touched_symbol = Some(sym);
                }
            }
            modify_order_codec::SBE_TEMPLATE_ID => {
                let dec = ModifyOrderDecoder::default().header(hdr, 0);
                seq_num = dec.seq_num();
                ingest_ts_ns = dec.ingest_ts_ns();
                let oid = dec.order_id();
                let slot = self.slab.find_slot(oid);
                if slot != NULL_SLOT {
                    let s = *self.slab.slot(slot);
                    let sym = s.symbol_id as usize;
                    let new_px = dec.new_price_ticks();
                    let new_qty = dec.new_qty();
                    if new_qty <= 0 {
                        self.slab.remove_slot(slot);
                        self.books[sym].reduce_order(s.side, s.price_ticks, s.qty, true);
                    } else {
                        self.slab.update(slot, new_px, new_qty);
                        self.books[sym].modify_order(
                            s.side,
                            s.price_ticks,
                            s.qty,
                            new_px,
                            new_qty,
                        );
                    }
                    touched_symbol = Some(sym);
                }
            }
            cancel_order_codec::SBE_TEMPLATE_ID => {
                let dec = CancelOrderDecoder::default().header(hdr, 0);
                seq_num = dec.seq_num();
                ingest_ts_ns = dec.ingest_ts_ns();
                let oid = dec.order_id();
                let cancel_qty = dec.cancel_qty();
                if oid == 0 && cancel_qty == 0 {
                    // Snapshot BOOK_RESET sentinel from FeedHandler large-gap recovery.
                    self.slab.clear();
                    for book in &mut self.books {
                        book.clear();
                    }
                    self.last_seq_num = seq_num;
                    self.processed_events += 1;
                    return;
                }
                let slot = self.slab.find_slot(oid);
                if slot != NULL_SLOT {
                    let s = *self.slab.slot(slot);
                    let sym = s.symbol_id as usize;
                    let rem = self.slab.reduce_qty(slot, cancel_qty);
                    self.books[sym].reduce_order(s.side, s.price_ticks, cancel_qty, rem == 0);
                    touched_symbol = Some(sym);
                }
            }
            execute_order_codec::SBE_TEMPLATE_ID => {
                let dec = ExecuteOrderDecoder::default().header(hdr, 0);
                seq_num = dec.seq_num();
                ingest_ts_ns = dec.ingest_ts_ns();
                let oid = dec.order_id();
                let exec_px = dec.exec_price_ticks();
                let exec_qty = dec.exec_qty();
                let exch_ts = dec.exchange_ts_ns();
                let slot = self.slab.find_slot(oid);
                if slot != NULL_SLOT {
                    let s = *self.slab.slot(slot);
                    let sym = s.symbol_id as usize;
                    let rem = self.slab.reduce_qty(slot, exec_qty);
                    self.books[sym].reduce_order(s.side, s.price_ticks, exec_qty, rem == 0);
                    self.books[sym].record_trade(exec_px, exec_qty, exch_ts);
                    touched_symbol = Some(sym);
                    flags = 1;
                }
            }
            _ => return,
        }

        self.last_seq_num = seq_num;
        self.processed_events += 1;

        if let Some(sym) = touched_symbol {
            self.book_seq_num += 1;
            if let Some(pub_handle) = self.out_pub {
                let pub_ts_ns = self.epoch.elapsed().as_nanos() as i64;
                let seq = self.book_seq_num;
                self.publish_l1(pub_handle, sym, seq, aeron_position, ingest_ts_ns, pub_ts_ns);
                self.publish_l2(
                    pub_handle,
                    sym,
                    seq,
                    aeron_position,
                    ingest_ts_ns,
                    pub_ts_ns,
                    flags,
                );
            }
        }
    }

    #[inline]
    fn publish_l1(
        &mut self,
        pub_handle: &AeronExclusivePublication,
        sym: usize,
        seq: u64,
        aeron_pos: i64,
        ingest_ts_ns: i64,
        pub_ts_ns: i64,
    ) {
        let len = SymbolBook::l1_frame_len();
        loop {
            match pub_handle.try_claim_owned(len) {
                Ok(mut claim) => {
                    self.books[sym].encode_l1(claim.data(), seq, aeron_pos, ingest_ts_ns, pub_ts_ns);
                    let _ = claim.commit();
                    self.published_l1 += 1;
                    return;
                }
                Err(AeronOfferError::AdminAction) => {
                    self.out_admin_action += 1;
                    spin_loop();
                }
                Err(AeronOfferError::BackPressured) => {
                    self.out_backpressure += 1;
                    spin_loop();
                }
                Err(AeronOfferError::NotConnected) => spin_loop(),
                Err(_) => return,
            }
        }
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn publish_l2(
        &mut self,
        pub_handle: &AeronExclusivePublication,
        sym: usize,
        seq: u64,
        aeron_pos: i64,
        ingest_ts_ns: i64,
        pub_ts_ns: i64,
        flags: u8,
    ) {
        let len = self.books[sym].l2_frame_len();
        if len > self.out_max_payload {
            self.books[sym].encode_l2(
                &mut self.fallback_buf[..len],
                seq,
                aeron_pos,
                ingest_ts_ns,
                pub_ts_ns,
                flags,
            );
            loop {
                match pub_handle.offer(&self.fallback_buf[..len]) {
                    Ok(_) => {
                        self.published_l2 += 1;
                        return;
                    }
                    Err(AeronOfferError::AdminAction) => {
                        self.out_admin_action += 1;
                        spin_loop();
                    }
                    Err(AeronOfferError::BackPressured) => {
                        self.out_backpressure += 1;
                        spin_loop();
                    }
                    Err(AeronOfferError::NotConnected) => spin_loop(),
                    Err(_) => return,
                }
            }
        }

        loop {
            match pub_handle.try_claim_owned(len) {
                Ok(mut claim) => {
                    self.books[sym].encode_l2(
                        claim.data(),
                        seq,
                        aeron_pos,
                        ingest_ts_ns,
                        pub_ts_ns,
                        flags,
                    );
                    let _ = claim.commit();
                    self.published_l2 += 1;
                    return;
                }
                Err(AeronOfferError::AdminAction) => {
                    self.out_admin_action += 1;
                    spin_loop();
                }
                Err(AeronOfferError::BackPressured) => {
                    self.out_backpressure += 1;
                    spin_loop();
                }
                Err(AeronOfferError::NotConnected) => spin_loop(),
                Err(_) => return,
            }
        }
    }

    /// Bit-exact equivalent of Java `BookBuilderAgent.computeDepthHash()`.
    #[must_use]
    pub fn compute_depth_hash(&self) -> u64 {
        let mut h = FNV_OFFSET_BASIS;
        for book in &self.books {
            h = (h ^ book.compute_depth_hash()).wrapping_mul(FNV_PRIME);
        }
        h
    }

    /// Bit-exact equivalent of Java `BookBuilderAgent.computeFullHash()`.
    #[must_use]
    pub fn compute_full_hash(&self) -> u64 {
        let mut h = FNV_OFFSET_BASIS;
        for book in &self.books {
            h = (h ^ book.compute_full_hash()).wrapping_mul(FNV_PRIME);
        }
        h
    }

    #[must_use]
    pub const fn processed_events(&self) -> u64 {
        self.processed_events
    }

    #[must_use]
    pub const fn book_seq_num(&self) -> u64 {
        self.book_seq_num
    }

    #[must_use]
    pub const fn last_seq_num(&self) -> u64 {
        self.last_seq_num
    }

    #[must_use]
    pub const fn active_order_count(&self) -> usize {
        self.slab.active_count()
    }

    #[must_use]
    pub const fn published_l1(&self) -> u64 {
        self.published_l1
    }

    #[must_use]
    pub const fn published_l2(&self) -> u64 {
        self.published_l2
    }

    #[must_use]
    pub fn book(&self, sym: usize) -> &SymbolBook {
        &self.books[sym]
    }
}

impl AeronFragmentHandlerCallback for BookBuilder<'_> {
    #[inline]
    fn handle_aeron_fragment_handler(
        &mut self,
        buffer: &[u8],
        header: &AeronHeader<Borrowed<aeron_header_t>>,
    ) {
        self.on_sbe_frame(buffer, header.position());
    }
}
