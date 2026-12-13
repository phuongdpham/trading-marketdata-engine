//! Zero-allocation per-symbol L3->L2/L1 book aggregator matching Java `SymbolBook` hashes bit-for-bit.

use com_tme_sbe::book_update_l2_codec::{self, BookUpdateL2Encoder};
use com_tme_sbe::message_header_codec;
use com_tme_sbe::top_of_book_l1_codec::{self, TopOfBookL1Encoder};
use com_tme_sbe::WriteBuf;

pub const MAX_L2_LEVELS: usize = 10;
const DEFAULT_MAX_PRICE_LEVELS: usize = 4096;
const ROLLING_WINDOW_SECS: usize = 300;
const NANOS_PER_SEC: i64 = 1_000_000_000;

pub const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
pub const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

#[inline]
#[must_use]
pub const fn fnv_mix(hash: u64, value: u64) -> u64 {
    (hash ^ value).wrapping_mul(FNV_PRIME)
}

struct PriceSide {
    descending: bool,
    prices: Vec<i64>,
    qtys: Vec<i64>,
    order_counts: Vec<u32>,
    count: usize,
}

impl PriceSide {
    fn new(max_levels: usize, descending: bool) -> Self {
        Self {
            descending,
            prices: vec![0; max_levels],
            qtys: vec![0; max_levels],
            order_counts: vec![0; max_levels],
            count: 0,
        }
    }

    #[inline]
    fn clear(&mut self) {
        self.count = 0;
    }

    #[inline]
    fn find_index(&self, price: i64) -> Result<usize, usize> {
        let slice = &self.prices[..self.count];
        if self.descending {
            slice.binary_search_by(|&p| price.cmp(&p))
        } else {
            slice.binary_search(&price)
        }
    }

    #[inline]
    fn add_order(&mut self, price: i64, qty: i64) {
        match self.find_index(price) {
            Ok(pos) => {
                self.qtys[pos] += qty;
                self.order_counts[pos] += 1;
            }
            Err(insert_at) => {
                assert!(
                    self.count < self.prices.len(),
                    "PriceSide capacity exceeded: {}",
                    self.prices.len()
                );
                if insert_at < self.count {
                    self.prices.copy_within(insert_at..self.count, insert_at + 1);
                    self.qtys.copy_within(insert_at..self.count, insert_at + 1);
                    self.order_counts
                        .copy_within(insert_at..self.count, insert_at + 1);
                }
                self.prices[insert_at] = price;
                self.qtys[insert_at] = qty;
                self.order_counts[insert_at] = 1;
                self.count += 1;
            }
        }
    }

    #[inline]
    fn remove_order(&mut self, price: i64, qty: i64) {
        self.adjust_qty(price, -qty, -1);
    }

    #[inline]
    fn adjust_qty(&mut self, price: i64, qty_delta: i64, order_count_delta: i32) {
        let Ok(pos) = self.find_index(price) else {
            return;
        };
        let new_qty = self.qtys[pos] + qty_delta;
        let new_orders = (self.order_counts[pos] as i32) + order_count_delta;
        if new_qty <= 0 || new_orders <= 0 {
            if pos + 1 < self.count {
                self.prices.copy_within(pos + 1..self.count, pos);
                self.qtys.copy_within(pos + 1..self.count, pos);
                self.order_counts.copy_within(pos + 1..self.count, pos);
            }
            self.count -= 1;
        } else {
            self.qtys[pos] = new_qty;
            self.order_counts[pos] = new_orders as u32;
        }
    }
}

pub struct SymbolBook {
    symbol_id: u32,
    bids: PriceSide,
    asks: PriceSide,
    last_trade_ticks: i64,
    last_trade_qty: i64,
    vol_buckets: [i64; ROLLING_WINDOW_SECS],
    last_vol_bucket_sec: i64,
    rolling_vol_5m: i64,
}

impl SymbolBook {
    #[must_use]
    pub fn new(symbol_id: u32) -> Self {
        Self::with_capacity(symbol_id, DEFAULT_MAX_PRICE_LEVELS)
    }

    #[must_use]
    pub fn with_capacity(symbol_id: u32, max_levels: usize) -> Self {
        Self {
            symbol_id,
            bids: PriceSide::new(max_levels, true),
            asks: PriceSide::new(max_levels, false),
            last_trade_ticks: 0,
            last_trade_qty: 0,
            vol_buckets: [0; ROLLING_WINDOW_SECS],
            last_vol_bucket_sec: i64::MIN,
            rolling_vol_5m: 0,
        }
    }

    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_trade_ticks = 0;
        self.last_trade_qty = 0;
        self.vol_buckets.fill(0);
        self.last_vol_bucket_sec = i64::MIN;
        self.rolling_vol_5m = 0;
    }

    #[inline]
    fn side_mut(&mut self, side: u8) -> &mut PriceSide {
        if side == 0 {
            &mut self.bids
        } else {
            &mut self.asks
        }
    }

    #[inline]
    pub fn add_order(&mut self, side: u8, price_ticks: i64, qty: i64) {
        if qty <= 0 {
            return;
        }
        self.side_mut(side).add_order(price_ticks, qty);
    }

    #[inline]
    pub fn modify_order(
        &mut self,
        side: u8,
        old_price: i64,
        old_qty: i64,
        new_price: i64,
        new_qty: i64,
    ) {
        let book_side = self.side_mut(side);
        if old_price == new_price {
            book_side.adjust_qty(old_price, new_qty - old_qty, if new_qty <= 0 { -1 } else { 0 });
        } else {
            book_side.remove_order(old_price, old_qty);
            if new_qty > 0 {
                book_side.add_order(new_price, new_qty);
            }
        }
    }

    #[inline]
    pub fn reduce_order(&mut self, side: u8, price_ticks: i64, delta_qty: i64, fully_removed: bool) {
        if delta_qty <= 0 {
            return;
        }
        self.side_mut(side)
            .adjust_qty(price_ticks, -delta_qty, if fully_removed { -1 } else { 0 });
    }

    #[inline]
    pub fn record_trade(&mut self, exec_price_ticks: i64, exec_qty: i64, timestamp_ns: i64) {
        if exec_qty <= 0 {
            return;
        }
        self.last_trade_ticks = exec_price_ticks;
        self.last_trade_qty = exec_qty;
        self.add_rolling_volume(exec_qty, timestamp_ns);
    }

    #[inline]
    fn add_rolling_volume(&mut self, qty: i64, timestamp_ns: i64) {
        let sec = timestamp_ns / NANOS_PER_SEC;
        let window = ROLLING_WINDOW_SECS as i64;
        if self.last_vol_bucket_sec == i64::MIN {
            self.last_vol_bucket_sec = sec;
        } else if sec > self.last_vol_bucket_sec {
            let delta = sec - self.last_vol_bucket_sec;
            if delta >= window {
                self.vol_buckets.fill(0);
                self.rolling_vol_5m = 0;
            } else {
                for s in (self.last_vol_bucket_sec + 1)..=sec {
                    let idx = s.rem_euclid(window) as usize;
                    self.rolling_vol_5m -= self.vol_buckets[idx];
                    self.vol_buckets[idx] = 0;
                }
            }
            self.last_vol_bucket_sec = sec;
        } else if sec <= self.last_vol_bucket_sec - window {
            return;
        }

        let idx = sec.rem_euclid(window) as usize;
        self.vol_buckets[idx] += qty;
        self.rolling_vol_5m += qty;
    }

    #[inline]
    #[must_use]
    pub const fn symbol_id(&self) -> u32 {
        self.symbol_id
    }

    #[inline]
    #[must_use]
    pub fn best_bid_ticks(&self) -> i64 {
        if self.bids.count > 0 {
            self.bids.prices[0]
        } else {
            0
        }
    }

    #[inline]
    #[must_use]
    pub fn best_bid_qty(&self) -> i64 {
        if self.bids.count > 0 {
            self.bids.qtys[0]
        } else {
            0
        }
    }

    #[inline]
    #[must_use]
    pub fn best_ask_ticks(&self) -> i64 {
        if self.asks.count > 0 {
            self.asks.prices[0]
        } else {
            0
        }
    }

    #[inline]
    #[must_use]
    pub fn best_ask_qty(&self) -> i64 {
        if self.asks.count > 0 {
            self.asks.qtys[0]
        } else {
            0
        }
    }

    #[inline]
    #[must_use]
    pub const fn rolling_vol_5m(&self) -> i64 {
        self.rolling_vol_5m
    }

    #[inline]
    #[must_use]
    pub const fn l1_frame_len() -> usize {
        message_header_codec::ENCODED_LENGTH + top_of_book_l1_codec::SBE_BLOCK_LENGTH as usize
    }

    #[inline]
    #[must_use]
    pub fn l2_frame_len(&self) -> usize {
        let bid_levels = self.bids.count.min(MAX_L2_LEVELS);
        let ask_levels = self.asks.count.min(MAX_L2_LEVELS);
        // Group header = 4 bytes (blockLength:u16 + numInGroup:u16); level block = 20 bytes (i64 + i64 + u32).
        message_header_codec::ENCODED_LENGTH
            + book_update_l2_codec::SBE_BLOCK_LENGTH as usize
            + 4
            + (bid_levels * 20)
            + 4
            + (ask_levels * 20)
    }

    #[inline]
    pub fn encode_l1(
        &self,
        dst: &mut [u8],
        book_seq_num: u64,
        aeron_position: i64,
        ingest_ts_ns: i64,
        publish_ts_ns: i64,
    ) {
        let mut enc = TopOfBookL1Encoder::default()
            .wrap(WriteBuf::new(dst), message_header_codec::ENCODED_LENGTH);
        let mut hdr = enc.header(0);
        enc = hdr.parent().expect("SBE L1 header parent");
        enc.book_seq_num(book_seq_num)
            .aeron_position(aeron_position)
            .ingest_ts_ns(ingest_ts_ns)
            .publish_ts_ns(publish_ts_ns)
            .best_bid_ticks(self.best_bid_ticks())
            .best_bid_qty(self.best_bid_qty())
            .best_ask_ticks(self.best_ask_ticks())
            .best_ask_qty(self.best_ask_qty())
            .last_trade_ticks(self.last_trade_ticks)
            .last_trade_qty(self.last_trade_qty)
            .rolling_vol_5m(self.rolling_vol_5m)
            .symbol_id(self.symbol_id);
    }

    #[inline]
    pub fn encode_l2(
        &self,
        dst: &mut [u8],
        book_seq_num: u64,
        aeron_position: i64,
        ingest_ts_ns: i64,
        publish_ts_ns: i64,
        flags: u8,
    ) {
        let mut enc = BookUpdateL2Encoder::default()
            .wrap(WriteBuf::new(dst), message_header_codec::ENCODED_LENGTH);
        let mut hdr = enc.header(0);
        enc = hdr.parent().expect("SBE L2 header parent");
        enc.book_seq_num(book_seq_num)
            .aeron_position(aeron_position)
            .ingest_ts_ns(ingest_ts_ns)
            .publish_ts_ns(publish_ts_ns)
            .last_trade_ticks(self.last_trade_ticks)
            .rolling_vol_5m(self.rolling_vol_5m)
            .symbol_id(self.symbol_id)
            .flags(flags);

        let bid_levels = self.bids.count.min(MAX_L2_LEVELS);
        let mut bids_enc = enc.bids_encoder(
            bid_levels as u16,
            book_update_l2_codec::encoder::BidsEncoder::default(),
        );
        for i in 0..bid_levels {
            let _ = bids_enc.advance();
            bids_enc
                .price_ticks(self.bids.prices[i])
                .qty(self.bids.qtys[i])
                .order_count(self.bids.order_counts[i]);
        }
        enc = bids_enc.parent().expect("SBE L2 bids parent");

        let ask_levels = self.asks.count.min(MAX_L2_LEVELS);
        let mut asks_enc = enc.asks_encoder(
            ask_levels as u16,
            book_update_l2_codec::encoder::AsksEncoder::default(),
        );
        for i in 0..ask_levels {
            let _ = asks_enc.advance();
            asks_enc
                .price_ticks(self.asks.prices[i])
                .qty(self.asks.qtys[i])
                .order_count(self.asks.order_counts[i]);
        }
    }

    /// Bit-exact equivalent of Java `SymbolBook.computeDepthHash()`.
    #[must_use]
    pub fn compute_depth_hash(&self) -> u64 {
        let mut h = FNV_OFFSET_BASIS;
        h = fnv_mix(h, u64::from(self.symbol_id));
        h = fnv_mix(h, self.bids.count as u64);
        for i in 0..self.bids.count {
            h = fnv_mix(h, self.bids.prices[i] as u64);
            h = fnv_mix(h, self.bids.qtys[i] as u64);
            h = fnv_mix(h, u64::from(self.bids.order_counts[i]));
        }
        h = fnv_mix(h, self.asks.count as u64);
        for i in 0..self.asks.count {
            h = fnv_mix(h, self.asks.prices[i] as u64);
            h = fnv_mix(h, self.asks.qtys[i] as u64);
            h = fnv_mix(h, u64::from(self.asks.order_counts[i]));
        }
        h
    }

    /// Bit-exact equivalent of Java `SymbolBook.computeFullHash()`.
    #[must_use]
    pub fn compute_full_hash(&self) -> u64 {
        let mut h = self.compute_depth_hash();
        h = fnv_mix(h, self.last_trade_ticks as u64);
        h = fnv_mix(h, self.last_trade_qty as u64);
        h = fnv_mix(h, self.rolling_vol_5m as u64);
        h
    }
}
