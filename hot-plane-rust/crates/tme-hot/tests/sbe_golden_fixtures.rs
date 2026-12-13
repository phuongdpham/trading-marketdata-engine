use std::fs;
use std::path::PathBuf;

use com_tme_sbe::add_order_codec::{self, AddOrderDecoder, AddOrderEncoder};
use com_tme_sbe::book_update_l2_codec::{self, BookUpdateL2Decoder, BookUpdateL2Encoder};
use com_tme_sbe::cancel_order_codec::{self, CancelOrderDecoder, CancelOrderEncoder};
use com_tme_sbe::execute_order_codec::{self, ExecuteOrderDecoder, ExecuteOrderEncoder};
use com_tme_sbe::message_header_codec::{self, MessageHeaderDecoder};
use com_tme_sbe::modify_order_codec::{self, ModifyOrderDecoder, ModifyOrderEncoder};
use com_tme_sbe::ord_type::OrdType;
use com_tme_sbe::side::Side;
use com_tme_sbe::top_of_book_l1_codec::{self, TopOfBookL1Decoder, TopOfBookL1Encoder};
use com_tme_sbe::trigger_event_codec::{self, TriggerEventDecoder, TriggerEventEncoder};
use com_tme_sbe::{Encoder, ReadBuf, WriteBuf};

fn read_fixture(name: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../warm-plane/internal/codec/testdata")
        .join(name);
    fs::read(&path).unwrap_or_else(|e| panic!("failed to read fixture {}: {e}", path.display()))
}

#[test]
fn decode_and_roundtrip_all_seven_java_golden_fixtures() {
    // 1. AddOrder
    let raw = read_fixture("add_order.bin");
    let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(&raw), 0);
    assert_eq!(hdr.template_id(), add_order_codec::SBE_TEMPLATE_ID);
    let dec = AddOrderDecoder::default().header(hdr, 0);
    assert_eq!(dec.seq_num(), 100_001);
    assert_eq!(dec.ingest_ts_ns(), 1_700_000_000_123_456_789);
    assert_eq!(dec.exchange_ts_ns(), 1_700_000_000_123_400_000);
    assert_eq!(dec.order_id(), 9_000_000_001);
    assert_eq!(dec.price_ticks(), 1_000_500);
    assert_eq!(dec.qty(), 250);
    assert_eq!(dec.symbol_id(), 42);
    assert_eq!(dec.side(), Side::BID);

    let mut out = [0u8; 128];
    let mut enc = AddOrderEncoder::default().wrap(WriteBuf::new(&mut out), message_header_codec::ENCODED_LENGTH);
    let mut hdr_enc = enc.header(0);
    enc = hdr_enc.parent().unwrap();
    enc.seq_num(100_001)
        .ingest_ts_ns(1_700_000_000_123_456_789)
        .exchange_ts_ns(1_700_000_000_123_400_000)
        .order_id(9_000_000_001)
        .price_ticks(1_000_500)
        .qty(250)
        .symbol_id(42)
        .side(Side::BID);
    let n = enc.get_limit();
    assert_eq!(&out[..n], raw.as_slice(), "AddOrder round-trip bytes diverged from Java");

    // 2. ModifyOrder
    let raw = read_fixture("modify_order.bin");
    let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(&raw), 0);
    assert_eq!(hdr.template_id(), modify_order_codec::SBE_TEMPLATE_ID);
    let dec = ModifyOrderDecoder::default().header(hdr, 0);
    assert_eq!(dec.seq_num(), 100_002);
    assert_eq!(dec.ingest_ts_ns(), 1_700_000_000_223_456_789);
    assert_eq!(dec.exchange_ts_ns(), 1_700_000_000_223_400_000);
    assert_eq!(dec.order_id(), 9_000_000_001);
    assert_eq!(dec.new_price_ticks(), 1_001_000);
    assert_eq!(dec.new_qty(), 300);
    assert_eq!(dec.symbol_id(), 42);

    let mut out = [0u8; 128];
    let mut enc = ModifyOrderEncoder::default().wrap(WriteBuf::new(&mut out), message_header_codec::ENCODED_LENGTH);
    let mut hdr_enc = enc.header(0);
    enc = hdr_enc.parent().unwrap();
    enc.seq_num(100_002)
        .ingest_ts_ns(1_700_000_000_223_456_789)
        .exchange_ts_ns(1_700_000_000_223_400_000)
        .order_id(9_000_000_001)
        .new_price_ticks(1_001_000)
        .new_qty(300)
        .symbol_id(42);
    let n = enc.get_limit();
    assert_eq!(&out[..n], raw.as_slice(), "ModifyOrder round-trip bytes diverged from Java");

    // 3. CancelOrder
    let raw = read_fixture("cancel_order.bin");
    let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(&raw), 0);
    assert_eq!(hdr.template_id(), cancel_order_codec::SBE_TEMPLATE_ID);
    let dec = CancelOrderDecoder::default().header(hdr, 0);
    assert_eq!(dec.seq_num(), 100_003);
    assert_eq!(dec.ingest_ts_ns(), 1_700_000_000_323_456_789);
    assert_eq!(dec.exchange_ts_ns(), 1_700_000_000_323_400_000);
    assert_eq!(dec.order_id(), 9_000_000_001);
    assert_eq!(dec.cancel_qty(), 50);
    assert_eq!(dec.symbol_id(), 42);

    let mut out = [0u8; 128];
    let mut enc = CancelOrderEncoder::default().wrap(WriteBuf::new(&mut out), message_header_codec::ENCODED_LENGTH);
    let mut hdr_enc = enc.header(0);
    enc = hdr_enc.parent().unwrap();
    enc.seq_num(100_003)
        .ingest_ts_ns(1_700_000_000_323_456_789)
        .exchange_ts_ns(1_700_000_000_323_400_000)
        .order_id(9_000_000_001)
        .cancel_qty(50)
        .symbol_id(42);
    let n = enc.get_limit();
    assert_eq!(&out[..n], raw.as_slice(), "CancelOrder round-trip bytes diverged from Java");

    // 4. ExecuteOrder
    let raw = read_fixture("execute_order.bin");
    let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(&raw), 0);
    assert_eq!(hdr.template_id(), execute_order_codec::SBE_TEMPLATE_ID);
    let dec = ExecuteOrderDecoder::default().header(hdr, 0);
    assert_eq!(dec.seq_num(), 100_004);
    assert_eq!(dec.ingest_ts_ns(), 1_700_000_000_423_456_789);
    assert_eq!(dec.exchange_ts_ns(), 1_700_000_000_423_400_000);
    assert_eq!(dec.order_id(), 9_000_000_001);
    assert_eq!(dec.exec_price_ticks(), 1_001_000);
    assert_eq!(dec.exec_qty(), 100);
    assert_eq!(dec.match_id(), 7_770_001);
    assert_eq!(dec.symbol_id(), 42);

    let mut out = [0u8; 128];
    let mut enc = ExecuteOrderEncoder::default().wrap(WriteBuf::new(&mut out), message_header_codec::ENCODED_LENGTH);
    let mut hdr_enc = enc.header(0);
    enc = hdr_enc.parent().unwrap();
    enc.seq_num(100_004)
        .ingest_ts_ns(1_700_000_000_423_456_789)
        .exchange_ts_ns(1_700_000_000_423_400_000)
        .order_id(9_000_000_001)
        .exec_price_ticks(1_001_000)
        .exec_qty(100)
        .match_id(7_770_001)
        .symbol_id(42);
    let n = enc.get_limit();
    assert_eq!(&out[..n], raw.as_slice(), "ExecuteOrder round-trip bytes diverged from Java");

    // 5. TopOfBookL1
    let raw = read_fixture("top_of_book_l1.bin");
    let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(&raw), 0);
    assert_eq!(hdr.template_id(), top_of_book_l1_codec::SBE_TEMPLATE_ID);
    let dec = TopOfBookL1Decoder::default().header(hdr, 0);
    assert_eq!(dec.book_seq_num(), 500_001);
    assert_eq!(dec.aeron_position(), 1_048_576);
    assert_eq!(dec.ingest_ts_ns(), 1_700_000_000_500_000_000);
    assert_eq!(dec.publish_ts_ns(), 1_700_000_000_500_001_500);
    assert_eq!(dec.best_bid_ticks(), 999_900);
    assert_eq!(dec.best_bid_qty(), 1_200);
    assert_eq!(dec.best_ask_ticks(), 1_000_100);
    assert_eq!(dec.best_ask_qty(), 800);
    assert_eq!(dec.last_trade_ticks(), 1_000_000);
    assert_eq!(dec.last_trade_qty(), 100);
    assert_eq!(dec.rolling_vol_5m(), 250_000);
    assert_eq!(dec.symbol_id(), 7);

    let mut out = [0u8; 128];
    let mut enc = TopOfBookL1Encoder::default().wrap(WriteBuf::new(&mut out), message_header_codec::ENCODED_LENGTH);
    let mut hdr_enc = enc.header(0);
    enc = hdr_enc.parent().unwrap();
    enc.book_seq_num(500_001)
        .aeron_position(1_048_576)
        .ingest_ts_ns(1_700_000_000_500_000_000)
        .publish_ts_ns(1_700_000_000_500_001_500)
        .best_bid_ticks(999_900)
        .best_bid_qty(1_200)
        .best_ask_ticks(1_000_100)
        .best_ask_qty(800)
        .last_trade_ticks(1_000_000)
        .last_trade_qty(100)
        .rolling_vol_5m(250_000)
        .symbol_id(7);
    let n = enc.get_limit();
    assert_eq!(&out[..n], raw.as_slice(), "TopOfBookL1 round-trip bytes diverged from Java");

    // 6. BookUpdateL2
    let raw = read_fixture("book_update_l2.bin");
    let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(&raw), 0);
    assert_eq!(hdr.template_id(), book_update_l2_codec::SBE_TEMPLATE_ID);
    let dec = BookUpdateL2Decoder::default().header(hdr, 0);
    assert_eq!(dec.book_seq_num(), 500_002);
    assert_eq!(dec.aeron_position(), 1_048_832);
    assert_eq!(dec.ingest_ts_ns(), 1_700_000_000_600_000_000);
    assert_eq!(dec.publish_ts_ns(), 1_700_000_000_600_002_000);
    assert_eq!(dec.last_trade_ticks(), 940_000);
    assert_eq!(dec.rolling_vol_5m(), 310_000);
    assert_eq!(dec.symbol_id(), 7);
    assert_eq!(dec.flags(), 3);

    let mut bids = dec.bids_decoder();
    assert_eq!(bids.count(), 2);
    assert_eq!(bids.advance().unwrap(), Some(0));
    assert_eq!((bids.price_ticks(), bids.qty(), bids.order_count()), (939_900, 500, 4));
    assert_eq!(bids.advance().unwrap(), Some(1));
    assert_eq!((bids.price_ticks(), bids.qty(), bids.order_count()), (939_800, 900, 6));
    assert_eq!(bids.advance().unwrap(), None);

    let mut asks = bids.parent().unwrap().asks_decoder();
    assert_eq!(asks.count(), 2);
    assert_eq!(asks.advance().unwrap(), Some(0));
    assert_eq!((asks.price_ticks(), asks.qty(), asks.order_count()), (940_100, 400, 2));
    assert_eq!(asks.advance().unwrap(), Some(1));
    assert_eq!((asks.price_ticks(), asks.qty(), asks.order_count()), (940_200, 750, 5));
    assert_eq!(asks.advance().unwrap(), None);

    let mut out = [0u8; 256];
    let mut enc = BookUpdateL2Encoder::default().wrap(WriteBuf::new(&mut out), message_header_codec::ENCODED_LENGTH);
    let mut hdr_enc = enc.header(0);
    enc = hdr_enc.parent().unwrap();
    enc.book_seq_num(500_002)
        .aeron_position(1_048_832)
        .ingest_ts_ns(1_700_000_000_600_000_000)
        .publish_ts_ns(1_700_000_000_600_002_000)
        .last_trade_ticks(940_000)
        .rolling_vol_5m(310_000)
        .symbol_id(7)
        .flags(3);
    let mut bids_enc = enc.bids_encoder(2, book_update_l2_codec::encoder::BidsEncoder::default());
    bids_enc.advance().unwrap();
    bids_enc.price_ticks(939_900).qty(500).order_count(4);
    bids_enc.advance().unwrap();
    bids_enc.price_ticks(939_800).qty(900).order_count(6);
    enc = bids_enc.parent().unwrap();
    let mut asks_enc = enc.asks_encoder(2, book_update_l2_codec::encoder::AsksEncoder::default());
    asks_enc.advance().unwrap();
    asks_enc.price_ticks(940_100).qty(400).order_count(2);
    asks_enc.advance().unwrap();
    asks_enc.price_ticks(940_200).qty(750).order_count(5);
    enc = asks_enc.parent().unwrap();
    let n = enc.get_limit();
    assert_eq!(&out[..n], raw.as_slice(), "BookUpdateL2 round-trip bytes diverged from Java");

    // 7. TriggerEvent
    let raw = read_fixture("trigger_event.bin");
    let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(&raw), 0);
    assert_eq!(hdr.template_id(), trigger_event_codec::SBE_TEMPLATE_ID);
    let dec = TriggerEventDecoder::default().header(hdr, 0);
    assert_eq!(dec.trigger_seq(), 88_001);
    assert_eq!(dec.order_id(), 555_000_999);
    assert_eq!(dec.oco_group_id(), 44_001);
    assert_eq!(dec.trigger_price_ticks(), 980_000);
    assert_eq!(dec.limit_price_ticks(), 975_000);
    assert_eq!(dec.qty(), 150);
    assert_eq!(dec.triggered_ts_ns(), 1_700_000_000_700_000_000);
    assert_eq!(dec.source_book_seq(), 500_002);
    assert_eq!(dec.symbol_id(), 7);
    assert_eq!(dec.side(), Side::ASK);
    assert_eq!(dec.order_type(), OrdType::STOP_LIMIT);

    let mut out = [0u8; 128];
    let mut enc = TriggerEventEncoder::default().wrap(WriteBuf::new(&mut out), message_header_codec::ENCODED_LENGTH);
    let mut hdr_enc = enc.header(0);
    enc = hdr_enc.parent().unwrap();
    enc.trigger_seq(88_001)
        .order_id(555_000_999)
        .oco_group_id(44_001)
        .trigger_price_ticks(980_000)
        .limit_price_ticks(975_000)
        .qty(150)
        .triggered_ts_ns(1_700_000_000_700_000_000)
        .source_book_seq(500_002)
        .symbol_id(7)
        .side(Side::ASK)
        .order_type(OrdType::STOP_LIMIT);
    let n = enc.get_limit();
    assert_eq!(&out[..n], raw.as_slice(), "TriggerEvent round-trip bytes diverged from Java");
}
