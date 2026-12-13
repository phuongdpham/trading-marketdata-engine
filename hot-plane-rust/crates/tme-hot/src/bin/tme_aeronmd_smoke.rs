use std::ffi::CString;
use std::hint::spin_loop;
use std::time::{Duration, Instant};

use com_tme_sbe::add_order_codec::{self, AddOrderDecoder, AddOrderEncoder};
use com_tme_sbe::message_header_codec::{self, MessageHeaderDecoder};
use com_tme_sbe::side::Side;
use com_tme_sbe::{ReadBuf, WriteBuf};
use rusteron_client::bindings::aeron_header_t;
use rusteron_client::{
    Aeron, AeronContext, AeronFragmentHandlerCallback, AeronHeader, AeronOfferError, Borrowed,
    FragmentAssembler, Handlers,
};
use tme_hot::config::{L3_IPC_CHANNEL, L3_IPC_STREAM_ID, resolve_aeron_dir};

const FRAME_LEN: usize = message_header_codec::ENCODED_LENGTH + add_order_codec::SBE_BLOCK_LENGTH as usize;

struct SmokeHandler {
    expected_seq: u64,
    received: u64,
    gaps: u64,
}

impl AeronFragmentHandlerCallback for SmokeHandler {
    #[inline]
    fn handle_aeron_fragment_handler(
        &mut self,
        buffer: &[u8],
        _header: &AeronHeader<Borrowed<aeron_header_t>>,
    ) {
        let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(buffer), 0);
        if hdr.template_id() != add_order_codec::SBE_TEMPLATE_ID {
            return;
        }
        let dec = AddOrderDecoder::default().header(hdr, 0);
        let seq = dec.seq_num();
        if seq != self.expected_seq {
            self.gaps += 1;
        }
        self.expected_seq = seq + 1;
        self.received += 1;
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let count: u64 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000);
    let dir = resolve_aeron_dir();
    let dir_c = CString::new(dir.as_str())?;
    let channel_c = CString::new(L3_IPC_CHANNEL)?;

    let ctx = AeronContext::new()?;
    ctx.set_dir(&dir_c)?;
    ctx.set_pre_touch_mapped_memory(true)?;

    let aeron = Aeron::new_blocking(&ctx, Duration::from_secs(5))?;
    aeron.start()?;
    let pub_handle = aeron
        .async_add_exclusive_publication(&channel_c, L3_IPC_STREAM_ID)?
        .poll_blocking(Duration::from_secs(5))?;
    let sub_handle = aeron
        .async_add_subscription(
            &channel_c,
            L3_IPC_STREAM_ID,
            Handlers::NONE,
            Handlers::NONE,
        )?
        .poll_blocking(Duration::from_secs(5))?;

    let connect_deadline = Instant::now() + Duration::from_secs(5);
    while !pub_handle.is_connected() || !sub_handle.is_connected() {
        assert!(Instant::now() < connect_deadline, "timed out waiting for IPC connection on {dir}");
        spin_loop();
    }

    let mut assembler = FragmentAssembler::new(SmokeHandler {
        expected_seq: 1,
        received: 0,
        gaps: 0,
    })?;

    let start = Instant::now();
    for seq in 1..=count {
        loop {
            match pub_handle.try_claim_owned(FRAME_LEN) {
                Ok(mut claim) => {
                    let mut enc = AddOrderEncoder::default().wrap(
                        WriteBuf::new(claim.data()),
                        message_header_codec::ENCODED_LENGTH,
                    );
                    let mut hdr = enc.header(0);
                    enc = hdr.parent()?;
                    enc.seq_num(seq)
                        .ingest_ts_ns(seq as i64)
                        .exchange_ts_ns(seq as i64)
                        .order_id(1_000_000 + seq)
                        .price_ticks(1_000_000 + ((seq & 63) as i64 * 100))
                        .qty(100)
                        .symbol_id((seq & 15) as u32)
                        .side(if seq & 1 == 0 { Side::BID } else { Side::ASK });
                    claim.commit()?;
                    break;
                }
                Err(AeronOfferError::BackPressured | AeronOfferError::AdminAction | AeronOfferError::NotConnected) => {
                    let _ = assembler.poll(&sub_handle, 64)?;
                    spin_loop();
                }
                Err(err) => return Err(format!("try_claim_owned failed: {err:?}").into()),
            }
        }
        let _ = assembler.poll(&sub_handle, 16)?;
    }

    let drain_deadline = Instant::now() + Duration::from_secs(5);
    while assembler.handler().received < count {
        assert!(Instant::now() < drain_deadline, "timed out draining frames");
        if assembler.poll(&sub_handle, 64)? == 0 {
            spin_loop();
        }
    }

    let elapsed = start.elapsed();
    let h = assembler.handler();
    assert_eq!(h.received, count);
    assert_eq!(h.gaps, 0);
    println!(
        "Rust aeronmd smoke OK: dir={} frames={} gaps={} elapsed={:.2}ms",
        dir,
        h.received,
        h.gaps,
        elapsed.as_secs_f64() * 1_000.0
    );
    Ok(())
}
