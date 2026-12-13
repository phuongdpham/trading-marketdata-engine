//! Standalone Rust BookBuilder/Normalizer OS process: Aeron L3 SBE -> L3 slab -> L1/L2 SBE + hash.

use std::env;
use std::ffi::CString;
use std::hint::spin_loop;
use std::time::{Duration, Instant};

use rusteron_client::{Aeron, AeronContext, FragmentAssembler, Handlers};
use tme_hot::book_builder::BookBuilder;
use tme_hot::config::{
    BOOK_L2_IPC_CHANNEL, BOOK_L2_IPC_STREAM_ID, L3_IPC_CHANNEL, L3_IPC_STREAM_ID, resolve_aeron_dir,
};

fn arg_val(args: &[String], flag: &str) -> Option<String> {
    args.windows(2)
        .find(|w| w[0] == flag)
        .map(|w| w[1].clone())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let in_channel = arg_val(&args, "--in-channel").unwrap_or_else(|| L3_IPC_CHANNEL.to_owned());
    let in_stream: i32 = arg_val(&args, "--in-stream")
        .and_then(|s| s.parse().ok())
        .unwrap_or(L3_IPC_STREAM_ID);
    let publish_out = args.iter().any(|a| a == "--publish-out");
    let out_channel =
        arg_val(&args, "--out-channel").unwrap_or_else(|| BOOK_L2_IPC_CHANNEL.to_owned());
    let out_stream: i32 = arg_val(&args, "--out-stream")
        .and_then(|s| s.parse().ok())
        .unwrap_or(BOOK_L2_IPC_STREAM_ID);
    let symbols: usize = arg_val(&args, "--symbols")
        .and_then(|s| s.parse().ok())
        .unwrap_or(16);
    let max_orders: usize = arg_val(&args, "--max-orders")
        .and_then(|s| s.parse().ok())
        .unwrap_or(65_536);
    let expected_events: u64 = arg_val(&args, "--expected-events")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let expected_last_seq: u64 = arg_val(&args, "--expected-last-seq")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let timeout_secs: u64 = arg_val(&args, "--timeout-secs")
        .and_then(|s| s.parse().ok())
        .unwrap_or(30);

    let dir = resolve_aeron_dir();
    let dir_c = CString::new(dir.as_str())?;
    let in_chan_c = CString::new(in_channel.as_str())?;

    let ctx = AeronContext::new()?;
    ctx.set_dir(&dir_c)?;
    ctx.set_pre_touch_mapped_memory(true)?;

    let aeron = Aeron::new_blocking(&ctx, Duration::from_secs(5))?;
    aeron.start()?;
    let sub = aeron
        .async_add_subscription(&in_chan_c, in_stream, Handlers::NONE, Handlers::NONE)?
        .poll_blocking(Duration::from_secs(5))?;

    let out_pub = if publish_out {
        let out_chan_c = CString::new(out_channel.as_str())?;
        Some(
            aeron
                .async_add_exclusive_publication(&out_chan_c, out_stream)?
                .poll_blocking(Duration::from_secs(5))?,
        )
    } else {
        None
    };

    let builder = BookBuilder::new(symbols, max_orders, out_pub.as_ref());
    let mut assembler = FragmentAssembler::new(builder)?;
    println!("READY dir={dir} in={in_channel} stream={in_stream} symbols={symbols}");

    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        let frags = assembler.poll(&sub, 64)?;
        let h = assembler.handler();
        if expected_events > 0 && h.processed_events() >= expected_events {
            break;
        }
        if expected_last_seq > 0 && h.last_seq_num() >= expected_last_seq {
            break;
        }
        if (expected_events > 0 || expected_last_seq > 0) && Instant::now() >= deadline {
            return Err(format!(
                "timed out after {timeout_secs}s: processed={} lastSeq={}",
                h.processed_events(),
                h.last_seq_num()
            )
            .into());
        }
        if frags == 0 {
            spin_loop();
        }
    }

    let h = assembler.handler();
    println!(
        "DONE processed={} bookSeq={} lastSeq={} activeOrders={} l1={} l2={} depthHash={:016x} fullHash={:016x}",
        h.processed_events(),
        h.book_seq_num(),
        h.last_seq_num(),
        h.active_order_count(),
        h.published_l1(),
        h.published_l2(),
        h.compute_depth_hash(),
        h.compute_full_hash()
    );
    Ok(())
}
