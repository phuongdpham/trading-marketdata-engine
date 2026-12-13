//! Standalone Rust FeedHandler OS process: MoldUDP64 -> gap recovery -> Aeron IPC/MDC SBE.

use std::env;
use std::ffi::CString;
use std::hint::spin_loop;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use rusteron_client::{Aeron, AeronContext};
use tme_hot::config::{L3_IPC_CHANNEL, L3_IPC_STREAM_ID, MOLD_UDP_FEED_PORT, MOLD_UDP_HOST, resolve_aeron_dir};
use tme_hot::feed_handler::{AeronL3Sink, FeedHandler};

fn arg_val(args: &[String], flag: &str) -> Option<String> {
    args.windows(2)
        .find(|w| w[0] == flag)
        .map(|w| w[1].clone())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let bind_addr: SocketAddr = arg_val(&args, "--bind")
        .unwrap_or_else(|| format!("{MOLD_UDP_HOST}:{MOLD_UDP_FEED_PORT}"))
        .parse()?;
    let nak_addr: Option<SocketAddr> = arg_val(&args, "--nak-addr").map(|s| s.parse()).transpose()?;
    let snap_addr: Option<SocketAddr> = arg_val(&args, "--snapshot-addr")
        .map(|s| s.parse())
        .transpose()?;
    let out_channel = arg_val(&args, "--out-channel").unwrap_or_else(|| L3_IPC_CHANNEL.to_owned());
    let out_stream: i32 = arg_val(&args, "--out-stream")
        .and_then(|s| s.parse().ok())
        .unwrap_or(L3_IPC_STREAM_ID);
    let expected_events: u64 = arg_val(&args, "--expected-events")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let timeout_secs: u64 = arg_val(&args, "--timeout-secs")
        .and_then(|s| s.parse().ok())
        .unwrap_or(30);

    let dir = resolve_aeron_dir();
    let dir_c = CString::new(dir.as_str())?;
    let chan_c = CString::new(out_channel.as_str())?;

    let ctx = AeronContext::new()?;
    ctx.set_dir(&dir_c)?;
    ctx.set_pre_touch_mapped_memory(true)?;

    let aeron = Aeron::new_blocking(&ctx, Duration::from_secs(5))?;
    aeron.start()?;
    let pub_handle = aeron
        .async_add_exclusive_publication(&chan_c, out_stream)?
        .poll_blocking(Duration::from_secs(5))?;

    let connect_deadline = Instant::now() + Duration::from_secs(10);
    while !pub_handle.is_connected() {
        assert!(
            Instant::now() < connect_deadline,
            "tme-feed-handler timed out waiting for subscriber on {out_channel} stream {out_stream}"
        );
        spin_loop();
    }

    let sink = AeronL3Sink::new(Some(&pub_handle), None);
    let mut handler = FeedHandler::new(bind_addr, nak_addr, snap_addr, sink)?;
    let local = handler.local_addr()?;
    println!("READY bind={local} dir={dir} out={out_channel} stream={out_stream}");

    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        let work = handler.do_work();
        if expected_events > 0 && handler.metrics().processed_events >= expected_events {
            break;
        }
        if expected_events > 0 && Instant::now() >= deadline {
            return Err(format!(
                "timed out after {timeout_secs}s: processed={}/{}",
                handler.metrics().processed_events,
                expected_events
            )
            .into());
        }
        if work == 0 {
            spin_loop();
        }
    }

    let m = handler.metrics();
    let s = &handler.sink().stats;
    println!(
        "DONE processed={} naks={} snapshots={} published={} bp={} adminAction={}",
        m.processed_events, m.naks_sent, m.snapshots_completed, s.published, s.backpressure, s.admin_action
    );
    Ok(())
}
