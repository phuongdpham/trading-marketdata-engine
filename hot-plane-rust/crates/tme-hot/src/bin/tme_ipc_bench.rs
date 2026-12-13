//! Fair 1M-event @ 500K/s dual-histogram Aeron IPC benchmark matching `IpcLatencyZeroGcTest.java` 1:1.
//!
//! Supports:
//! - `--mode threads` (default): 2 threads (producer + probe) on external C `aeronmd` — exact topology match to Java.
//! - `--mode probe` / `--mode producer`: 2 separate OS processes sharing `/dev/shm` `aeronmd` and Linux `CLOCK_MONOTONIC`.

use std::env;
use std::ffi::CString;
use std::fs;
use std::hint::spin_loop;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use com_tme_sbe::add_order_codec::{self, AddOrderDecoder};
use com_tme_sbe::message_header_codec::MessageHeaderDecoder;
use com_tme_sbe::ReadBuf;
use hdrhistogram::Histogram;
use rusteron_client::bindings::aeron_header_t;
use rusteron_client::{
    Aeron, AeronContext, AeronFragmentHandlerCallback, AeronHeader, AeronOfferError, Borrowed,
    FragmentAssembler, Handlers,
};
use tme_hot::config::{L3_IPC_CHANNEL, L3_IPC_STREAM_ID, resolve_aeron_dir};
use tme_hot::feed_handler::{ADD_FRAME_LEN, encode_itch_sbe};
use tme_hot::mold_udp64::{ItchEvent, ItchMsgType};

const WARMUP_EVENTS: u64 = 100_000;
const MEASURED_EVENTS: u64 = 1_000_000;
const EXPECTED_INTERVAL_NS: i64 = 2_000;
const HIGHEST_TRACKABLE_NS: u64 = 60_000_000_000;

#[inline]
fn monotonic_ns() -> i64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: valid writable pointer to stack-allocated timespec; CLOCK_MONOTONIC matches Java System.nanoTime() on Linux.
    unsafe {
        libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut ts);
    }
    ts.tv_sec * 1_000_000_000 + ts.tv_nsec
}

#[cfg(target_os = "linux")]
fn pin_current_thread(cpu: usize) -> Result<(), Box<dyn std::error::Error>> {
    // SAFETY: zero-initialized cpu_set_t with single valid CPU bit passed to sched_setaffinity(0, ...).
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(cpu, &mut set);
        let rc = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &raw const set);
        if rc != 0 {
            return Err(format!(
                "sched_setaffinity(cpu={cpu}) failed: {}",
                std::io::Error::last_os_error()
            )
            .into());
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn pin_current_thread(_cpu: usize) -> Result<(), Box<dyn std::error::Error>> {
    Ok(())
}

fn read_proc_stats() -> (u64, u64, u64, u64) {
    let Ok(status) = fs::read_to_string("/proc/self/status") else {
        return (0, 0, 0, 0);
    };
    let mut rss = 0u64;
    let mut hwm = 0u64;
    let mut vol_cs = 0u64;
    let mut nonvol_cs = 0u64;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            rss = rest.split_whitespace().next().and_then(|v| v.parse().ok()).unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            hwm = rest.split_whitespace().next().and_then(|v| v.parse().ok()).unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("voluntary_ctxt_switches:") {
            vol_cs = rest.split_whitespace().next().and_then(|v| v.parse().ok()).unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("nonvoluntary_ctxt_switches:") {
            nonvol_cs = rest.split_whitespace().next().and_then(|v| v.parse().ok()).unwrap_or(0);
        }
    }
    (rss, hwm, vol_cs, nonvol_cs)
}

fn new_single_threaded_aeron(dir: &str) -> Result<Aeron, Box<dyn std::error::Error>> {
    let dir_c = CString::new(dir)?;
    let ctx = AeronContext::new()?;
    ctx.set_dir(&dir_c)?;
    ctx.set_pre_touch_mapped_memory(true)?;
    // SAFETY: each Aeron client is created and driven exclusively on one thread via main_do_work().
    unsafe {
        ctx.set_use_conductor_agent_invoker(true)?;
    }
    let aeron = Aeron::new_blocking(&ctx, Duration::from_secs(5))?;
    aeron.start()?;
    Ok(aeron)
}

struct ProbeState {
    wire_hist: Histogram<u64>,
    sched_hist: Histogram<u64>,
    received: u64,
    measured: u64,
    last_seq: u64,
    gaps: u64,
    steady_start_ns: i64,
    steady_end_ns: i64,
    first_recv_ns: i64,
}

impl ProbeState {
    fn new() -> Self {
        Self {
            wire_hist: Histogram::new_with_bounds(1, HIGHEST_TRACKABLE_NS, 3).expect("wire hist"),
            sched_hist: Histogram::new_with_bounds(1, HIGHEST_TRACKABLE_NS, 3).expect("sched hist"),
            received: 0,
            measured: 0,
            last_seq: 0,
            gaps: 0,
            steady_start_ns: 0,
            steady_end_ns: 0,
            first_recv_ns: 0,
        }
    }

    #[inline]
    fn is_done(&self) -> bool {
        self.measured >= MEASURED_EVENTS
    }
}

impl AeronFragmentHandlerCallback for ProbeState {
    #[inline]
    fn handle_aeron_fragment_handler(
        &mut self,
        buffer: &[u8],
        _header: &AeronHeader<Borrowed<aeron_header_t>>,
    ) {
        let now_ns = monotonic_ns();
        let hdr = MessageHeaderDecoder::default().wrap(ReadBuf::new(buffer), 0);
        if hdr.template_id() != add_order_codec::SBE_TEMPLATE_ID {
            return;
        }
        let dec = AddOrderDecoder::default().header(hdr, 0);
        let seq = dec.seq_num();
        let send_ns = dec.ingest_ts_ns();
        let sched_ns = dec.exchange_ts_ns();

        if self.first_recv_ns == 0 {
            self.first_recv_ns = now_ns;
        }
        if self.last_seq != 0 && seq != self.last_seq + 1 {
            self.gaps += seq.saturating_sub(self.last_seq + 1).max(1);
        }
        self.last_seq = seq;
        self.received += 1;

        if self.received > WARMUP_EVENTS && self.measured < MEASURED_EVENTS {
            if self.measured == 0 {
                self.steady_start_ns = now_ns;
            }
            let wire_lat = (now_ns - send_ns).max(1) as u64;
            let _ = self.wire_hist.record(wire_lat.min(HIGHEST_TRACKABLE_NS));
            let sched_lat = (now_ns - sched_ns).max(1) as u64;
            let _ = self.sched_hist.record(sched_lat.min(HIGHEST_TRACKABLE_NS));
            self.measured += 1;
            if self.measured == MEASURED_EVENTS {
                self.steady_end_ns = now_ns;
            }
        }
    }
}

fn run_producer(
    dir: &str,
    channel: &str,
    stream_id: i32,
    cpu: Option<usize>,
) -> Result<(u64, u64), Box<dyn std::error::Error>> {
    if let Some(c) = cpu {
        pin_current_thread(c)?;
    }
    let aeron = new_single_threaded_aeron(dir)?;
    let chan_c = CString::new(channel)?;
    let async_pub = aeron.async_add_exclusive_publication(&chan_c, stream_id)?;
    let pub_handle = loop {
        let _ = aeron.main_do_work()?;
        if let Some(p) = async_pub.poll()? {
            break p;
        }
        spin_loop();
    };

    let deadline = Instant::now() + Duration::from_secs(10);
    while !pub_handle.is_connected() {
        assert!(Instant::now() < deadline, "producer timed out waiting for subscriber");
        let _ = aeron.main_do_work()?;
        spin_loop();
    }

    let total = WARMUP_EVENTS + MEASURED_EVENTS;
    let mut seq = 1u64;
    let mut next_send_ns = 0i64;
    let mut idle_polls = 0u64;
    let mut backpressure = 0u64;
    let mut admin_action = 0u64;

    while seq <= total {
        let now = monotonic_ns();
        if next_send_ns == 0 || seq == WARMUP_EVENTS + 1 {
            // Re-anchor schedule clock right as steady-state begins (identical to IpcLatencyZeroGcTest.java).
            next_send_ns = now;
        }
        if now < next_send_ns {
            idle_polls += 1;
            if (idle_polls & 4095) == 0 {
                let _ = aeron.main_do_work()?;
            }
            spin_loop();
            continue;
        }

        // Strict periodic schedule (never reset on stalls) so sched_hist captures true single-counted CO.
        let scheduled_ns = next_send_ns;
        next_send_ns += EXPECTED_INTERVAL_NS;

        let ev = ItchEvent {
            msg_type: ItchMsgType::Add as u8,
            side: (seq & 1) as u8,
            symbol_id: (seq & 15) as u32,
            order_id: 1_000_000 + seq,
            price_ticks: 1_000_000 + ((seq & 63) as i64 * 100),
            qty: 100,
            exchange_ts_ns: scheduled_ns,
        };

        loop {
            match pub_handle.try_claim_owned(ADD_FRAME_LEN) {
                Ok(mut claim) => {
                    encode_itch_sbe(claim.data(), ItchMsgType::Add, seq, now, ev);
                    let _ = claim.commit()?;
                    break;
                }
                Err(AeronOfferError::AdminAction) => {
                    admin_action += 1;
                    let _ = aeron.main_do_work()?;
                    spin_loop();
                }
                Err(AeronOfferError::BackPressured) => {
                    backpressure += 1;
                    let _ = aeron.main_do_work()?;
                    spin_loop();
                }
                Err(AeronOfferError::NotConnected) => {
                    let _ = aeron.main_do_work()?;
                    spin_loop();
                }
                Err(err) => return Err(format!("try_claim_owned failed: {err:?}").into()),
            }
        }
        seq += 1;
    }

    // Brief linger so receiver finishes reading final tail frames before publication closes.
    let linger = Instant::now() + Duration::from_millis(50);
    while Instant::now() < linger {
        let _ = aeron.main_do_work()?;
        thread::sleep(Duration::from_millis(1));
    }
    Ok((backpressure, admin_action))
}

fn run_probe(
    dir: &str,
    channel: &str,
    stream_id: i32,
    cpu: Option<usize>,
    ready_flag: Option<&AtomicBool>,
) -> Result<(ProbeState, u64, u64), Box<dyn std::error::Error>> {
    if let Some(c) = cpu {
        pin_current_thread(c)?;
    }
    let aeron = new_single_threaded_aeron(dir)?;
    let chan_c = CString::new(channel)?;
    let async_sub = aeron.async_add_subscription(&chan_c, stream_id, Handlers::NONE, Handlers::NONE)?;
    let sub = loop {
        let _ = aeron.main_do_work()?;
        if let Some(s) = async_sub.poll()? {
            break s;
        }
        spin_loop();
    };

    if let Some(flag) = ready_flag {
        flag.store(true, Ordering::Release);
    } else {
        println!("READY dir={dir} channel={channel} stream={stream_id}");
    }

    let mut assembler = FragmentAssembler::new(ProbeState::new())?;
    let mut idle_polls = 0u64;
    let mut steady_cs_before: Option<(u64, u64)> = None;
    let deadline = Instant::now() + Duration::from_secs(30);

    while !assembler.handler().is_done() {
        let frags = assembler.poll(&sub, 16)?;
        if steady_cs_before.is_none() && assembler.handler().received >= WARMUP_EVENTS / 2 {
            // Snapshot context switches mid-warmup so zero /proc syscalls run during steady state.
            let (_, _, v, nv) = read_proc_stats();
            steady_cs_before = Some((v, nv));
        }
        if frags == 0 {
            idle_polls += 1;
            if (idle_polls & 4095) == 0 {
                let _ = aeron.main_do_work()?;
                assert!(
                    Instant::now() < deadline,
                    "probe timed out: received={} measured={}",
                    assembler.handler().received,
                    assembler.handler().measured
                );
            }
            spin_loop();
        }
    }

    let (_, _, v_after, nv_after) = read_proc_stats();
    let (v_before, nv_before) = steady_cs_before.unwrap_or((v_after, nv_after));
    let state = std::mem::replace(assembler.handler_mut(), ProbeState::new());
    Ok((state, v_after.saturating_sub(v_before), nv_after.saturating_sub(nv_before)))
}

fn print_report(
    label: &str,
    state: &ProbeState,
    bp: u64,
    admin_action: u64,
    startup_ms: f64,
    vol_cs: u64,
    nonvol_cs: u64,
) {
    let duration_sec = (state.steady_end_ns - state.steady_start_ns) as f64 / 1_000_000_000.0;
    let throughput = MEASURED_EVENTS as f64 / duration_sec;
    let (rss_kb, hwm_kb, _, _) = read_proc_stats();

    println!(
        "=== Fair Rust Aeron IPC Benchmark ({label}, NoOpLock-equiv single-threaded invoker, preTouch+nonSparse) ==="
    );
    println!(
        "Duration: {duration_sec:.3} s | Throughput: {throughput:.0} events/s | Gaps: {} | BACK_PRESSURED: {bp} | ADMIN_ACTION: {admin_action}",
        state.gaps
    );
    println!(
        "Startup-to-First-Event: {startup_ms:.2} ms | VmRSS: {:.2} MB | Peak VmHWM: {:.2} MB | Steady CtxSwitch(vol={vol_cs}, nonvol={nonvol_cs}) | GC Pauses: 0",
        rss_kb as f64 / 1024.0,
        hwm_kb as f64 / 1024.0
    );
    println!(
        "Wire+Decode (recv - sendNs) [ns]:      p50={} | p99={} | p99.9={} | p99.999={} | max={}",
        state.wire_hist.value_at_quantile(0.50),
        state.wire_hist.value_at_quantile(0.99),
        state.wire_hist.value_at_quantile(0.999),
        state.wire_hist.value_at_quantile(0.99999),
        state.wire_hist.max()
    );
    println!(
        "End-to-End Scheduled (true CO) [ns]:   p50={} | p99={} | p99.9={} | p99.999={} | max={}",
        state.sched_hist.value_at_quantile(0.50),
        state.sched_hist.value_at_quantile(0.99),
        state.sched_hist.value_at_quantile(0.999),
        state.sched_hist.value_at_quantile(0.99999),
        state.sched_hist.max()
    );

    assert_eq!(state.measured, MEASURED_EVENTS);
    assert_eq!(state.gaps, 0, "Expected 0 sequence gaps");
    assert_eq!(bp, 0, "Expected 0 BACK_PRESSURED retries");
}

fn arg_val(args: &[String], flag: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proc_start_ns = monotonic_ns();
    let args: Vec<String> = env::args().collect();
    let mode = arg_val(&args, "--mode").unwrap_or_else(|| "threads".to_owned());
    let channel = arg_val(&args, "--channel").unwrap_or_else(|| L3_IPC_CHANNEL.to_owned());
    let stream_id: i32 = arg_val(&args, "--stream")
        .and_then(|s| s.parse().ok())
        .unwrap_or(L3_IPC_STREAM_ID);
    let cpu: Option<usize> = arg_val(&args, "--cpu").and_then(|s| s.parse().ok());
    let pub_cpu: Option<usize> = arg_val(&args, "--pub-cpu").and_then(|s| s.parse().ok());
    let sub_cpu: Option<usize> = arg_val(&args, "--sub-cpu").and_then(|s| s.parse().ok());
    let dir = resolve_aeron_dir();

    match mode.as_str() {
        "threads" => {
            let ready = Arc::new(AtomicBool::new(false));
            let ready_c = Arc::clone(&ready);
            let dir_c = dir.clone();
            let chan_c = channel.clone();
            let probe_handle = thread::spawn(move || {
                run_probe(&dir_c, &chan_c, stream_id, sub_cpu, Some(&ready_c))
                    .expect("probe thread failed")
            });

            while !ready.load(Ordering::Acquire) {
                spin_loop();
            }
            let (bp, admin_action) = run_producer(&dir, &channel, stream_id, pub_cpu)?;
            let (state, vol_cs, nonvol_cs) = probe_handle.join().expect("probe thread panicked");
            let startup_ms = (state.first_recv_ns - proc_start_ns) as f64 / 1_000_000.0;
            let pin_tag = match (pub_cpu, sub_cpu) {
                (Some(p), Some(s)) => format!("pinned pub=cpu{p},sub=cpu{s}"),
                _ => "unpinned".to_owned(),
            };
            print_report(
                &format!("1M events, 2 threads ({pin_tag}) -> external C aeronmd ({dir})"),
                &state,
                bp,
                admin_action,
                startup_ms,
                vol_cs,
                nonvol_cs,
            );
        }
        "probe" => {
            let (state, vol_cs, nonvol_cs) = run_probe(&dir, &channel, stream_id, cpu, None)?;
            let startup_ms = (state.first_recv_ns - proc_start_ns) as f64 / 1_000_000.0;
            let pin_tag = cpu.map_or_else(|| "unpinned".to_owned(), |c| format!("pinned cpu{c}"));
            print_report(
                &format!("1M events, separate OS processes ({pin_tag}) -> external C aeronmd ({dir})"),
                &state,
                0,
                0,
                startup_ms,
                vol_cs,
                nonvol_cs,
            );
        }
        "producer" => {
            let (bp, admin_action) = run_producer(&dir, &channel, stream_id, cpu)?;
            println!("PRODUCER_DONE bp={bp} adminAction={admin_action}");
        }
        other => return Err(format!("unknown --mode {other}; use threads|probe|producer").into()),
    }
    Ok(())
}
