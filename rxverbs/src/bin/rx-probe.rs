//! Receive Jungfrau-format UDP on one or more ports through raw-packet queues,
//! one thread / queue / ring / assembler per stream, like the listeners of the
//! real receiver. Reports throughput, placement and (optionally) verifies bytes.
//!
//! Port of rxproto's C++ `rx_probe`, with the same options and summary, so the
//! two can be run against the same `tx_probe` traffic and diffed.
//!
//!   sudo rx-probe --netdev ens3f0np0 --port 40000 --streams 9 --first-core 8
//!        --static-payload --verify-every 100   (all on one line)

use std::cell::Cell;
use std::io::Write;
use std::process::exit;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::thread;
use std::time::{Duration, Instant};

use rxring::assembler::AssemblerStats;
use rxring::header::{FRAME_BYTES, PACKETS_PER_FRAME, PAYLOAD_BYTES, WIRE_PACKET_BYTES};
use rxring::pattern::{check_payload, is_zero_payload};
use rxring::{Assembler, Frame};
use rxverbs::cuda::{self, cudarc};
use rxverbs::{GpuAssembler, GpuFrame, POLL_BATCH, RdmaConfig, RdmaRing};

static SIGNALLED: AtomicBool = AtomicBool::new(false);

extern "C" fn on_signal(_: libc::c_int) {
    SIGNALLED.store(true, Relaxed);
}

/// Per-stream counters the main thread samples for the live rate
#[repr(align(64))]
#[derive(Default)]
struct Counters {
    packets: AtomicU64,
    frames: AtomicU64,
}

#[derive(Default)]
struct StreamResult {
    port: u16,
    packets: u64,
    frames: u64,
    corrupt: u64,
    verified: u64,
    wrong_size: u64,
    stats: AssemblerStats,
    error: Option<String>,
}

struct Shared {
    stop: AtomicBool,
    started: AtomicBool,
    last_packet_ns: AtomicI64,
    epoch: Instant,
    static_payload: bool,
    /// 0 = never
    verify_every: u64,
}

impl Shared {
    fn now_ns(&self) -> i64 {
        self.epoch.elapsed().as_nanos() as i64
    }
}

fn pin_to_core(core: Option<usize>) {
    let Some(core) = core else { return };
    // SAFETY: cpu_set_t is plain data; pid 0 means the calling thread
    let ok = unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(core, &mut set);
        libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) == 0
    };
    if !ok {
        eprintln!("warning: could not pin to core {core}");
    }
}

/// True if the frame holds exactly the expected pattern for the packets that
/// arrived, and zeroes for those that did not
fn frame_ok(payload_frame: u64, mask: u64, data: &[u8]) -> bool {
    (0..PACKETS_PER_FRAME).all(|p| {
        let pkt = &data[p * PAYLOAD_BYTES..(p + 1) * PAYLOAD_BYTES];
        if mask & (1u64 << p) != 0 {
            check_payload(payload_frame, p as u32, pkt).is_none()
        } else {
            is_zero_payload(pkt)
        }
    })
}

fn worker(cfg: RdmaConfig, core: Option<usize>, sh: &Shared, ctr: &Counters) -> StreamResult {
    let mut res = StreamResult {
        port: cfg.udp_port,
        ..Default::default()
    };
    pin_to_core(core);
    if cfg.payload_cuda {
        if let Err(e) = gpu_worker(&cfg, sh, ctr, &mut res) {
            res.error = Some(e.to_string());
            sh.stop.store(true, Relaxed);
        }
        return res;
    }
    let ring = match RdmaRing::new(&cfg) {
        Ok(r) => r,
        Err(e) => {
            res.error = Some(e.to_string());
            sh.stop.store(true, Relaxed);
            return res;
        }
    };
    let mut asm = Assembler::new(ring);

    let seen = Cell::new(0u64);
    let verified = Cell::new(0u64);
    let corrupt = Cell::new(0u64);
    let mut sink = |f: &mut Frame<'_>| {
        seen.set(seen.get() + 1);
        if sh.verify_every == 0 || !seen.get().is_multiple_of(sh.verify_every) {
            return;
        }
        let payload_frame = if sh.static_payload { 0 } else { f.frame_number };
        verified.set(verified.get() + 1);
        if !frame_ok(payload_frame, f.packet_mask, f.data()) {
            corrupt.set(corrupt.get() + 1);
        }
    };

    let mut slots = [0u64; POLL_BATCH];
    while !sh.stop.load(Relaxed) {
        match asm.ring_mut().poll(&mut slots) {
            Ok(0) => {}
            Ok(n) => {
                sh.started.store(true, Relaxed);
                sh.last_packet_ns.store(sh.now_ns(), Relaxed);
                for &k in &slots[..n] {
                    asm.on_completion(k, &mut sink);
                }
                ctr.packets.fetch_add(n as u64, Relaxed);
                ctr.frames.store(seen.get(), Relaxed);
            }
            Err(e) => {
                res.error = Some(e.to_string());
                sh.stop.store(true, Relaxed);
                break;
            }
        }
    }
    asm.flush(&mut sink);
    ctr.frames.store(seen.get(), Relaxed);
    res.packets = asm.ring().polled();
    res.frames = seen.get();
    res.verified = verified.get();
    res.corrupt = corrupt.get();
    res.wrong_size = asm.ring().wrong_size_packets();
    res.stats = *asm.stats();
    res
}

/// The same, with the pixels in GPU memory. Frames to verify are copied back to
/// the CPU, which waits for the GPU.
fn gpu_worker(
    cfg: &RdmaConfig,
    sh: &Shared,
    ctr: &Counters,
    res: &mut StreamResult,
) -> std::io::Result<()> {
    let ctx = cudarc::driver::CudaContext::new(0).map_err(cuda::err)?;
    let stream = ctx.new_stream().map_err(cuda::err)?;
    let mut asm = GpuAssembler::new(RdmaRing::new(cfg)?, stream)?;

    let (mut seen, mut verified, mut corrupt) = (0u64, 0u64, 0u64);
    let mut pixels = vec![0u8; FRAME_BYTES];
    let mut sink = |f: &GpuFrame<'_>| {
        seen += 1;
        ctr.frames.store(seen, Relaxed);
        if sh.verify_every == 0 || !seen.is_multiple_of(sh.verify_every) {
            return Ok(());
        }
        f.stream.synchronize().map_err(cuda::err)?;
        // SAFETY: `data` is FRAME_BYTES long, and valid while we are in the sink
        unsafe { cudarc::driver::result::memcpy_dtoh_sync(&mut pixels, f.data) }
            .map_err(cuda::err)?;
        let payload_frame = if sh.static_payload {
            0
        } else {
            f.header.frame_number
        };
        verified += 1;
        corrupt += !frame_ok(payload_frame, f.packet_mask, &pixels) as u64;
        Ok(())
    };

    let mut slots = [0u64; POLL_BATCH];
    while !sh.stop.load(Relaxed) {
        let n = asm.ring_mut().poll(&mut slots)?;
        if n > 0 {
            sh.started.store(true, Relaxed);
            sh.last_packet_ns.store(sh.now_ns(), Relaxed);
            ctr.packets.fetch_add(n as u64, Relaxed);
        }
        for &k in &slots[..n] {
            asm.on_completion(k);
        }
        asm.process(&mut sink)?;
    }
    asm.end_acquisition(&mut sink)?;
    res.packets = asm.ring().polled();
    res.wrong_size = asm.ring().wrong_size_packets();
    res.stats = *asm.stats();
    (res.frames, res.verified, res.corrupt) = (seen, verified, corrupt);
    Ok(())
}

fn usage() -> ! {
    eprintln!(
        "usage: rx-probe --netdev IF [--port N] [--streams N] [--slots N] [--no-mirror | --cuda] [--payload-node N]\n\
         \x20               [--first-core C] [--seconds S] [--idle S]\n\
         \x20               [--verify | --verify-every N] [--static-payload]\n\
         \x20 --cuda           receive into GPU memory, and assemble frames there\n\
         \x20 --streams N      N threads on ports PORT..PORT+N-1\n\
         \x20 --payload-node N bind payload ring pages to NUMA node N (they migrate off GH200 HBM at registration)\n         \x20 --seconds S      stop after S seconds (default: run until idle or Ctrl-C)\n\
         \x20 --idle S         once traffic has started, stop after S seconds of silence (default 2)\n\
         \x20 --verify-every N check every Nth delivered frame per stream; --verify = every frame\n\
         \x20 --static-payload payload depends on packet index only (matches tx_probe --fast)"
    );
    exit(2)
}

fn main() {
    let mut cfg = RdmaConfig::default();
    let (mut seconds, mut idle) = (0.0f64, 2.0f64);
    let mut streams = 1usize;
    let mut first_core: Option<usize> = None;
    let (mut static_payload, mut verify_every) = (false, 0u64);

    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        fn num<T: std::str::FromStr>(v: Option<String>) -> T {
            v.and_then(|s| s.parse().ok()).unwrap_or_else(|| usage())
        }
        match a.as_str() {
            "--netdev" => cfg.netdev = args.next().unwrap_or_else(|| usage()),
            "--port" => cfg.udp_port = num(args.next()),
            "--streams" => streams = num(args.next()),
            "--slots" => cfg.slots = num(args.next()),
            "--no-mirror" => cfg.mirrored = false,
            "--cuda" => (cfg.payload_cuda, cfg.mirrored) = (true, false),
            "--payload-node" => cfg.payload_node = Some(num(args.next())),
            "--first-core" => first_core = Some(num(args.next())),
            "--seconds" => seconds = num(args.next()),
            "--idle" => idle = num(args.next()),
            "--verify" => verify_every = 1,
            "--verify-every" => verify_every = num(args.next()),
            "--static-payload" => static_payload = true,
            _ => usage(),
        }
    }
    if cfg.netdev.is_empty() || streams < 1 {
        usage();
    }
    unsafe {
        libc::signal(libc::SIGINT, on_signal as *const () as libc::sighandler_t);
        libc::signal(libc::SIGTERM, on_signal as *const () as libc::sighandler_t);
    }

    let sh = Arc::new(Shared {
        stop: AtomicBool::new(false),
        started: AtomicBool::new(false),
        last_packet_ns: AtomicI64::new(0),
        epoch: Instant::now(),
        static_payload,
        verify_every,
    });
    let counters: Arc<Vec<Counters>> =
        Arc::new((0..streams).map(|_| Counters::default()).collect());
    let threads: Vec<_> = (0..streams)
        .map(|s| {
            let mut c = cfg.clone();
            c.udp_port = cfg.udp_port + s as u16;
            let core = first_core.map(|f| f + s);
            let (sh, counters) = (Arc::clone(&sh), Arc::clone(&counters));
            thread::spawn(move || worker(c, core, &sh, &counters[s]))
        })
        .collect();
    println!(
        "receiving on {}: {} stream(s), ports {}..{}, {} slots each, {} ring",
        cfg.netdev,
        streams,
        cfg.udp_port,
        cfg.udp_port as usize + streams - 1,
        cfg.slots,
        match (cfg.payload_cuda, cfg.mirrored) {
            (true, _) => "GPU",
            (_, true) => "mirrored",
            _ => "plain",
        }
    );
    let _ = std::io::stdout().flush();

    let t0 = Instant::now();
    let mut last_report = t0;
    let (mut last_pk, mut peak_pps, mut peak_gbps) = (0u64, 0u64, 0f64);
    while !sh.stop.load(Relaxed) {
        thread::sleep(Duration::from_millis(50));
        let now = Instant::now();
        if SIGNALLED.load(Relaxed) {
            break;
        }
        if seconds > 0.0 && (now - t0).as_secs_f64() >= seconds {
            break;
        }
        if sh.started.load(Relaxed) {
            let quiet = (sh.now_ns() - sh.last_packet_ns.load(Relaxed)) as f64 / 1e9;
            if quiet >= idle {
                break;
            }
        }
        let dt = (now - last_report).as_secs_f64();
        if dt >= 1.0 {
            let pk: u64 = counters.iter().map(|c| c.packets.load(Relaxed)).sum();
            let fr: u64 = counters.iter().map(|c| c.frames.load(Relaxed)).sum();
            let d = pk - last_pk;
            let gbps = d as f64 * WIRE_PACKET_BYTES as f64 * 8.0 / dt / 1e9;
            println!(
                "  {:9.0} pkt/s  {:7.2} Gb/s  frames {}",
                d as f64 / dt,
                gbps,
                fr
            );
            let _ = std::io::stdout().flush();
            peak_pps = peak_pps.max((d as f64 / dt) as u64);
            peak_gbps = peak_gbps.max(gbps);
            last_pk = pk;
            last_report = now;
        }
    }
    sh.stop.store(true, Relaxed);
    let results: Vec<StreamResult> = threads.into_iter().map(|t| t.join().unwrap()).collect();

    // ---- summary
    let total = (Instant::now() - t0).as_secs_f64();
    let mut sum = AssemblerStats::default();
    let (mut packets, mut frames, mut corrupt, mut verified, mut wrong, mut bad) =
        (0, 0, 0, 0, 0, 0);
    let mut errors = false;
    for r in &results {
        if let Some(e) = &r.error {
            errors = true;
            eprintln!("stream {}: error: {e}", r.port);
        }
        packets += r.packets;
        frames += r.frames;
        corrupt += r.corrupt;
        verified += r.verified;
        wrong += r.wrong_size;
        bad += r.stats.bad_packets;
        sum.frames_in_place += r.stats.frames_in_place;
        sum.frames_repaired += r.stats.frames_repaired;
        sum.frames_incomplete += r.stats.frames_incomplete;
        sum.frames_lost += r.stats.frames_lost;
        sum.packets_dropped += r.stats.packets_dropped;
        sum.late_packets += r.stats.late_packets;
        sum.duplicate_packets += r.stats.duplicate_packets;
        sum.bytes_copied += r.stats.bytes_copied;
    }
    println!("\n--- summary ({total:.1} s, {streams} stream(s)) ---");
    println!("packets received   {packets} (wrong size: {wrong}, bad header: {bad})");
    println!("frames delivered   {frames}");
    println!("  in place         {}", sum.frames_in_place);
    println!("  repaired (copy)  {}", sum.frames_repaired);
    println!(
        "  incomplete       {} ({} packets missing)",
        sum.frames_incomplete, sum.packets_dropped
    );
    println!("frames lost        {}", sum.frames_lost);
    println!(
        "late / duplicate   {} / {}",
        sum.late_packets, sum.duplicate_packets
    );
    println!("bytes copied       {}", sum.bytes_copied);
    if streams > 1 || peak_pps > 0 {
        println!("peak rate          {peak_pps} pkt/s, {peak_gbps:.2} Gb/s (1 s windows)");
    }
    if verify_every > 0 {
        println!(
            "verification       {} ({corrupt} of {verified} sampled frames corrupt)",
            if corrupt > 0 { "FAILED" } else { "ok" }
        );
    }
    exit(if corrupt > 0 || errors { 1 } else { 0 });
}
