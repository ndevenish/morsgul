//! Does the NIC really write into CUDA memory, and what does the choice of
//! receive-buffer location cost a GPU kernel?
//!
//!   sudo gpu-bench recv --netdev ens3f0np0 --alloc cuda --streams 9 --first-core 8 --packets 2560000
//!   gpu-bench kernel [--batch N] [--mib 512]
//!
//! `recv`: raw-packet receive ring per stream (as rx-probe), payload ring in
//! host memory (`--alloc host`), NUMA node 1 / HBM (`--alloc hbm`) or
//! `cuMemAlloc` memory registered as a dma-buf (`--alloc cuda`). Every received
//! packet is checked on the GPU against the payload pattern (needs the sender
//! run as `tx_probe --fast`, static payload). With `cuda` the ring is
//! pre-filled with a 0xEE sentinel, a control kernel run shows an unwritten slot
//! fails the check, and a sample is also copied to the CPU with cuMemcpyDtoH.
//!
//! `kernel`: no NIC. Times a stand-in correction kernel on frames (64 packets,
//! 512 KiB) held in each kind of memory, reading them in place or after a copy
//! into HBM.
use rxring::header::{FRAME_BYTES, PACKETS_PER_FRAME, PAYLOAD_BYTES};
use rxring::pattern::check_payload;
use rxring::{PacketRing, SlotSource};
use rxverbs::cuda::cudarc::driver::{
    CudaContext, CudaEvent, CudaFunction, CudaSlice, CudaStream, DevicePtr, DeviceRepr,
    LaunchConfig, PushKernelArg, result as cu_result,
};
use rxverbs::cuda::cudarc::nvrtc::Ptx;
use rxverbs::cuda::{err, is_device_memory};
use rxverbs::{RdmaConfig, RdmaRing};
use std::collections::VecDeque;
use std::ffi::c_void;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PTX: &str = include_str!(concat!(env!("OUT_DIR"), "/bench.ptx"));

fn num<T: std::str::FromStr>(s: Option<String>) -> T {
    s.and_then(|s| s.parse().ok()).unwrap_or_else(|| usage())
}
fn usage() -> ! {
    eprintln!(
        "usage: gpu-bench recv --netdev IF [--port N] [--streams N] [--slots N] [--first-core C]\n\
         \x20                     [--alloc host|hbm|cuda] [--uncached] [--sample N: CPU-check every Nth packet]\n\
         \x20                     [--correct: run morgul's correction kernel on every received frame]\n\
         \x20                     [--no-verify: skip the per-packet GPU pattern check (CPU sample still runs)] [--packets N per stream] [--idle S]\n\
         \x20      gpu-bench kernel [--kernel real|standin] [--gpu-streams N] [--batch N (standin)] [--mib N buffer size]"
    );
    std::process::exit(2)
}
fn pin(core: usize) {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(core, &mut set);
        libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set);
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("recv") => recv(args),
        Some("kernel") => kernel(args),
        _ => usage(),
    }
}

// ---------------------------------------------------------------- recv

#[derive(Clone, Copy, PartialEq, Debug)]
enum Alloc {
    Host,
    Hbm,
    Cuda,
}

struct StreamResult {
    packets: u64,
    bad_words: u64,
    control_bad: u64,
    cpu_checked: u64,
    cpu_bad: u64,
    device_mem: bool,
    wrong_size: u64,
    residency: String,
    corrected: u64,
    max_inflight: usize,
    lat_sum: f64,
    lat_max: f64,
    first: Option<Instant>,
    last: Option<Instant>,
}

fn recv(mut args: impl Iterator<Item = String>) {
    let mut cfg = RdmaConfig {
        mirrored: false,
        ..Default::default()
    };
    let (
        mut streams,
        mut first_core,
        mut alloc,
        mut packets,
        mut idle,
        mut hbm_node,
        mut cv,
        mut sample,
        mut correct,
        mut no_verify,
    ) = (
        1usize,
        None::<usize>,
        Alloc::Host,
        64 * 1000u64,
        2u64,
        1u32,
        false,
        100u64,
        false,
        false,
    );
    while let Some(a) = args.next() {
        match a.as_str() {
            "--netdev" => cfg.netdev = args.next().unwrap_or_else(|| usage()),
            "--port" => cfg.udp_port = num(args.next()),
            "--streams" => streams = num(args.next()),
            "--slots" => cfg.slots = num(args.next()),
            "--first-core" => first_core = Some(num(args.next())),
            "--packets" => packets = num(args.next()),
            "--idle" => idle = num(args.next()),
            "--hbm-node" => hbm_node = num(args.next()),
            "--uncached" => cv = true,
            "--sample" => sample = num(args.next()),
            "--correct" => correct = true,
            "--no-verify" => no_verify = true,
            "--alloc" => {
                alloc = match args.next().as_deref() {
                    Some("host") => Alloc::Host,
                    Some("hbm") => Alloc::Hbm,
                    Some("cuda") => Alloc::Cuda,
                    _ => usage(),
                }
            }
            _ => usage(),
        }
    }
    if cfg.netdev.is_empty() {
        usage();
    }
    match alloc {
        Alloc::Host => {}
        Alloc::Hbm => cfg.payload_node = Some(hbm_node),
        Alloc::Cuda => cfg.payload_cuda = true,
    }
    println!(
        "recv: alloc {alloc:?}, {streams} stream(s), {packets} packets each, ports {}..",
        cfg.udp_port
    );
    let handles: Vec<_> = (0..streams)
        .map(|i| {
            let mut c = cfg.clone();
            c.udp_port += i as u16;
            std::thread::spawn(move || {
                if let Some(fc) = first_core {
                    pin(fc + i);
                }
                recv_stream(c, packets, idle, cv, sample, correct, no_verify)
            })
        })
        .collect();
    let res: Vec<StreamResult> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let total: u64 = res.iter().map(|r| r.packets).sum();
    let bad: u64 = res.iter().map(|r| r.bad_words).sum();
    let t0 = res.iter().filter_map(|r| r.first).min();
    let t1 = res.iter().filter_map(|r| r.last).max();
    println!("\n--- summary ---");
    println!(
        "packets received            {total} (wrong size {})",
        res.iter().map(|r| r.wrong_size).sum::<u64>()
    );
    if let (Some(t0), Some(t1)) = (t0, t1) {
        let s = t1.duration_since(t0).as_secs_f64();
        println!(
            "rate                        {:.1} Gb/s over {s:.2} s",
            total as f64 * PAYLOAD_BYTES as f64 * 8.0 / s / 1e9
        );
    }
    println!("ring pages on node 0 / 1      {}", res[0].residency);
    let corrected: u64 = res.iter().map(|r| r.corrected).sum();
    if corrected > 0 {
        let lat: f64 = res.iter().map(|r| r.lat_sum).sum::<f64>() / corrected as f64;
        println!(
            "frames corrected (morgul)   {corrected}; max frames in flight per stream {}; launch-to-release latency avg {:.0} us, max {:.0} us",
            res.iter().map(|r| r.max_inflight).max().unwrap_or(0),
            lat * 1e6,
            res.iter().map(|r| r.lat_max).fold(0.0, f64::max) * 1e6
        );
    }
    println!(
        "payload ring is device mem  {}",
        res.iter().all(|r| r.device_mem)
    );
    println!(
        "GPU-checked bad 64-bit words {bad} (of {} words)",
        total * (PAYLOAD_BYTES as u64 / 8)
    );
    let ctl: u64 = res.iter().map(|r| r.control_bad).sum();
    println!(
        "control (unwritten slot, expect {} per stream): {}",
        PAYLOAD_BYTES / 8,
        ctl / streams.max(1) as u64
    );
    println!(
        "CPU check via cuMemcpyDtoH  {} packets sampled, {} bad",
        res.iter().map(|r| r.cpu_checked).sum::<u64>(),
        res.iter().map(|r| r.cpu_bad).sum::<u64>()
    );
    if bad != 0 || total == 0 {
        std::process::exit(1);
    }
}

fn load(ctx: &Arc<CudaContext>, name: &str) -> CudaFunction {
    ctx.load_module(Ptx::from_src(PTX))
        .expect("load PTX (was nvcc available at build time?)")
        .load_function(name)
        .unwrap()
}

fn recv_stream(
    cfg: RdmaConfig,
    target: u64,
    idle: u64,
    uncached: bool,
    sample: u64,
    correct: bool,
    no_verify: bool,
) -> StreamResult {
    let ctx = CudaContext::new(0).map_err(err).expect("cuda");
    let verify = load(&ctx, if uncached { "verify_cv" } else { "verify" });
    let stream = ctx.new_stream().unwrap();
    let mut ring = RdmaRing::new(&cfg).expect("RdmaRing::new");
    let slots = ring.slots() as u32;
    let base = ring.payload_base_ptr();
    let mut r = StreamResult {
        packets: 0,
        bad_words: 0,
        control_bad: 0,
        cpu_checked: 0,
        cpu_bad: 0,
        device_mem: is_device_memory(base),
        wrong_size: 0,
        residency: String::new(),
        corrected: 0,
        max_inflight: 0,
        lat_sum: 0.0,
        lat_max: 0.0,
        first: None,
        last: None,
    };

    let mut bad_dev: CudaSlice<u64> = stream.alloc_zeros(1).unwrap();
    let mut pk_dev: CudaSlice<u32> = stream.alloc_zeros(64).unwrap();
    let read_bad = |bad: &CudaSlice<u64>| stream.clone_dtoh(bad).unwrap()[0];
    let run_verify =
        |bad: &CudaSlice<u64>, pk_dev: &mut CudaSlice<u32>, first_slot: u64, packets: &[u32]| {
            stream.memcpy_htod(packets, pk_dev).unwrap();
            let (n, frame) = (packets.len() as u32, 0u64);
            let mut b = stream.launch_builder(&verify);
            b.arg(&base)
                .arg(&first_slot)
                .arg(&slots)
                .arg(&*pk_dev)
                .arg(&frame)
                .arg(bad);
            unsafe {
                b.launch(LaunchConfig {
                    grid_dim: (n, 1, 1),
                    block_dim: (256, 1, 1),
                    shared_mem_bytes: 0,
                })
                .unwrap()
            };
            stream.synchronize().unwrap();
        };

    // Control: the last slot has not been written yet, so every word must fail.
    // (For cuda this is the 0xEE sentinel; for host/hbm, zero pages.)
    run_verify(&bad_dev, &mut pk_dev, (slots - 1) as u64, &[0]);
    r.control_bad = read_bad(&bad_dev);
    stream.memset_zeros(&mut bad_dev).unwrap();

    // Optional: morgul's correction kernel on each complete frame (64 consecutive
    // slots, packets 0..=63). Slots are released only once its kernel has finished.
    let cstream = ctx.new_stream().unwrap();
    let correct_fn = correct.then(|| load(&ctx, "jungfrau_image_corrections"));
    let calib = correct.then(|| make_calib(&cstream));
    let (_out_keep, out_dev) = dev_alloc(&cstream, FRAME_BYTES, 0);
    let mut inflight: VecDeque<(CudaEvent, u64, Instant)> = VecDeque::new();
    let mut frame_first: Option<u64> = None;

    let mut idx = [0u64; 64];
    let mut last_rx = Instant::now();
    let mut pk = [0u32; 64];
    let mut cpu_buf = vec![0u8; PAYLOAD_BYTES];
    loop {
        // Release the slots of corrected frames
        while let Some((ev, upto, t0)) = inflight.front() {
            if !ev.is_complete() {
                break;
            }
            let lat = t0.elapsed().as_secs_f64();
            r.lat_sum += lat;
            r.lat_max = r.lat_max.max(lat);
            ring.release(*upto);
            inflight.pop_front();
        }
        if r.packets >= target && inflight.is_empty() {
            break;
        }
        if r.packets >= target {
            std::hint::spin_loop();
            continue;
        }
        let n = ring.poll(&mut idx).expect("poll");
        if n == 0 {
            if r.packets > 0 && last_rx.elapsed() > Duration::from_secs(idle) {
                break;
            }
            std::hint::spin_loop();
            continue;
        }
        let now = Instant::now();
        r.first.get_or_insert(now);
        r.last = Some(now);
        last_rx = now;
        for i in 0..n {
            pk[i] = ring.header(idx[i]).packet_number;
        }
        // Slots idx[0..n] are consecutive (in-order consumption)
        if !no_verify {
            run_verify(&bad_dev, &mut pk_dev, idx[0] % slots as u64, &pk[..n]);
        }
        // Sample some packets on the CPU, through a device-to-host copy
        for i in 0..n {
            if (r.packets + i as u64).is_multiple_of(sample) {
                if cfg.payload_cuda {
                    unsafe {
                        cu_result::memcpy_dtoh_sync(&mut cpu_buf, ring.payload_device_ptr(idx[i]))
                            .unwrap()
                    };
                } else {
                    cpu_buf.copy_from_slice(ring.payload(idx[i]));
                }
                r.cpu_checked += 1;
                r.cpu_bad += check_payload(0, pk[i], &cpu_buf).is_some() as u64;
            }
        }
        r.packets += n as u64;
        if let (Some(f), Some(calib)) = (&correct_fn, &calib) {
            for i in 0..n {
                if pk[i] == 0 {
                    frame_first = Some(idx[i]);
                } else if pk[i] as usize == PACKETS_PER_FRAME - 1
                    && let Some(first) = frame_first.take().filter(|&fst| fst + 63 == idx[i])
                    && (first % slots as u64) as usize + PACKETS_PER_FRAME <= slots as usize
                {
                    let t_launch = Instant::now();
                    launch_correct(&cstream, f, calib, ring.payload_device_ptr(first), out_dev);
                    let ev = cstream.record_event(None).unwrap();
                    inflight.push_back((ev, idx[i] + 1, t_launch));
                    r.corrected += 1;
                    r.max_inflight = r.max_inflight.max(inflight.len());
                }
            }
        } else {
            // The GPU is done with these slots; let the NIC reuse them
            ring.release(idx[n - 1] + 1);
        }
    }
    r.bad_words = read_bad(&bad_dev);
    r.wrong_size = ring.wrong_size_packets();
    if !cfg.payload_cuda {
        r.residency = residency(base, slots as usize * PAYLOAD_BYTES);
    }
    r
}

// -------------------------------------------------------------- kernel

/// 3 device pointers, the layout of morgul's `std::array<T *, 3>` kernel arguments
#[repr(C)]
#[derive(Clone, Copy)]
struct Ptrs3([u64; 3]);
// SAFETY: plain data passed by value to the kernel
unsafe impl DeviceRepr for Ptrs3 {}

const HM_WIDTH: usize = 1024;
const HM_HEIGHT: usize = 256;
const HM_PIXELS: usize = HM_WIDTH * HM_HEIGHT;
const _: () = assert!(HM_PIXELS * 2 == FRAME_BYTES);

// Deterministic stand-ins for the gain (double) and pedestal (float) maps
fn gain_at(mode: usize, i: usize) -> f64 {
    1.0 + ((i * 7 + mode * 13) % 10) as f64 * 0.1
}
fn ped_at(mode: usize, i: usize) -> f32 {
    100.0 + ((i * 5 + mode * 31) % 200) as f32
}

/// Gain and pedestal maps for the 3 gain modes on the device
struct Calib {
    gains: Ptrs3,
    peds: Ptrs3,
    _keep: (Vec<CudaSlice<f64>>, Vec<CudaSlice<f32>>),
}

fn make_calib(stream: &Arc<CudaStream>) -> Calib {
    let (mut gains, mut peds) = ([0u64; 3], [0u64; 3]);
    let (mut gk, mut pk) = (Vec::new(), Vec::new());
    for m in 0..3 {
        let g: Vec<f64> = (0..HM_PIXELS).map(|i| gain_at(m, i)).collect();
        let p: Vec<f32> = (0..HM_PIXELS).map(|i| ped_at(m, i)).collect();
        let (gd, pd) = (
            stream.clone_htod(&g).unwrap(),
            stream.clone_htod(&p).unwrap(),
        );
        gains[m] = {
            let (x, guard) = gd.device_ptr(stream);
            drop(guard);
            x
        };
        peds[m] = {
            let (x, guard) = pd.device_ptr(stream);
            drop(guard);
            x
        };
        gk.push(gd);
        pk.push(pd);
    }
    stream.synchronize().unwrap();
    Calib {
        gains: Ptrs3(gains),
        peds: Ptrs3(peds),
        _keep: (gk, pk),
    }
}

/// morgul's launch: grid (HM_WIDTH/32, HM_HEIGHT/32), block (32, 32), one half module
fn launch_correct(stream: &Arc<CudaStream>, f: &CudaFunction, c: &Calib, src: u64, out: u64) {
    let energy_kev = 1.0f32;
    let mut b = stream.launch_builder(f);
    b.arg(&c.gains)
        .arg(&c.peds)
        .arg(&src)
        .arg(&out)
        .arg(&energy_kev);
    let cfg = LaunchConfig {
        grid_dim: ((HM_WIDTH / 32) as u32, (HM_HEIGHT / 32) as u32, 1),
        block_dim: (32, 32, 1),
        shared_mem_bytes: 0,
    };
    unsafe { b.launch(cfg).unwrap() };
}

/// CPU version of the same correction, to check the GPU output
fn cpu_correct(raw: &[u16]) -> Vec<u16> {
    let mut out = vec![0u16; HM_PIXELS];
    for y in 0..HM_HEIGHT {
        for x in 0..HM_WIDTH {
            let idx = y * HM_WIDTH + x;
            let mut mode = (raw[idx] >> 14) as usize;
            let value = (raw[idx] & 0x3fff) as f32;
            if mode == 3 {
                mode = 2;
            }
            let q = ((value - ped_at(mode, idx)) as f64) / (gain_at(mode, idx) * 1.0f32 as f64);
            out[(HM_HEIGHT - 1 - y) * HM_WIDTH + x] = (q as f32).round_ties_even() as u16;
        }
    }
    out
}

/// The test frames' raw content: pixel `i` of the whole buffer
fn raw_pixel(i: usize) -> u16 {
    ((i / 2) as u32)
        .wrapping_mul(0x9E3779B1)
        .wrapping_shr(16 * (i as u32 % 2)) as u16
}

/// Buffer holding `n` frames in one kind of memory
struct Buf {
    ptr: u64,
    len: usize,
    _keep: Option<CudaSlice<u8>>,
}

/// GPU allocation filled with `byte`, and its device address
fn dev_alloc(stream: &Arc<CudaStream>, len: usize, byte: u8) -> (CudaSlice<u8>, u64) {
    let s = stream.alloc_zeros::<u8>(len).unwrap();
    let (p, g) = s.device_ptr(stream);
    unsafe { cu_result::memset_d8_sync(p, byte, len).unwrap() };
    drop(g);
    (s, p)
}

/// Pin host buffers the way the receive ring is pinned: by registering them with
/// an RDMA device. (Unpinned, the driver migrates GPU-read host pages to HBM.)
fn pin_with_nic(ptr: u64, len: usize) {
    use rxverbs::sys::*;
    unsafe {
        let mut n = 0;
        let list = ibv_get_device_list(&mut n);
        assert!(!list.is_null() && n > 0, "no RDMA device");
        let ctx = ibv_open_device(*list);
        let pd = ibv_alloc_pd(ctx);
        let mr = ibv_reg_mr(
            pd,
            ptr as *mut c_void,
            len,
            ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0 as i32,
        );
        assert!(
            !mr.is_null(),
            "ibv_reg_mr: {}",
            std::io::Error::last_os_error()
        );
        // leaked on purpose: the registration lives as long as the process
    }
}

fn alloc_buf(stream: &Arc<CudaStream>, kind: &'static str, len: usize, hbm_node: u32) -> Buf {
    unsafe {
        match kind {
            "cuda" => {
                let (s, p) = dev_alloc(stream, len, 0x55);
                Buf {
                    ptr: p,
                    len,
                    _keep: Some(s),
                }
            }
            _ => {
                let rw = libc::PROT_READ | libc::PROT_WRITE;
                let p = libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    rw,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                );
                assert!(p != libc::MAP_FAILED);
                if kind == "hbm" {
                    let mask: u64 = 1 << hbm_node;
                    assert_eq!(
                        libc::syscall(libc::SYS_mbind, p, len, 2, &mask as *const u64, 64usize, 0),
                        0,
                        "mbind"
                    );
                }
                // Fill with varied 14-bit pixels + gain bits
                let s = std::slice::from_raw_parts_mut(p as *mut u32, len / 4);
                for (i, w) in s.iter_mut().enumerate() {
                    *w = (i as u32).wrapping_mul(0x9E3779B1);
                }
                if std::env::var_os("DEBUG_RES").is_some() {
                    eprintln!("{kind}: after fill {}", residency(p as u64, len));
                }
                pin_with_nic(p as u64, len);
                if std::env::var_os("DEBUG_RES").is_some() {
                    eprintln!("{kind}: after pin  {}", residency(p as u64, len));
                }
                Buf {
                    ptr: p as u64,
                    len,
                    _keep: None,
                }
            }
        }
    }
}

/// Which NUMA nodes the pages of a host buffer are on, via move_pages (no move)
fn residency(ptr: u64, len: usize) -> String {
    let n = len / 4096;
    let pages: Vec<*mut c_void> = (0..n)
        .map(|i| (ptr as usize + i * 4096) as *mut c_void)
        .collect();
    let mut st = vec![-1i32; n];
    unsafe {
        libc::syscall(
            libc::SYS_move_pages,
            0,
            n,
            pages.as_ptr(),
            std::ptr::null::<i32>(),
            st.as_mut_ptr(),
            0,
        )
    };
    let c = |node: i32| st.iter().filter(|&&s| s == node).count() * 100 / n;
    format!("{}% / {}%", c(0), c(1))
}

/// morgul's correction kernel, one frame (one half module) per launch, frames
/// spread over `nstreams` CUDA streams like live.cxx's per-stream handlers
fn kernel_real(mib: usize, nstreams: usize, hbm_node: u32) {
    let ctx = CudaContext::new(0).map_err(err).expect("cuda");
    let f = load(&ctx, "jungfrau_image_corrections");
    let streams: Vec<Arc<CudaStream>> = (0..nstreams).map(|_| ctx.new_stream().unwrap()).collect();
    let calib = make_calib(&streams[0]);
    let nframes = (mib << 20) / FRAME_BYTES;
    let per: Vec<_> = streams
        .iter()
        .map(|s| (dev_alloc(s, FRAME_BYTES, 0), dev_alloc(s, FRAME_BYTES, 0)))
        .collect();
    let (outs, stages): (Vec<u64>, Vec<u64>) =
        per.iter().map(|((_, o), (_, st))| (*o, *st)).unzip();
    println!(
        "morgul jungfrau_image_corrections, {} frames of {} KiB (one half module each), {nstreams} stream(s), one frame per launch",
        nframes,
        FRAME_BYTES >> 10
    );
    println!(
        "{:<6} {:<8} {:>10} {:>10} {:>10} {:>14}  {:<8} pages on node 0/1 after",
        "memory", "access", "cold GB/s", "warm GB/s", "frames/s", "latency/frame", "output"
    );
    // Expected corrected output of frame 0 and of the last frame, computed on the CPU
    let raw_of = |frame: usize| -> Vec<u16> {
        (0..HM_PIXELS)
            .map(|p| raw_pixel(frame * HM_PIXELS + p))
            .collect()
    };
    let expect = [
        (0usize, cpu_correct(&raw_of(0))),
        (nframes - 1, cpu_correct(&raw_of(nframes - 1))),
    ];

    for kind in ["host", "cuda"] {
        let len = nframes * FRAME_BYTES;
        let buf = alloc_buf(&streams[0], kind, len, hbm_node);
        if kind == "cuda" {
            // same content as the host buffer
            const CHUNK: usize = 16 << 20;
            let mut chunk = vec![0u32; CHUNK / 4];
            for off in (0..len).step_by(CHUNK) {
                for (i, w) in chunk.iter_mut().enumerate() {
                    *w = ((off / 4 + i) as u32).wrapping_mul(0x9E3779B1);
                }
                unsafe { cu_result::memcpy_htod_sync(buf.ptr + off as u64, &chunk).unwrap() };
            }
        }
        for access in ["direct", "copy"] {
            let copy = access == "copy";
            if kind == "cuda" && copy {
                continue;
            }
            let frame_src = |fidx: usize| buf.ptr + (fidx * FRAME_BYTES) as u64;
            let run_one = |l: usize, fidx: usize| {
                let si = l % nstreams;
                let s = &streams[si];
                let src = if copy {
                    let host = unsafe {
                        std::slice::from_raw_parts(frame_src(fidx) as *const u8, FRAME_BYTES)
                    };
                    unsafe {
                        cu_result::memcpy_htod_async(stages[si], host, s.cu_stream()).unwrap()
                    };
                    stages[si]
                } else {
                    frame_src(fidx)
                };
                launch_correct(s, &f, &calib, src, outs[si]);
            };
            let run = |count: usize| {
                for l in 0..count {
                    run_one(l, l % nframes);
                }
                ctx.synchronize().unwrap();
            };
            let t = Instant::now();
            run(nframes); // cold: first pass over this buffer
            let cold = t.elapsed().as_secs_f64();
            let mut best = f64::MAX;
            for _ in 0..5 {
                let t = Instant::now();
                run(nframes * 2);
                best = best.min(t.elapsed().as_secs_f64());
            }
            let t = Instant::now();
            for i in 0..200 {
                run_one(0, i % nframes);
                streams[0].synchronize().unwrap();
            }
            let lat = t.elapsed().as_secs_f64() / 200.0;
            // Correctness: frame 0 and the last frame, each on stream 0
            let mut ok = true;
            for (fidx, want) in &expect {
                run_one(0, *fidx);
                streams[0].synchronize().unwrap();
                let mut got = vec![0u8; FRAME_BYTES];
                unsafe { cu_result::memcpy_dtoh_sync(&mut got, outs[0]).unwrap() };
                let got16: Vec<u16> = got
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|b| u16::from_ne_bytes([b[0], b[1]]))
                    .collect();
                ok &= &got16 == want;
            }
            let frames = (nframes * 2) as f64;
            println!(
                "{:<6} {:<8} {:>10.1} {:>10.1} {:>10.0} {:>12.1} us  {:<8} {}",
                kind,
                access,
                (nframes * FRAME_BYTES) as f64 / cold / 1e9,
                frames * FRAME_BYTES as f64 / best / 1e9,
                frames / best,
                lat * 1e6,
                if ok { "matches CPU" } else { "MISMATCH" },
                if kind == "cuda" {
                    "(cuMemAlloc)".to_string()
                } else {
                    residency(buf.ptr, buf.len)
                }
            );
        }
    }
}

fn kernel(mut args: impl Iterator<Item = String>) {
    let (mut batch, mut mib, mut hbm_node, mut real, mut gpu_streams) =
        (1usize, 512usize, 1u32, true, 1usize);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--kernel" => {
                real = match args.next().as_deref() {
                    Some("real") => true,
                    Some("standin") => false,
                    _ => usage(),
                }
            }
            "--gpu-streams" => gpu_streams = num(args.next()),
            "--batch" => batch = num(args.next()),
            "--mib" => mib = num(args.next()),
            "--hbm-node" => hbm_node = num(args.next()),
            _ => usage(),
        }
    }
    if real {
        return kernel_real(mib, gpu_streams, hbm_node);
    }
    let ctx = CudaContext::new(0).map_err(err).expect("cuda");
    let correct = load(&ctx, "correct");
    let (s_copy, s_run) = (ctx.new_stream().unwrap(), ctx.new_stream().unwrap());
    let total = mib << 20;
    let nframes = total / FRAME_BYTES / batch * batch;
    let (_ped_keep, ped) = dev_alloc(&s_run, FRAME_BYTES, 3);
    const STAGES: usize = 4;
    let (_out_keep, out) = dev_alloc(&s_run, 2 * FRAME_BYTES * batch, 0);
    let stage_len = FRAME_BYTES * batch;
    let (_stage_keep, stage) = dev_alloc(&s_run, STAGES * stage_len, 0);
    let copied: Vec<CudaEvent> = (0..STAGES).map(|_| ctx.new_event(None).unwrap()).collect();
    let done: Vec<CudaEvent> = (0..STAGES).map(|_| ctx.new_event(None).unwrap()).collect();
    println!(
        "{} MiB of frames ({} frames of {} KiB, {batch} per launch), pedestal and output in HBM",
        (nframes * FRAME_BYTES) >> 20,
        nframes,
        FRAME_BYTES >> 10
    );
    println!(
        "{:<6} {:<8} {:>10} {:>10} {:>12} {:>14}  pages on node 0/1 after",
        "memory", "access", "cold GB/s", "warm GB/s", "frames/s", "latency/launch"
    );

    let launch = |src: u64, s: &Arc<CudaStream>| {
        let mut b = s.launch_builder(&correct);
        b.arg(&src).arg(&ped).arg(&out);
        let cfg = LaunchConfig {
            grid_dim: ((FRAME_BYTES / 16 / 256) as u32, batch as u32, 1),
            block_dim: (256, 1, 1),
            shared_mem_bytes: 0,
        };
        unsafe { b.launch(cfg).unwrap() };
    };

    launch(stage, &s_run); // load the kernel before timing
    ctx.synchronize().unwrap();
    for kind in ["host", "cuda"] {
        let buf = alloc_buf(&s_run, kind, nframes * FRAME_BYTES, hbm_node);
        for access in ["direct", "copy"] {
            if kind == "cuda" && access == "copy" {
                continue; // already in HBM
            }
            let run = |count: usize| {
                // `count` launches over the buffer, in order
                for l in 0..count {
                    let src = buf.ptr + ((l % (nframes / batch)) * stage_len) as u64;
                    if access == "direct" {
                        launch(src, &s_run);
                    } else {
                        let st = l % STAGES;
                        let dst = stage + (st * stage_len) as u64;
                        if l >= STAGES {
                            s_copy.wait(&done[st]).unwrap(); // stage free again
                        }
                        unsafe {
                            let host = std::slice::from_raw_parts(src as *const u8, stage_len);
                            cu_result::memcpy_htod_async(dst, host, s_copy.cu_stream()).unwrap()
                        };
                        copied[st].record(&s_copy).unwrap();
                        s_run.wait(&copied[st]).unwrap();
                        launch(dst, &s_run);
                        done[st].record(&s_run).unwrap();
                    }
                }
                ctx.synchronize().unwrap();
            };
            let launches = nframes / batch;
            // Cold: first pass over this buffer. (The first call of any
            // kernel also pays for loading it, so this is a lower bound.)
            let t = Instant::now();
            run(launches);
            let cold = t.elapsed().as_secs_f64();
            let mut best = Duration::MAX;
            for _ in 0..5 {
                let t = Instant::now();
                run(launches * 2);
                best = best.min(t.elapsed());
            }
            let secs = best.as_secs_f64();
            let frames = (launches * 2 * batch) as f64;
            // Latency of one launch in isolation (copy included for `copy`)
            let t = Instant::now();
            for _ in 0..200 {
                run(1);
            }
            let lat = t.elapsed() / 200;
            println!(
                "{:<6} {:<8} {:>10.1} {:>10.1} {:>12.0} {:>12.1} us  {}",
                kind,
                access,
                (launches * batch * FRAME_BYTES) as f64 / cold / 1e9,
                frames * FRAME_BYTES as f64 / secs / 1e9,
                frames / secs,
                lat.as_secs_f64() * 1e6,
                if kind == "cuda" {
                    "(cuMemAlloc)".to_string()
                } else {
                    residency(buf.ptr, buf.len)
                }
            );
        }
    }
}
