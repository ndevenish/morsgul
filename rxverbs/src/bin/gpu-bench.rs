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
use rxring::header::{FRAME_BYTES, PAYLOAD_BYTES};
use rxring::pattern::check_payload;
use rxring::SlotSource;
use rxverbs::cuda::{Handle, cuda};
use rxverbs::{RdmaConfig, RdmaRing};
use std::ffi::{CString, c_void};
use std::time::{Duration, Instant};

const PTX: &str = include_str!(concat!(env!("OUT_DIR"), "/bench.ptx"));

fn num<T: std::str::FromStr>(s: Option<String>) -> T {
    s.and_then(|s| s.parse().ok()).unwrap_or_else(|| usage())
}
fn usage() -> ! {
    eprintln!(
        "usage: gpu-bench recv --netdev IF [--port N] [--streams N] [--slots N] [--first-core C]\n\
         \x20                     [--alloc host|hbm|cuda] [--uncached] [--sample N: CPU-check every Nth packet] [--packets N per stream] [--idle S]\n\
         \x20      gpu-bench kernel [--batch N frames per launch] [--mib N buffer size] [--hbm-node N]"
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
enum Alloc { Host, Hbm, Cuda }

struct StreamResult {
    packets: u64,
    bad_words: u64,
    control_bad: u64,
    cpu_checked: u64,
    cpu_bad: u64,
    device_mem: bool,
    wrong_size: u64,
    residency: String,
    first: Option<Instant>,
    last: Option<Instant>,
}

fn recv(mut args: impl Iterator<Item = String>) {
    let mut cfg = RdmaConfig { mirrored: false, ..Default::default() };
    let (mut streams, mut first_core, mut alloc, mut packets, mut idle, mut hbm_node, mut cv, mut sample) =
        (1usize, None::<usize>, Alloc::Host, 64 * 1000u64, 2u64, 1u32, false, 100u64);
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
    println!("recv: alloc {alloc:?}, {streams} stream(s), {packets} packets each, ports {}..", cfg.udp_port);
    let handles: Vec<_> = (0..streams)
        .map(|i| {
            let mut c = cfg.clone();
            c.udp_port += i as u16;
            std::thread::spawn(move || {
                if let Some(fc) = first_core {
                    pin(fc + i);
                }
                recv_stream(c, packets, idle, cv, sample)
            })
        })
        .collect();
    let res: Vec<StreamResult> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let total: u64 = res.iter().map(|r| r.packets).sum();
    let bad: u64 = res.iter().map(|r| r.bad_words).sum();
    let t0 = res.iter().filter_map(|r| r.first).min();
    let t1 = res.iter().filter_map(|r| r.last).max();
    println!("\n--- summary ---");
    println!("packets received            {total} (wrong size {})", res.iter().map(|r| r.wrong_size).sum::<u64>());
    if let (Some(t0), Some(t1)) = (t0, t1) {
        let s = t1.duration_since(t0).as_secs_f64();
        println!("rate                        {:.1} Gb/s over {s:.2} s", total as f64 * PAYLOAD_BYTES as f64 * 8.0 / s / 1e9);
    }
    println!("ring pages on node 0 / 1      {}", res[0].residency);
    println!("payload ring is device mem  {}", res.iter().all(|r| r.device_mem));
    println!("GPU-checked bad 64-bit words {bad} (of {} words)", total * (PAYLOAD_BYTES as u64 / 8));
    let ctl: u64 = res.iter().map(|r| r.control_bad).sum();
    println!("control (unwritten slot, expect {} per stream): {}", PAYLOAD_BYTES / 8, ctl / streams.max(1) as u64);
    println!(
        "CPU check via cuMemcpyDtoH  {} packets sampled, {} bad",
        res.iter().map(|r| r.cpu_checked).sum::<u64>(),
        res.iter().map(|r| r.cpu_bad).sum::<u64>()
    );
    if bad != 0 || total == 0 {
        std::process::exit(1);
    }
}

fn kernel_args(k: Handle, grid: (u32, u32), block: u32, s: Handle, args: &mut [*mut c_void]) {
    unsafe { cuda().unwrap().launch(k, grid, block, s, args).unwrap() }
}

fn recv_stream(cfg: RdmaConfig, target: u64, idle: u64, uncached: bool, sample: u64) -> StreamResult {
    let cu = cuda().expect("cuda");
    cu.set_current().unwrap();
    let verify = cu.kernel(PTX, &CString::new(if uncached { "verify_cv" } else { "verify" }).unwrap()).expect("load kernel (was nvcc available at build time?)");
    let stream = cu.stream().unwrap();
    let mut ring = RdmaRing::new(&cfg).expect("RdmaRing::new");
    let slots = ring.slots() as u32;
    let base = ring.payload_base_ptr();
    let mut r = StreamResult {
        packets: 0, bad_words: 0, control_bad: 0, cpu_checked: 0, cpu_bad: 0,
        device_mem: cu.is_device_memory(base), wrong_size: 0, residency: String::new(), first: None, last: None,
    };

    let bad_dev = cu.alloc(8).unwrap();
    let pk_dev = cu.alloc(64 * 4).unwrap();
    cu.memset8(bad_dev, 0, 8).unwrap();
    let read_bad = |cu: &rxverbs::cuda::Cuda| {
        let mut b = [0u8; 8];
        cu.dtoh(&mut b, bad_dev).unwrap();
        u64::from_ne_bytes(b)
    };
    let run_verify = |first_slot: u64, n: usize, packets: &[u32]| {
        let bytes: Vec<u8> = packets.iter().flat_map(|p| p.to_ne_bytes()).collect();
        cu.htod(pk_dev, &bytes).unwrap();
        let (mut b, mut fs, mut rs, mut pk, mut fr, mut bd) = (base, first_slot, slots, pk_dev, 0u64, bad_dev);
        kernel_args(verify, (n as u32, 1), 256, stream, &mut [
            (&mut b as *mut u64).cast(), (&mut fs as *mut u64).cast(), (&mut rs as *mut u32).cast(),
            (&mut pk as *mut u64).cast(), (&mut fr as *mut u64).cast(), (&mut bd as *mut u64).cast(),
        ]);
        cu.stream_sync(stream).unwrap();
    };

    // Control: the last slot has not been written yet, so every word must fail.
    // (For cuda this is the 0xEE sentinel; for host/hbm, zero pages.)
    run_verify((slots - 1) as u64, 1, &[0]);
    r.control_bad = read_bad(cu);
    cu.memset8(bad_dev, 0, 8).unwrap();

    let mut idx = [0u64; 64];
    let mut last_rx = Instant::now();
    let mut pk = [0u32; 64];
    let mut cpu_buf = vec![0u8; PAYLOAD_BYTES];
    while r.packets < target {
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
        run_verify(idx[0] % slots as u64, n, &pk[..n]);
        // Sample some packets on the CPU, through a device-to-host copy
        for i in 0..n {
            if (r.packets + i as u64) % sample == 0 {
                if cfg.payload_cuda {
                    cu.dtoh(&mut cpu_buf, ring.payload_device_ptr(idx[i])).unwrap();
                } else {
                    cpu_buf.copy_from_slice(ring.payload(idx[i]));
                }
                r.cpu_checked += 1;
                r.cpu_bad += check_payload(0, pk[i], &cpu_buf).is_some() as u64;
            }
        }
        r.packets += n as u64;
        // The GPU is done with these slots; let the NIC reuse them
        ring.release(idx[n - 1] + 1);
    }
    r.bad_words = read_bad(cu);
    r.wrong_size = ring.wrong_size_packets();
    if !cfg.payload_cuda { r.residency = residency(base, slots as usize * PAYLOAD_BYTES); }
    r
}

// -------------------------------------------------------------- kernel

/// Buffer holding `n` frames in one kind of memory
struct Buf {
    ptr: u64,
    len: usize,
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
        let mr = ibv_reg_mr(pd, ptr as *mut c_void, len, ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0 as i32);
        assert!(!mr.is_null(), "ibv_reg_mr: {}", std::io::Error::last_os_error());
        // leaked on purpose: the registration lives as long as the process
    }
}

fn alloc_buf(kind: &'static str, len: usize, hbm_node: u32) -> Buf {
    let cu = cuda().unwrap();
    unsafe {
        match kind {
            "cuda" => {
                let p = cu.alloc(len).unwrap();
                cu.memset8(p, 0x55, len).unwrap();
                Buf { ptr: p, len }
            }
            _ => {
                let rw = libc::PROT_READ | libc::PROT_WRITE;
                let p = libc::mmap(std::ptr::null_mut(), len, rw, libc::MAP_PRIVATE | libc::MAP_ANONYMOUS, -1, 0);
                assert!(p != libc::MAP_FAILED);
                if kind == "hbm" {
                    let mask: u64 = 1 << hbm_node;
                    assert_eq!(libc::syscall(libc::SYS_mbind, p, len, 2, &mask as *const u64, 64usize, 0), 0, "mbind");
                }
                // Fill with varied 14-bit pixels + gain bits
                let s = std::slice::from_raw_parts_mut(p as *mut u32, len / 4);
                for (i, w) in s.iter_mut().enumerate() {
                    *w = (i as u32).wrapping_mul(0x9E3779B1);
                }
                if std::env::var_os("DEBUG_RES").is_some() { eprintln!("{kind}: after fill {}", residency(p as u64, len)); }
                pin_with_nic(p as u64, len);
                if std::env::var_os("DEBUG_RES").is_some() { eprintln!("{kind}: after pin  {}", residency(p as u64, len)); }
                Buf { ptr: p as u64, len }
            }
        }
    }
}

/// Which NUMA nodes the pages of a host buffer are on, via move_pages (no move)
fn residency(ptr: u64, len: usize) -> String {
    let n = len / 4096;
    let pages: Vec<*mut c_void> = (0..n).map(|i| (ptr as usize + i * 4096) as *mut c_void).collect();
    let mut st = vec![-1i32; n];
    unsafe { libc::syscall(libc::SYS_move_pages, 0, n, pages.as_ptr(), std::ptr::null::<i32>(), st.as_mut_ptr(), 0) };
    let c = |node: i32| st.iter().filter(|&&s| s == node).count() * 100 / n;
    format!("{}% / {}%", c(0), c(1))
}

fn kernel(mut args: impl Iterator<Item = String>) {
    let (mut batch, mut mib, mut hbm_node) = (1usize, 512usize, 1u32);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--batch" => batch = num(args.next()),
            "--mib" => mib = num(args.next()),
            "--hbm-node" => hbm_node = num(args.next()),
            _ => usage(),
        }
    }
    let cu = cuda().expect("cuda");
    cu.set_current().unwrap();
    let correct = cu.kernel(PTX, &CString::new("correct").unwrap()).expect("load kernel");
    let (s_copy, s_run) = (cu.stream().unwrap(), cu.stream().unwrap());
    let total = mib << 20;
    let nframes = total / FRAME_BYTES / batch * batch;
    let ped = cu.alloc(FRAME_BYTES).unwrap();
    cu.memset8(ped, 3, FRAME_BYTES).unwrap();
    const STAGES: usize = 4;
    let out = cu.alloc(2 * FRAME_BYTES * batch).unwrap();
    let stage_len = FRAME_BYTES * batch;
    let stage = cu.alloc(STAGES * stage_len).unwrap();
    let copied: Vec<Handle> = (0..STAGES).map(|_| cu.event().unwrap()).collect();
    let done: Vec<Handle> = (0..STAGES).map(|_| cu.event().unwrap()).collect();
    println!(
        "{} MiB of frames ({} frames of {} KiB, {batch} per launch), pedestal and output in HBM",
        nframes * FRAME_BYTES >> 20, nframes, FRAME_BYTES >> 10
    );
    println!(
        "{:<6} {:<8} {:>10} {:>10} {:>12} {:>14}  {}",
        "memory", "access", "cold GB/s", "warm GB/s", "frames/s", "latency/launch", "pages on node 0/1 after"
    );

    let launch = |src: u64, s: Handle| {
        let (mut i, mut p, mut o) = (src, ped, out);
        kernel_args(correct, ((FRAME_BYTES / 16 / 256) as u32, batch as u32), 256, s, &mut [
            (&mut i as *mut u64).cast(), (&mut p as *mut u64).cast(), (&mut o as *mut u64).cast(),
        ]);
    };

    launch(stage, s_run); // load the kernel before timing
    cu.sync().unwrap();
    for kind in ["host", "cuda"] {
        let buf = alloc_buf(kind, nframes * FRAME_BYTES, hbm_node);
        for access in ["direct", "copy"] {
            if kind == "cuda" && access == "copy" {
                continue; // already in HBM
            }
            let run = |count: usize| {
                // `count` launches over the buffer, in order
                for l in 0..count {
                    let src = buf.ptr + ((l % (nframes / batch)) * stage_len) as u64;
                    if access == "direct" {
                        launch(src, s_run);
                    } else {
                        let st = l % STAGES;
                        let dst = stage + (st * stage_len) as u64;
                        if l >= STAGES {
                            cu.stream_wait(s_copy, done[st]).unwrap(); // stage free again
                        }
                        unsafe { cu.htod_async(dst, src as *const u8, stage_len, s_copy).unwrap() };
                        cu.event_record(copied[st], s_copy).unwrap();
                        cu.stream_wait(s_run, copied[st]).unwrap();
                        launch(dst, s_run);
                        cu.event_record(done[st], s_run).unwrap();
                    }
                }
                cu.sync().unwrap();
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
                kind, access,
                (launches * batch * FRAME_BYTES) as f64 / cold / 1e9,
                frames * FRAME_BYTES as f64 / secs / 1e9, frames / secs, lat.as_secs_f64() * 1e6,
                if kind == "cuda" { "(cuMemAlloc)".to_string() } else { residency(buf.ptr, buf.len) }
            );
        }
    }
}
