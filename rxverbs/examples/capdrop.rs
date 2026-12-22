//! Can a process drop CAP_NET_RAW once its rings exist, and keep receiving?
//!
//! `capdrop [--netdev IF] [--threads N] [--packets N] [--cuda] [--drop none|thread|main]`
//!
//! Each thread (UDP port 40000+i) creates a ring, optionally drops CAP_NET_RAW from its
//! own thread, proves the drop (an AF_PACKET socket must then fail with EPERM), receives
//! `--packets` packets (idle timeout 4 s), and drops the ring (teardown after the drop).
//! `--hold S` waits S seconds after teardown, so leaked kernel objects can be inspected.
//! `--drop main` drops only in the main thread, to show capabilities are per thread.
//! Run unprivileged on a binary with `setcap cap_net_raw+ep`; sender: `tx_probe --fast`.

use rxring::PacketRing;
use rxverbs::{RdmaConfig, RdmaRing};
use std::time::{Duration, Instant};

const CAP_NET_RAW: u32 = 13;

#[repr(C)]
struct Header {
    version: u32,
    pid: i32,
}
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct Data {
    effective: u32,
    permitted: u32,
    inheritable: u32,
}

/// Remove CAP_NET_RAW from the calling thread's capability sets (irreversible for it)
fn drop_net_raw() -> std::io::Result<()> {
    const V3: u32 = 0x2008_0522;
    let mut hdr = Header {
        version: V3,
        pid: 0,
    }; // pid 0 = calling thread
    let mut data = [Data::default(); 2];
    unsafe {
        if libc::syscall(libc::SYS_capget, &mut hdr, data.as_mut_ptr()) != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let bit = 1u32 << CAP_NET_RAW; // capability 13 is in the first word
        data[0].effective &= !bit;
        data[0].permitted &= !bit;
        data[0].inheritable &= !bit;
        if libc::syscall(libc::SYS_capset, &mut hdr, data.as_ptr()) != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

/// errno of opening a raw packet socket from this thread (0 = allowed)
fn raw_socket_errno() -> i32 {
    unsafe {
        let fd = libc::socket(libc::AF_PACKET, libc::SOCK_RAW, 0);
        if fd >= 0 {
            libc::close(fd);
            0
        } else {
            *libc::__errno_location()
        }
    }
}

fn run(i: usize, netdev: &str, target: u64, cuda: bool, drop_here: bool) -> Result<String, String> {
    let cfg = RdmaConfig {
        netdev: netdev.into(),
        udp_port: 40000 + i as u16,
        slots: 2048,
        mirrored: false,
        payload_cuda: cuda,
        ..Default::default()
    };
    let before = raw_socket_errno();
    let mut ring = RdmaRing::new(&cfg).map_err(|e| format!("create: {e}"))?;
    if drop_here {
        drop_net_raw().map_err(|e| format!("capset: {e}"))?;
    }
    let after = raw_socket_errno();

    let mut idx = [0u64; 64];
    let (mut got, mut last, mut quiet) = (0u64, Instant::now(), Instant::now());
    let start = Instant::now();
    while got < target && quiet.elapsed() < Duration::from_secs(4) {
        let n = ring
            .poll(&mut idx)
            .map_err(|e| format!("poll after drop: {e}"))?;
        if n > 0 {
            got += n as u64;
            ring.release(idx[n - 1] + 1);
            quiet = Instant::now();
        } else if last.elapsed() > Duration::from_millis(1) {
            last = Instant::now(); // idle
        }
    }
    let secs = start.elapsed().as_secs_f64();
    drop(ring); // teardown with the capability already gone
    Ok(format!(
        "thread {i}: raw socket errno before {before} after {after} (EPERM={}), received {got}/{target} in {secs:.1}s, ring dropped",
        libc::EPERM
    ))
}

fn main() {
    let (mut netdev, mut threads, mut packets, mut cuda, mut mode, mut hold) = (
        "ens3f0np0".to_string(),
        1usize,
        1_000_000u64,
        false,
        "thread".to_string(),
        0u64,
    );
    let mut a = std::env::args().skip(1);
    while let Some(arg) = a.next() {
        match arg.as_str() {
            "--netdev" => netdev = a.next().unwrap(),
            "--threads" => threads = a.next().unwrap().parse().unwrap(),
            "--packets" => packets = a.next().unwrap().parse().unwrap(),
            "--cuda" => cuda = true,
            "--drop" => mode = a.next().unwrap(),
            "--hold" => hold = a.next().unwrap().parse().unwrap(),
            _ => panic!("bad arg {arg}"),
        }
    }
    let drop_in_threads = mode == "thread";
    let hs: Vec<_> = (0..threads)
        .map(|i| {
            let netdev = netdev.clone();
            std::thread::spawn(move || run(i, &netdev, packets, cuda, drop_in_threads))
        })
        .collect();
    if mode == "main" {
        drop_net_raw().unwrap();
        println!("main: dropped CAP_NET_RAW in the main thread only");
    }
    let mut failed = false;
    for h in hs {
        match h.join().unwrap() {
            Ok(s) => println!("{s}"),
            Err(e) => {
                failed = true;
                println!("FAILED: {e}")
            }
        }
    }
    println!("main raw socket errno now: {}", raw_socket_errno());
    if hold > 0 {
        // rings are gone; pause so `rdma res show qp` can be checked from outside
        println!(
            "all rings dropped; holding {hold}s (pid {})",
            std::process::id()
        );
        std::thread::sleep(Duration::from_secs(hold));
    }
    std::process::exit(failed as i32);
}
