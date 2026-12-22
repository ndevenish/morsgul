//! Run a scenario through the *software* model and print the same summary as
//! rxproto's C++ `model_probe` (and `rx_probe`), so results can be diffed.
//!
//!   model-probe --frames 300 --seed 7 --drop 0.01 --swap 0.02 [--no-mirror] [--slots N]

use std::process::exit;

use rxring::header::PAYLOAD_BYTES;
use rxring::pattern::{fill_payload, make_header};
use rxring::scenario::{Fault, ScenarioConfig, generate};
use rxring::{Assembler, Frame, LandingRing};

fn main() {
    let mut sc = ScenarioConfig::default();
    let mut slots = 2048usize;
    let mut mirrored = true;

    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut value = || -> String {
            args.next().unwrap_or_else(|| {
                eprintln!("missing value for {a}");
                exit(2)
            })
        };
        fn num<T: std::str::FromStr>(s: String) -> T {
            s.parse().unwrap_or_else(|_| {
                eprintln!("bad number {s}");
                exit(2)
            })
        }
        match a.as_str() {
            "--frames" => sc.frames = num(value()),
            "--first-frame" => sc.first_frame = num(value()),
            "--seed" => sc.seed = num(value()),
            "--drop" => sc.drop_prob = num(value()),
            "--swap" => sc.swap_prob = num(value()),
            "--slots" => slots = num(value()),
            "--no-mirror" => mirrored = false,
            _ => {
                eprintln!("unknown argument {a}");
                exit(2)
            }
        }
    }

    let arrivals = generate(&sc);
    let mut asm = Assembler::new(LandingRing::new(slots, mirrored));
    let mut frames = 0u64;
    let mut sink = |_: &mut Frame<'_>| frames += 1;
    let mut payload = vec![0u8; PAYLOAD_BYTES];
    for a in &arrivals {
        let mut h = make_header(a.frame, a.packet);
        if a.fault == Fault::BadVersion {
            h.version = 99;
        }
        fill_payload(a.frame, a.packet, &mut payload);
        let k = asm.ring_mut().land(&h, &payload).unwrap_or_else(|e| {
            eprintln!("{e}");
            exit(1)
        });
        asm.on_completion(k, &mut sink);
    }
    asm.flush(&mut sink);

    let s = asm.stats();
    println!("--- summary (model) ---");
    println!(
        "packets received   {} (bad header: {})",
        arrivals.len(),
        s.bad_packets
    );
    println!("frames delivered   {frames}");
    println!("  in place         {}", s.frames_in_place);
    println!("  repaired (copy)  {}", s.frames_repaired);
    println!(
        "  incomplete       {} ({} packets missing)",
        s.frames_incomplete, s.packets_dropped
    );
    println!("frames lost        {}", s.frames_lost);
    println!(
        "late / duplicate   {} / {}",
        s.late_packets, s.duplicate_packets
    );
    println!("bytes copied       {}", s.bytes_copied);
}
