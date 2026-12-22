//! Port of rxproto's `tests/test_main.cpp`, plus tests of frame holding.
//! Software only: no NIC required.

use rxring::assembler::AssemblerStats;
use rxring::header::{FRAME_BYTES, PACKETS_PER_FRAME, PAYLOAD_BYTES};
use rxring::pattern::{check_payload, fill_payload, is_zero_payload, make_header};
use rxring::scenario::{Arrival, Fault, ScenarioConfig, expected_masks, generate, perfect_stream};
use rxring::{Assembler, Frame, HeldFrame, LandingRing};

#[derive(Debug, Clone, Copy)]
struct Delivered {
    frame: u64,
    mask: u64,
    in_place: bool,
}

#[derive(Default)]
struct RunResult {
    frames: Vec<Delivered>,
    stats: AssemblerStats,
    /// Delivered frames whose bytes did not match the expected pattern
    corrupt_frames: usize,
    overruns: usize,
}

/// True if `data` holds exactly the expected pattern for the packets in
/// `mask`, and zeroes elsewhere
fn frame_ok(frame: u64, mask: u64, data: &[u8]) -> bool {
    assert_eq!(data.len(), FRAME_BYTES);
    (0..PACKETS_PER_FRAME).all(|p| {
        let pkt = &data[p * PAYLOAD_BYTES..(p + 1) * PAYLOAD_BYTES];
        if mask & (1u64 << p) != 0 {
            check_payload(frame, p as u32, pkt).is_none()
        } else {
            is_zero_payload(pkt)
        }
    })
}

/// Drive arrivals through a software ring and the assembler, verifying every
/// delivered byte against the pattern the sender would have produced.
fn run(arrivals: &[Arrival], ring_slots: usize, mirrored: bool) -> RunResult {
    let mut res = RunResult::default();
    let mut asm = Assembler::new(LandingRing::new(ring_slots, mirrored));
    let storage = asm.ring().storage_range();

    let mut sink = |f: &mut Frame<'_>| {
        let mut ok = frame_ok(f.frame_number, f.packet_mask, f.data());
        if f.in_place {
            ok &= storage.contains(&(f.data().as_ptr() as usize));
        }
        if !ok {
            res.corrupt_frames += 1;
        }
        res.frames.push(Delivered {
            frame: f.frame_number,
            mask: f.packet_mask,
            in_place: f.in_place,
        });
    };

    let mut payload = vec![0u8; PAYLOAD_BYTES];
    for a in arrivals {
        let mut h = make_header(a.frame, a.packet);
        if a.fault == Fault::BadVersion {
            h.version = 99;
        }
        fill_payload(a.frame, a.packet, &mut payload);
        match asm.ring_mut().land(&h, &payload) {
            Ok(k) => asm.on_completion(k, &mut sink),
            Err(_) => {
                res.overruns += 1;
                break;
            }
        }
    }
    asm.flush(&mut sink);
    res.stats = *asm.stats();
    res
}

const RING: usize = 8 * PACKETS_PER_FRAME; // 8 frames of slots

fn drop_packet(a: &mut Vec<Arrival>, frame: u64, packet: u32) {
    let i = index_of(a, frame, packet);
    a.remove(i);
}

fn index_of(a: &[Arrival], frame: u64, packet: u32) -> usize {
    a.iter()
        .position(|x| x.frame == frame && x.packet == packet)
        .expect("packet not found")
}

fn ascending(d: &[Delivered]) -> bool {
    d.windows(2).all(|w| w[1].frame > w[0].frame)
}

#[test]
fn pattern() {
    let mut a = vec![0u8; PAYLOAD_BYTES];
    let mut b = vec![0u8; PAYLOAD_BYTES];
    fill_payload(5, 7, &mut a);
    assert!(check_payload(5, 7, &a).is_none());
    assert!(check_payload(5, 8, &a).is_some());
    assert!(check_payload(6, 7, &a).is_some());
    fill_payload(5, 7, &mut b);
    assert_eq!(a, b);
    // A single flipped byte is located to its 64-bit word
    a[8 * 100 + 3] ^= 0x40;
    assert_eq!(check_payload(5, 7, &a), Some(100));
    assert!(!is_zero_payload(&b));
}

/// Values computed with the C++ implementation, to pin the two together
#[test]
fn pattern_matches_cpp() {
    assert_eq!(rxring::pattern::mix64(0), 0);
    assert_eq!(rxring::pattern::mix64(1), 0x5692_161D_100B_05E5);
    let mut rng = rxring::pattern::Rng::new(1);
    assert_eq!(rng.next_u64(), 0x910A_2DEC_8902_5CC1);
    assert_eq!(
        rxring::pattern::payload_word(1234, 17, 99),
        0xB068_3478_E472_1343
    );

    // The whole of a lossy, reordered scenario
    let cfg = ScenarioConfig {
        frames: 50,
        seed: 7,
        drop_prob: 0.01,
        swap_prob: 0.02,
        ..Default::default()
    };
    let a = generate(&cfg);
    let hash = a.iter().fold(0u64, |h, x| {
        rxring::pattern::mix64(h ^ (x.frame * 64 + x.packet as u64))
    });
    assert_eq!((a.len(), hash), (3166, 0xD30D_6866_7B3E_EB22));
}

#[test]
fn scenario_deterministic() {
    let mut cfg = ScenarioConfig {
        frames: 30,
        drop_prob: 0.05,
        swap_prob: 0.05,
        ..Default::default()
    };
    let a = generate(&cfg);
    assert_eq!(a, generate(&cfg));
    cfg.seed = 2;
    assert_ne!(a, generate(&cfg));
    let clean = ScenarioConfig {
        frames: 4,
        ..Default::default()
    };
    assert_eq!(generate(&clean).len(), 4 * PACKETS_PER_FRAME);
}

#[test]
fn clean_stream() {
    for mirrored in [false, true] {
        let r = run(&perfect_stream(1000, 50), RING, mirrored);
        assert_eq!(r.overruns, 0);
        assert_eq!(r.frames.len(), 50);
        assert_eq!(r.corrupt_frames, 0);
        assert_eq!(r.stats.frames_in_place, 50);
        assert_eq!(r.stats.frames_repaired, 0);
        assert_eq!(r.stats.frames_incomplete, 0);
        assert_eq!(r.stats.bytes_copied, 0); // the whole point
        assert!(ascending(&r.frames));
    }
}

#[test]
fn single_drop() {
    // Lose packet 17 of the 11th frame. Every later frame then lands one slot
    // early, so frames stay contiguous: only the damaged frame (and, with a
    // plain ring, frames that straddle the end of the ring) need copying.
    let mut stream = perfect_stream(1000, 50);
    drop_packet(&mut stream, 1010, 17);

    let plain = run(&stream, RING, false);
    assert_eq!(plain.overruns, 0);
    assert_eq!(plain.frames.len(), 50);
    assert_eq!(plain.corrupt_frames, 0);
    assert_eq!(plain.stats.frames_incomplete, 1);
    assert_eq!(plain.stats.packets_dropped, 1);
    // After the loss every frame starts at slot 64f-1; those with f % 8 == 0
    // (16, 24, 32, 40, 48) cross the end of an 8-frame ring.
    assert_eq!(plain.stats.frames_repaired, 5);
    assert_eq!(plain.stats.frames_in_place, 44);

    let mirrored = run(&stream, RING, true);
    assert_eq!(mirrored.corrupt_frames, 0);
    assert_eq!(mirrored.stats.frames_incomplete, 1);
    assert_eq!(mirrored.stats.frames_repaired, 0);
    assert_eq!(mirrored.stats.frames_in_place, 49);
    // Only the damaged frame costs any copying: 63 packets
    assert_eq!(mirrored.stats.bytes_copied, 63 * PAYLOAD_BYTES as u64);

    let d = mirrored.frames.iter().find(|d| d.frame == 1010).unwrap();
    assert_eq!(d.mask, !(1u64 << 17));
    assert!(!d.in_place);
}

#[test]
fn wrap_at_every_offset() {
    // Lose the first `d` packets of the first frame, so every later frame
    // starts `d` slots short of a frame boundary. Frames 1008 and 1016 then
    // cross the end of an 8-frame ring by 64-d slots: a plain ring must repair
    // them, a mirrored one must not.
    for d in 1..PACKETS_PER_FRAME as u32 {
        let mut stream = perfect_stream(1000, 20);
        for p in 0..d {
            drop_packet(&mut stream, 1000, p);
        }
        for mirrored in [false, true] {
            let r = run(&stream, RING, mirrored);
            assert_eq!(r.corrupt_frames, 0, "d={d} mirrored={mirrored}");
            assert_eq!(r.stats.frames_incomplete, 1);
            let expect_repaired = if mirrored { 0 } else { 2 };
            assert_eq!(
                r.stats.frames_repaired, expect_repaired,
                "d={d} mirrored={mirrored}"
            );
            assert_eq!(r.stats.frames_in_place, 19 - expect_repaired);
        }
    }
}

#[test]
fn swap_within_frame() {
    let mut stream = perfect_stream(1000, 20);
    let i = index_of(&stream, 1003, 5);
    stream.swap(i, i + 1);
    let r = run(&stream, RING, true);
    assert_eq!(r.corrupt_frames, 0);
    assert_eq!(r.frames.len(), 20);
    assert_eq!(r.stats.frames_repaired, 1); // complete but out of order
    assert_eq!(r.stats.frames_in_place, 19);
    assert_eq!(r.stats.frames_incomplete, 0);
}

#[test]
fn swap_across_frame_boundary() {
    let mut stream = perfect_stream(1000, 20);
    let i = index_of(&stream, 1003, 63);
    stream.swap(i, i + 1); // 1003/63 now arrives after 1004/0
    let r = run(&stream, RING, true);
    assert_eq!(r.corrupt_frames, 0);
    assert_eq!(r.frames.len(), 20);
    assert_eq!(r.stats.late_packets, 0);
    assert_eq!(r.stats.frames_repaired, 2); // both frames interleave
    assert_eq!(r.stats.frames_in_place, 18);
    assert_eq!(r.stats.frames_incomplete, 0);
}

#[test]
fn whole_frame_lost() {
    let mut stream = perfect_stream(1000, 30);
    for p in 0..PACKETS_PER_FRAME as u32 {
        drop_packet(&mut stream, 1007, p);
    }
    let r = run(&stream, RING, false);
    assert_eq!(r.corrupt_frames, 0);
    assert_eq!(r.frames.len(), 29);
    assert_eq!(r.stats.frames_lost, 1);
    assert_eq!(r.stats.frames_in_place, 29); // slots stay frame-aligned
    assert!(ascending(&r.frames));
    assert!(r.frames.iter().all(|d| d.frame != 1007));
}

#[test]
fn duplicate_packet() {
    let mut stream = perfect_stream(1000, 20);
    let i = index_of(&stream, 1005, 20);
    stream.insert(i + 1, stream[i]);
    let r = run(&stream, RING, true);
    assert_eq!(r.corrupt_frames, 0);
    assert_eq!(r.frames.len(), 20);
    assert_eq!(r.stats.duplicate_packets, 1);
    assert_eq!(r.stats.frames_repaired, 1);
    assert_eq!(r.stats.frames_incomplete, 0);
}

#[test]
fn bad_header() {
    let mut stream = perfect_stream(1000, 10);
    let i = index_of(&stream, 1004, 9);
    stream[i].fault = Fault::BadVersion;
    let r = run(&stream, RING, true);
    assert_eq!(r.corrupt_frames, 0);
    assert_eq!(r.stats.bad_packets, 1);
    assert_eq!(r.stats.frames_incomplete, 1);
    let d = r.frames.iter().find(|d| d.frame == 1004).unwrap();
    assert_eq!(d.mask, !(1u64 << 9));
}

#[test]
fn ring_overrun_reported() {
    // Exactly one frame fits
    let r = run(&perfect_stream(1000, 1), PACKETS_PER_FRAME, false);
    assert_eq!(r.overruns, 0);
    // Hold a frame open by never completing it, then keep feeding packets.
    // Frame 1000 expires once frame 1002 starts; the ring is big enough.
    let mut stream = perfect_stream(1000, 6);
    drop_packet(&mut stream, 1000, 0);
    drop_packet(&mut stream, 1000, 1);
    let ok = run(&stream, 4 * PACKETS_PER_FRAME, false);
    assert_eq!(ok.overruns, 0);
    assert_eq!(ok.corrupt_frames, 0);
}

#[test]
fn random_stress() {
    for seed in 1..=20 {
        let cfg = ScenarioConfig {
            frames: 200,
            seed,
            drop_prob: 0.01,
            swap_prob: 0.02,
            ..Default::default()
        };
        let stream = generate(&cfg);
        let truth = expected_masks(&stream);

        for mirrored in [false, true] {
            let r = run(&stream, 16 * PACKETS_PER_FRAME, mirrored);
            assert_eq!(r.overruns, 0);
            assert_eq!(r.corrupt_frames, 0);
            assert!(ascending(&r.frames));

            // Every delivered frame reports exactly the packets that arrived
            let mut received = 0u64;
            for d in &r.frames {
                assert_eq!(
                    truth.get(&d.frame),
                    Some(&d.mask),
                    "seed {seed} frame {}",
                    d.frame
                );
                received += d.mask.count_ones() as u64;
            }
            // ...and every frame with any packet at all was delivered
            assert_eq!(r.frames.len(), truth.len());
            assert_eq!(r.stats.frames_lost, (cfg.frames - truth.len()) as u64);

            // Books balance
            assert_eq!(received, stream.len() as u64 - r.stats.late_packets);
            assert_eq!(
                r.stats.frames_in_place + r.stats.frames_repaired + r.stats.frames_incomplete,
                r.frames.len() as u64
            );
            assert_eq!(
                r.stats.packets_dropped,
                r.frames.len() as u64 * PACKETS_PER_FRAME as u64 - received
            );

            // Repeating the run gives identical results
            assert_eq!(
                run(&stream, 16 * PACKETS_PER_FRAME, mirrored).stats,
                r.stats
            );
        }
    }
}

// ------------------------------------------------- holding frames (new) --

/// Feed `arrivals` into `asm`, holding every delivered frame
fn feed_holding(
    asm: &mut Assembler<LandingRing>,
    arrivals: &[Arrival],
    held: &mut Vec<HeldFrame>,
) -> Result<(), rxring::Overrun> {
    let mut payload = vec![0u8; PAYLOAD_BYTES];
    for a in arrivals {
        fill_payload(a.frame, a.packet, &mut payload);
        let k = asm
            .ring_mut()
            .land(&make_header(a.frame, a.packet), &payload)?;
        asm.on_completion(k, &mut |f: &mut Frame<'_>| held.push(f.hold()));
    }
    Ok(())
}

#[test]
fn held_frames_survive_later_traffic() {
    // In-place and repaired frames both stay intact while held, even though
    // the ring would otherwise have reused their slots and scratch buffer.
    let mut stream = perfect_stream(1000, 4);
    drop_packet(&mut stream, 1001, 30); // 1001 goes through scratch
    let mut asm = Assembler::new(LandingRing::new(8 * PACKETS_PER_FRAME, true));
    let mut held = Vec::new();
    feed_holding(&mut asm, &stream, &mut held).unwrap();
    asm.flush(&mut |f: &mut Frame<'_>| held.push(f.hold()));
    assert_eq!(held.len(), 4);
    assert!(held[0].in_place && !held[1].in_place);

    for h in &held {
        assert!(frame_ok(h.frame_number, h.packet_mask, asm.held_data(h)));
    }
    for h in held.drain(..) {
        asm.release_held(h);
    }
    // Everything released: the ring has all its slots back
    assert_eq!(asm.ring().released(), asm.ring().landed());
}

#[test]
fn held_frame_blocks_reuse_until_released() {
    // Holding one frame of an 8-frame ring: the ring fills after 8 frames
    // rather than overwriting it, and continues once it is released.
    let mut asm = Assembler::new(LandingRing::new(8 * PACKETS_PER_FRAME, true));
    let mut held = Vec::new();
    feed_holding(&mut asm, &perfect_stream(1000, 1), &mut held).unwrap();
    assert_eq!(held.len(), 1);

    let mut later = Vec::new();
    let mut sink = |f: &mut Frame<'_>| later.push(f.frame_number);
    let mut payload = vec![0u8; PAYLOAD_BYTES];
    let mut overrun_at = None;
    for a in perfect_stream(1001, 10) {
        fill_payload(a.frame, a.packet, &mut payload);
        match asm
            .ring_mut()
            .land(&make_header(a.frame, a.packet), &payload)
        {
            Ok(k) => asm.on_completion(k, &mut sink),
            Err(_) => {
                overrun_at = Some(a);
                break;
            }
        }
    }
    // 7 more frames fit beside the held one
    let at = overrun_at.expect("ring must fill while a frame is held");
    assert_eq!((at.frame, at.packet), (1008, 0));
    assert!(frame_ok(1000, !0, asm.held_data(&held[0])));

    asm.release_held(held.pop().unwrap());
    fill_payload(at.frame, at.packet, &mut payload);
    assert!(
        asm.ring_mut()
            .land(&make_header(at.frame, at.packet), &payload)
            .is_ok()
    );
}

#[test]
#[should_panic(expected = "dropped without Assembler::release_held")]
fn dropping_held_frame_panics() {
    let mut asm = Assembler::new(LandingRing::new(4 * PACKETS_PER_FRAME, true));
    let mut held = Vec::new();
    feed_holding(&mut asm, &perfect_stream(1000, 1), &mut held).unwrap();
    drop(held);
}
