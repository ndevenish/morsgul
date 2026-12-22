//! `GpuAssembler` must deliver exactly what the CPU `Assembler` does, for the
//! same packets, with the pixels in GPU memory. No NIC needed: packets are
//! copied into a ring in GPU memory in the order a NIC would write them.
//! Skipped without a GPU.

use std::io;
use std::sync::Arc;

use cudarc::driver::result as cu_result;
use cudarc::driver::{CudaContext, CudaSlice, CudaStream, DevicePtr};
use rxring::header::{FRAME_BYTES, PACKETS_PER_FRAME, PAYLOAD_BYTES};
use rxring::pattern::{check_payload, fill_payload, is_zero_payload, make_header};
use rxring::scenario::{Arrival, Fault, ScenarioConfig, generate, perfect_stream};
use rxring::{Assembler, AssemblerStats, Frame, LandingRing, PacketRing, SlsDetectorHeader};
use rxverbs::{DeviceRing, GpuAssembler, GpuFrame};

/// `LandingRing`, with its payloads in GPU memory
struct GpuLandingRing {
    slots: usize,
    headers: Vec<SlsDetectorHeader>,
    base: u64,
    _memory: CudaSlice<u8>,
    landed: u64,
    released: u64,
}

impl GpuLandingRing {
    fn new(stream: &Arc<CudaStream>, slots: usize) -> Self {
        let bytes = slots * PAYLOAD_BYTES;
        let memory = unsafe { stream.alloc::<u8>(bytes) }.unwrap();
        let base = memory.device_ptr(stream).0;
        stream.synchronize().unwrap();
        // Not zero, so that a missing packet cannot look right by accident
        unsafe { cu_result::memset_d8_sync(base, 0xEE, bytes).unwrap() };
        GpuLandingRing {
            slots,
            headers: vec![Default::default(); slots],
            base,
            _memory: memory,
            landed: 0,
            released: 0,
        }
    }
    fn is_full(&self) -> bool {
        self.landed - self.released >= self.slots as u64
    }
    fn land(&mut self, header: &SlsDetectorHeader, payload: &[u8]) -> u64 {
        assert!(!self.is_full());
        let k = self.landed;
        self.landed += 1;
        let s = (k % self.slots as u64) as usize;
        self.headers[s] = *header;
        // Synchronous, and not ordered with the assembler's stream: like the
        // NIC, it overwrites a released slot whatever the GPU is doing
        let dst = self.base + (s * PAYLOAD_BYTES) as u64;
        unsafe { cu_result::memcpy_htod_sync(dst, payload).unwrap() };
        k
    }
}

impl PacketRing for GpuLandingRing {
    fn header(&self, k: u64) -> &SlsDetectorHeader {
        &self.headers[(k % self.slots as u64) as usize]
    }
    fn release(&mut self, upto: u64) {
        assert!(upto <= self.landed);
        self.released = self.released.max(upto);
    }
}

impl DeviceRing for GpuLandingRing {
    fn slots(&self) -> usize {
        self.slots
    }
    fn payload_base(&self) -> u64 {
        self.base
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Delivered {
    frame: u64,
    mask: u64,
    in_place: bool,
}

fn packet(a: &Arrival, payload: &mut [u8]) -> SlsDetectorHeader {
    let mut h = make_header(a.frame, a.packet);
    if a.fault == Fault::BadVersion {
        h.version = 99;
    }
    fill_payload(a.frame, a.packet, payload);
    h
}

fn run_cpu(arrivals: &[Arrival], slots: usize) -> (Vec<Delivered>, AssemblerStats) {
    let mut out = Vec::new();
    let mut asm = Assembler::new(LandingRing::new(slots, false));
    let mut sink = |f: &mut Frame<'_>| {
        out.push(Delivered {
            frame: f.frame_number,
            mask: f.packet_mask,
            in_place: f.in_place,
        })
    };
    let mut payload = vec![0u8; PAYLOAD_BYTES];
    for a in arrivals {
        let h = packet(a, &mut payload);
        let k = asm.ring_mut().land(&h, &payload).unwrap();
        asm.on_completion(k, &mut sink);
    }
    asm.flush(&mut sink);
    let stats = *asm.stats();
    (out, stats)
}

/// The GPU, and somewhere to keep every delivered frame
struct Bench {
    stream: Arc<CudaStream>,
    kept: u64,
    kept_frames: usize,
    delay: u64,
    delay_bytes: usize,
    _memory: [CudaSlice<u8>; 2],
}

impl Bench {
    fn new(kept_frames: usize) -> Option<Self> {
        let Ok(ctx) = CudaContext::new(0) else {
            eprintln!("skipping: no CUDA device");
            return None;
        };
        let stream = ctx.new_stream().unwrap();
        let delay_bytes = 256 << 20;
        let memory = [
            unsafe { stream.alloc::<u8>(kept_frames * FRAME_BYTES) }.unwrap(),
            unsafe { stream.alloc::<u8>(delay_bytes) }.unwrap(),
        ];
        let kept = memory[0].device_ptr(&stream).0;
        let delay = memory[1].device_ptr(&stream).0;
        Some(Bench {
            kept,
            delay,
            stream,
            kept_frames,
            delay_bytes,
            _memory: memory,
        })
    }

    /// Assemble `arrivals`, checking every byte of every delivered frame.
    ///
    /// With `busy`, the GPU is kept working ahead of each frame, so that
    /// frames are read long after they were delivered. Slots that are
    /// reused too early then show up as wrong pixels.
    fn run_gpu(
        &self,
        arrivals: &[Arrival],
        slots: usize,
        busy: bool,
    ) -> (Vec<Delivered>, AssemblerStats) {
        let ring = GpuLandingRing::new(&self.stream, slots);
        let mut asm = GpuAssembler::new(ring, self.stream.clone()).unwrap();
        let mut out: Vec<Delivered> = Vec::new();
        let mut sink = |f: &GpuFrame<'_>| -> io::Result<()> {
            assert!(out.len() < self.kept_frames);
            let to = self.kept + (out.len() * FRAME_BYTES) as u64;
            let s = f.stream.cu_stream();
            unsafe {
                if busy {
                    for i in 0..4 {
                        cu_result::memset_d8_async(self.delay, i, self.delay_bytes, s).unwrap();
                    }
                }
                cu_result::memcpy_dtod_async(to, f.data, FRAME_BYTES, s).unwrap();
            }
            out.push(Delivered {
                frame: f.header.frame_number,
                mask: f.packet_mask,
                in_place: f.in_place,
            });
            Ok(())
        };
        let mut payload = vec![0u8; PAYLOAD_BYTES];
        for a in arrivals {
            let h = packet(a, &mut payload);
            // A NIC would drop the packet. Here, wait for the GPU instead.
            while asm.ring().is_full() {
                asm.process(&mut sink).unwrap();
            }
            let k = asm.ring_mut().land(&h, &payload);
            asm.on_completion(k);
            asm.process(&mut sink).unwrap();
        }
        asm.end_acquisition(&mut sink).unwrap();
        assert_eq!(asm.ring().released, asm.ring().landed, "slots leaked");
        assert_eq!(asm.in_flight(), 0);
        let stats = *asm.stats();
        drop(asm);

        let mut data = vec![0u8; FRAME_BYTES];
        for (i, d) in out.iter().enumerate() {
            let from = self.kept + (i * FRAME_BYTES) as u64;
            unsafe { cu_result::memcpy_dtoh_sync(&mut data, from).unwrap() };
            for (p, pixels) in data.chunks(PAYLOAD_BYTES).enumerate() {
                if d.mask & (1 << p) != 0 {
                    assert_eq!(check_payload(d.frame, p as u32, pixels), None, "{d:?} {p}");
                } else {
                    assert!(
                        is_zero_payload(pixels),
                        "{d:?}: missing packet {p} not zero"
                    );
                }
            }
        }
        (out, stats)
    }
}

#[test]
fn matches_the_cpu_assembler() {
    let Some(bench) = Bench::new(100) else { return };
    for seed in 1..=6 {
        for (drop_prob, swap_prob) in [(0.0, 0.0), (0.0005, 0.0), (0.01, 0.02), (0.2, 0.3)] {
            let arrivals = generate(&ScenarioConfig {
                frames: 100,
                seed,
                drop_prob,
                swap_prob,
                ..Default::default()
            });
            let slots = 8 * PACKETS_PER_FRAME;
            let cpu = run_cpu(&arrivals, slots);
            let gpu = bench.run_gpu(&arrivals, slots, false);
            assert_eq!(cpu, gpu, "seed {seed} drop {drop_prob} swap {swap_prob}");
        }
    }
}

#[test]
fn slow_gpu_does_not_see_reused_memory() {
    let Some(bench) = Bench::new(100) else { return };
    // Small rings, so that slots are reused constantly
    for slots in [4 * PACKETS_PER_FRAME, 8 * PACKETS_PER_FRAME] {
        let arrivals = generate(&ScenarioConfig {
            frames: 100,
            seed: 5,
            drop_prob: 0.01,
            swap_prob: 0.01,
            ..Default::default()
        });
        let cpu = run_cpu(&arrivals, slots);
        let gpu = bench.run_gpu(&arrivals, slots, true);
        assert_eq!(cpu, gpu, "{slots} slots");
    }
}

#[test]
fn duplicate_and_bad_packets() {
    let Some(bench) = Bench::new(20) else { return };
    let mut arrivals = perfect_stream(1000, 20);
    arrivals.insert(
        5 * PACKETS_PER_FRAME + 21,
        arrivals[5 * PACKETS_PER_FRAME + 20],
    );
    arrivals[9 * PACKETS_PER_FRAME + 7].fault = Fault::BadVersion;
    let slots = 8 * PACKETS_PER_FRAME;
    let gpu = bench.run_gpu(&arrivals, slots, false);
    assert_eq!(run_cpu(&arrivals, slots), gpu);
    assert_eq!((gpu.1.duplicate_packets, gpu.1.bad_packets), (1, 1));
}

#[test]
fn a_failing_sink_is_reported_and_leaks_nothing() {
    let Some(bench) = Bench::new(1) else { return };
    let ring = GpuLandingRing::new(&bench.stream, 4 * PACKETS_PER_FRAME);
    let mut asm = GpuAssembler::new(ring, bench.stream.clone()).unwrap();
    let mut payload = vec![0u8; PAYLOAD_BYTES];
    for a in perfect_stream(1, 2) {
        let h = packet(&a, &mut payload);
        let k = asm.ring_mut().land(&h, &payload);
        asm.on_completion(k);
    }
    let e = asm.process(&mut |_| Err(io::Error::other("no")));
    assert_eq!(e.unwrap_err().to_string(), "no");
    asm.end_acquisition(&mut |_| Ok(())).unwrap();
    assert_eq!(asm.ring().released, asm.ring().landed);
}
