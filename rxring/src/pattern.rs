//! Deterministic payload and header content, so a receiver can verify every
//! byte it was handed without access to the sender.
//!
//! Bit-identical to `rxproto/include/rxproto/pattern.hpp`, so this crate can
//! verify traffic from the C++ `tx_probe`.

use crate::header::{DET_TYPE_JUNGFRAU, HEADER_VERSION, PAYLOAD_BYTES, SlsDetectorHeader};

const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;

/// SplitMix64 finaliser; also used as the RNG step.
pub const fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// SplitMix64, identical to the C++ `rxproto::Rng`
#[derive(Debug, Clone)]
pub struct Rng {
    state: u64,
}

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng { state: seed }
    }
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(GOLDEN);
        mix64(self.state)
    }
    /// Uniform in [0, 1)
    pub fn uniform(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 * (1.0 / 9_007_199_254_740_992.0)
    }
}

/// The 64-bit word at index `i` of the payload for (frame, packet)
pub const fn payload_word(frame: u64, packet: u32, i: usize) -> u64 {
    let key = mix64(frame.wrapping_add(1)) ^ mix64(0x123_4567u64.wrapping_add(packet as u64));
    mix64(key.wrapping_add((i as u64).wrapping_mul(GOLDEN)))
}

/// Write the expected payload for (frame, packet) into `out` (PAYLOAD_BYTES)
pub fn fill_payload(frame: u64, packet: u32, out: &mut [u8]) {
    assert_eq!(out.len(), PAYLOAD_BYTES);
    for (i, chunk) in out.as_chunks_mut::<8>().0.iter_mut().enumerate() {
        *chunk = payload_word(frame, packet, i).to_ne_bytes();
    }
}

/// Compare `data` (PAYLOAD_BYTES) against the expected payload.
///
/// Returns the index of the first mismatching 64-bit word, or None if
/// everything matches.
pub fn check_payload(frame: u64, packet: u32, data: &[u8]) -> Option<usize> {
    assert_eq!(data.len(), PAYLOAD_BYTES);
    data.as_chunks::<8>()
        .0
        .iter()
        .enumerate()
        .find_map(|(i, chunk)| {
            let got = u64::from_ne_bytes(*chunk);
            (got != payload_word(frame, packet, i)).then_some(i)
        })
}

pub fn is_zero_payload(data: &[u8]) -> bool {
    data.iter().all(|&b| b == 0)
}

/// A pixel of a simulated dark image, without its gain bits: a pedestal that
/// depends on the stream, the pixel and the gain mode (0 to 2)
pub fn dark_value(stream: usize, pixel: usize, mode: u8) -> u16 {
    let base = [2500, 14500, 14000][mode as usize];
    let key = (stream as u64) << 32 | (mode as u64) << 24 | pixel as u64;
    base + (mix64(key.wrapping_mul(GOLDEN)) % 1000) as u16
}

/// A valid Jungfrau header for (frame, packet)
pub fn make_header(frame: u64, packet: u32) -> SlsDetectorHeader {
    SlsDetectorHeader {
        frame_number: frame,
        packet_number: packet,
        exposure_length: 100, // 10 us in 100 ns units
        timestamp: frame.wrapping_mul(100),
        det_type: DET_TYPE_JUNGFRAU,
        version: HEADER_VERSION,
        ..Default::default()
    }
}
