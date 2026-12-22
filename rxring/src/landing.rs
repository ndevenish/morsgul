//! The receive ring abstraction, and a software stand-in for a NIC queue.

use std::ops::Range;

use crate::header::{PACKETS_PER_FRAME, PAYLOAD_BYTES, SlsDetectorHeader};

/// A receive ring, whether software or NIC, as far as headers are concerned.
///
/// Slots are numbered by absolute index `k` (0, 1, 2, ...); slot `k` is the
/// buffer the `k`-th arriving packet landed in.
pub trait PacketRing {
    fn header(&self, k: u64) -> &SlsDetectorHeader;
    /// Slots with absolute index < `upto` may be reposted
    fn release(&mut self, upto: u64);
}

/// A receive ring whose payloads the CPU can read
pub trait SlotSource: PacketRing {
    /// The PAYLOAD_BYTES of slot `k`
    fn payload(&self, k: u64) -> &[u8];
    /// `n` (<= PACKETS_PER_FRAME) consecutive payload slots starting at `k`,
    /// or None if they are not contiguous in memory.
    fn contiguous(&self, k: u64, n: usize) -> Option<&[u8]>;
}

/// The ring had no free posted buffer for an arriving packet
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Overrun;

impl std::fmt::Display for Overrun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("landing ring overrun: no free posted buffer")
    }
}
impl std::error::Error for Overrun {}

/// A software model of a NIC receive queue with pre-posted, split buffers.
///
/// A real receive queue consumes posted work requests strictly in order: the
/// `k`-th packet to arrive is written to the `k`-th posted buffer. This models
/// exactly that, so the assembly logic can be verified without hardware.
///
/// With `mirrored`, the payload storage is followed by a copy of its own first
/// PACKETS_PER_FRAME-1 slots, as a double-mapped region would give you, so any
/// run of up to 64 consecutive slots is contiguous.
pub struct LandingRing {
    slots: usize,
    mirrored: bool,
    headers: Vec<SlsDetectorHeader>,
    storage: Vec<u8>,
    landed: u64,
    released: u64,
}

impl LandingRing {
    pub fn new(slots: usize, mirrored: bool) -> Self {
        assert!(
            slots >= PACKETS_PER_FRAME,
            "ring must hold at least one frame"
        );
        let extra = if mirrored { PACKETS_PER_FRAME - 1 } else { 0 };
        LandingRing {
            slots,
            mirrored,
            headers: vec![SlsDetectorHeader::default(); slots],
            storage: vec![0u8; (slots + extra) * PAYLOAD_BYTES],
            landed: 0,
            released: 0,
        }
    }

    pub fn slots(&self) -> usize {
        self.slots
    }
    pub fn mirrored(&self) -> bool {
        self.mirrored
    }
    pub fn landed(&self) -> u64 {
        self.landed
    }
    pub fn released(&self) -> u64 {
        self.released
    }

    /// The "NIC" writes the next arriving packet into the next posted slot.
    ///
    /// Returns the slot's absolute index, or [`Overrun`] if every slot is still
    /// in use: that models the NIC running out of posted buffers.
    pub fn land(&mut self, header: &SlsDetectorHeader, payload: &[u8]) -> Result<u64, Overrun> {
        if self.landed - self.released >= self.slots as u64 {
            return Err(Overrun);
        }
        let k = self.landed;
        self.landed += 1;
        let s = (k % self.slots as u64) as usize;
        self.headers[s] = *header;
        self.storage[s * PAYLOAD_BYTES..(s + 1) * PAYLOAD_BYTES].copy_from_slice(payload);
        if self.mirrored && s < PACKETS_PER_FRAME - 1 {
            let m = self.slots + s;
            self.storage[m * PAYLOAD_BYTES..(m + 1) * PAYLOAD_BYTES].copy_from_slice(payload);
        }
        Ok(k)
    }

    /// Address range of the payload storage, to check where frames point
    pub fn storage_range(&self) -> Range<usize> {
        let start = self.storage.as_ptr() as usize;
        start..start + self.storage.len()
    }

    fn slot(&self, k: u64) -> usize {
        (k % self.slots as u64) as usize
    }
}

impl PacketRing for LandingRing {
    fn header(&self, k: u64) -> &SlsDetectorHeader {
        &self.headers[self.slot(k)]
    }

    fn release(&mut self, upto: u64) {
        self.released = self.released.max(upto);
    }
}

impl SlotSource for LandingRing {
    fn payload(&self, k: u64) -> &[u8] {
        let s = self.slot(k);
        &self.storage[s * PAYLOAD_BYTES..(s + 1) * PAYLOAD_BYTES]
    }

    fn contiguous(&self, k: u64, n: usize) -> Option<&[u8]> {
        if n > PACKETS_PER_FRAME {
            return None;
        }
        let s = self.slot(k);
        (s + n <= self.slots || self.mirrored)
            .then(|| &self.storage[s * PAYLOAD_BYTES..(s + n) * PAYLOAD_BYTES])
    }
}
