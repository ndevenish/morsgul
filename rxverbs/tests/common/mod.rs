//! A stand-in for the NIC, for testing assembly in GPU memory

use std::sync::Arc;

use cudarc::driver::result as cu_result;
use cudarc::driver::{CudaSlice, CudaStream, DevicePtr};
use rxring::header::PAYLOAD_BYTES;
use rxring::pattern::{fill_payload, make_header};
use rxring::scenario::{Arrival, Fault};
use rxring::{PacketRing, SlsDetectorHeader};
use rxverbs::DeviceRing;

/// `LandingRing`, with its payloads in GPU memory
pub struct GpuLandingRing {
    slots: usize,
    headers: Vec<SlsDetectorHeader>,
    base: u64,
    _memory: CudaSlice<u8>,
    pub landed: u64,
    pub released: u64,
}

impl GpuLandingRing {
    pub fn new(stream: &Arc<CudaStream>, slots: usize) -> Self {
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
    pub fn is_full(&self) -> bool {
        self.landed - self.released >= self.slots as u64
    }
    pub fn land(&mut self, header: &SlsDetectorHeader, payload: &[u8]) -> u64 {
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

/// The header and payload to send for an arrival
pub fn packet(a: &Arrival, payload: &mut [u8]) -> SlsDetectorHeader {
    let mut h = make_header(a.frame, a.packet);
    if a.fault == Fault::BadVersion {
        h.version = 99;
    }
    fill_payload(a.frame, a.packet, payload);
    h
}
