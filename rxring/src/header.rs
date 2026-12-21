//! Wire format of a Jungfrau UDP packet as sent by the detector.
//!
//! Mirrors `rxproto/include/rxproto/sls_header.hpp` and `SlsDetectorHeader` in
//! morsgul's `src/utils.rs` (the SLS "version 2" detector header). Keep these in
//! sync.

use bytemuck::{Pod, Zeroable};

/// Packets per module (half-module stream) image
pub const PACKETS_PER_FRAME: usize = 64;
/// Pixel payload bytes per packet
pub const PAYLOAD_BYTES: usize = 8192;
/// Bytes in one assembled module image
pub const FRAME_BYTES: usize = PACKETS_PER_FRAME * PAYLOAD_BYTES;

pub const DET_TYPE_JUNGFRAU: u8 = 3;
pub const HEADER_VERSION: u8 = 2;

/// Ethernet (14) + IPv4 without options (20) + UDP (8)
pub const ETH_IP_UDP_BYTES: usize = 42;
/// Size of [`SlsDetectorHeader`] on the wire
pub const HEADER_BYTES: usize = 48;
/// Where to split a received packet so the payload begins its own buffer:
/// network headers plus the SLS header.
pub const SPLIT_OFFSET: usize = ETH_IP_UDP_BYTES + HEADER_BYTES;
/// Total bytes of one packet on the wire (excluding FCS)
pub const WIRE_PACKET_BYTES: usize = SPLIT_OFFSET + PAYLOAD_BYTES;

#[repr(C)]
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, Zeroable, Pod)]
pub struct SlsDetectorHeader {
    pub frame_number: u64,
    /// Exposure time, in 100 ns units
    pub exposure_length: u32,
    pub packet_number: u32,
    pub bunch_id: u64,
    pub timestamp: u64,
    pub module_id: u16,
    pub row: u16,
    pub column: u16,
    pub det_spec_2: u16,
    pub daq_info: u32,
    pub det_spec_4: u16,
    pub det_type: u8,
    pub version: u8,
}

const _: () = {
    assert!(size_of::<SlsDetectorHeader>() == HEADER_BYTES);
    assert!(std::mem::offset_of!(SlsDetectorHeader, frame_number) == 0);
    assert!(std::mem::offset_of!(SlsDetectorHeader, packet_number) == 12);
    assert!(std::mem::offset_of!(SlsDetectorHeader, module_id) == 32);
    assert!(std::mem::offset_of!(SlsDetectorHeader, det_type) == 46);
    assert!(std::mem::offset_of!(SlsDetectorHeader, version) == 47);
    assert!(SPLIT_OFFSET == 90);
    assert!(WIRE_PACKET_BYTES == 8282);
    assert!(FRAME_BYTES == 1024 * 256 * 2);
};

impl SlsDetectorHeader {
    /// True if this looks like a packet the assembler can use
    pub fn is_valid(&self) -> bool {
        self.det_type == DET_TYPE_JUNGFRAU
            && self.version == HEADER_VERSION
            && (self.packet_number as usize) < PACKETS_PER_FRAME
    }
}
