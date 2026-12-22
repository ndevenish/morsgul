//! Wire format of a Jungfrau UDP packet as sent by the detector.
//!
//! Mirrors `rxproto/include/rxproto/sls_header.hpp` (the SLS "version 2" detector
//! header).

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
    /// Frame number to which the current packet belongs to
    pub frame_number: u64,
    /// Measured exposure time of the frame in tenths of microsecond (100ns)
    pub exposure_length: u32,
    /// Packet number of the frame to which the current data belongs to.
    pub packet_number: u32,
    /// detSpec1: Bunch identification number received by the detector at the moment of frame acquisition.
    pub bunch_id: u64,
    /// Time measured at the start of frame exposure since the start of the current measurement. It is expressed in tenths of microsecond.
    pub timestamp: u64,
    /// module ID picked up from det_id_[detector type].txt on the detector cpu
    pub module_id: u16,
    /// row position of the module in the detector system. It is calculated by the order of the module in hostname command, as well as the detsize command. The modules are stacked row by row until they reach the y-axis limit set by detsize (if specified). Then, stacking continues in the next column and so on.
    pub row: u16,
    /// column position of the module in the detector system. It is calculated by the order of the module in hostname command, as well as the detsize command. The modules are stacked row by row until they reach the y-axis limit set by detsize (if specified). Then, stacking continues in the next column and so on.
    pub column: u16,
    /// Unused for Jungfrau
    pub det_spec_2: u16,
    /// DAQ info: bits 12-13 say whether the gain was forced. See https://slsdetectorgroup.github.io/devdoc/udpdetspec.html#id10
    pub daq_info: u32,
    /// Unused for Jungfrau
    pub det_spec_4: u16,

    /// detector type from enum of detectorType in the package.
    pub det_type: u8,

    /// Current version of the detector header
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
