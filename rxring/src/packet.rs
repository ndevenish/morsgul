//! Build complete Ethernet frames carrying Jungfrau packets, for test senders.
//!
//! Same bytes as `build_packet` in rxproto's C++ `tx_probe`.

use std::net::Ipv4Addr;

use crate::header::{
    ETH_IP_UDP_BYTES, HEADER_BYTES, PAYLOAD_BYTES, SPLIT_OFFSET, SlsDetectorHeader,
    WIRE_PACKET_BYTES,
};
use crate::pattern::fill_payload;

/// Where a stream comes from and goes to
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Route {
    pub src_mac: [u8; 6],
    pub dst_mac: [u8; 6],
    pub src_ip: Ipv4Addr,
    pub dst_ip: Ipv4Addr,
    pub src_port: u16,
    pub dst_port: u16,
}

/// Internet checksum (RFC 1071) of an even number of bytes
fn ip_checksum(bytes: &[u8]) -> u16 {
    let mut sum: u32 = bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|b| u16::from_be_bytes(*b) as u32)
        .sum();
    while sum >> 16 != 0 {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    !(sum as u16)
}

impl Route {
    /// The Ethernet, IPv4 and UDP headers of one packet
    pub fn network_headers(&self, ip_id: u16) -> [u8; ETH_IP_UDP_BYTES] {
        const UDP_LEN: u16 = (8 + HEADER_BYTES + PAYLOAD_BYTES) as u16;
        const IP_LEN: u16 = 20 + UDP_LEN;
        let mut h = [0u8; ETH_IP_UDP_BYTES];
        h[0..6].copy_from_slice(&self.dst_mac);
        h[6..12].copy_from_slice(&self.src_mac);
        h[12..14].copy_from_slice(&0x0800u16.to_be_bytes()); // IPv4

        let ip = &mut h[14..34];
        ip[0] = 0x45; // version 4, 5-word header
        ip[2..4].copy_from_slice(&IP_LEN.to_be_bytes());
        ip[4..6].copy_from_slice(&ip_id.to_be_bytes());
        ip[6] = 0x40; // don't fragment
        ip[8] = 64; // TTL
        ip[9] = 17; // UDP
        ip[12..16].copy_from_slice(&self.src_ip.octets());
        ip[16..20].copy_from_slice(&self.dst_ip.octets());
        let checksum = ip_checksum(ip);
        ip[10..12].copy_from_slice(&checksum.to_be_bytes());

        // The UDP checksum is optional for IPv4, and left as 0
        h[34..36].copy_from_slice(&self.src_port.to_be_bytes());
        h[36..38].copy_from_slice(&self.dst_port.to_be_bytes());
        h[38..40].copy_from_slice(&UDP_LEN.to_be_bytes());
        h
    }

    /// Write one whole packet into `out` (WIRE_PACKET_BYTES), with the test
    /// pattern for (`payload_frame`, the header's packet number) as its pixels.
    pub fn write_packet(
        &self,
        ip_id: u16,
        header: &SlsDetectorHeader,
        payload_frame: u64,
        out: &mut [u8],
    ) {
        assert_eq!(out.len(), WIRE_PACKET_BYTES);
        out[..ETH_IP_UDP_BYTES].copy_from_slice(&self.network_headers(ip_id));
        out[ETH_IP_UDP_BYTES..SPLIT_OFFSET].copy_from_slice(bytemuck::bytes_of(header));
        fill_payload(
            payload_frame,
            header.packet_number,
            &mut out[SPLIT_OFFSET..],
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pattern::{check_payload, make_header};

    const ROUTE: Route = Route {
        src_mac: [2, 0, 0, 0, 0, 1],
        dst_mac: [2, 0, 0, 0, 0, 2],
        src_ip: Ipv4Addr::new(192, 168, 1, 250),
        dst_ip: Ipv4Addr::new(192, 168, 1, 201),
        src_port: 40001,
        dst_port: 30007,
    };

    #[test]
    fn checksum_known_value() {
        // The worked example from RFC 1071, section 3
        let data = [0x00, 0x01, 0xf2, 0x03, 0xf4, 0xf5, 0xf6, 0xf7];
        assert_eq!(ip_checksum(&data), !0xddf2);
    }

    #[test]
    fn network_headers_are_valid() {
        let h = ROUTE.network_headers(0x1234);
        assert_eq!(&h[0..6], &ROUTE.dst_mac);
        assert_eq!(&h[6..12], &ROUTE.src_mac);
        assert_eq!(h[12..14], [0x08, 0x00]);
        // A header including its own checksum sums to zero
        assert_eq!(ip_checksum(&h[14..34]), 0);
        assert_eq!(
            u16::from_be_bytes([h[16], h[17]]) as usize,
            WIRE_PACKET_BYTES - 14
        );
        assert_eq!(h[18..20], [0x12, 0x34]);
        assert_eq!(h[36..38], 30007u16.to_be_bytes());
        assert_eq!(
            u16::from_be_bytes([h[38], h[39]]) as usize,
            WIRE_PACKET_BYTES - 34
        );
    }

    #[test]
    fn packet_carries_header_and_pattern() {
        let header = make_header(77, 5);
        let mut out = vec![0u8; WIRE_PACKET_BYTES];
        ROUTE.write_packet(0, &header, 77, &mut out);
        let got: SlsDetectorHeader =
            bytemuck::pod_read_unaligned(&out[ETH_IP_UDP_BYTES..SPLIT_OFFSET]);
        assert_eq!(got, header);
        assert!(got.is_valid());
        assert_eq!(check_payload(77, 5, &out[SPLIT_OFFSET..]), None);
        assert!(check_payload(78, 5, &out[SPLIT_OFFSET..]).is_some());
    }
}
