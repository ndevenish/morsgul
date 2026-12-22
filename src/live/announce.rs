//! Telling the switch where we are.
//!
//! We never send anything from the interfaces that receive, so the switch forgets which
//! of its ports they are on. It then floods the detector's packets to all of them, and
//! loses packets when that is more than a port can carry. A gratuitous ARP from each
//! interface reminds it.

use std::io;
use std::net::Ipv4Addr;
use std::panic::{UnwindSafe, catch_unwind};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use pnet::datalink;
use pnet::ipnetwork::IpNetwork;
use socket2::Socket;
use tokio::runtime::Handle;
use tracing::{info, warn};

use crate::utils::raw_socket_on;

/// Switches usually remember an address for 5 to 30 minutes, but forget at once if they
/// restart or a link drops. This limits how long the flooding lasts after that.
const INTERVAL: Duration = Duration::from_secs(10);

/// The shortest Ethernet frame, without its checksum
const FRAME_BYTES: usize = 60;

/// A broadcast ARP request for our own address, from our own address
fn gratuitous_arp(mac: [u8; 6], ip: Ipv4Addr) -> [u8; FRAME_BYTES] {
    let mut frame = [0; FRAME_BYTES];
    frame[..6].fill(0xff);
    frame[6..12].copy_from_slice(&mac);
    frame[12..14].copy_from_slice(&[0x08, 0x06]); // ARP
    // Ethernet, IPv4, their address lengths, request
    frame[14..22].copy_from_slice(&[0, 1, 0x08, 0, 6, 4, 0, 1]);
    frame[22..28].copy_from_slice(&mac);
    frame[28..32].copy_from_slice(&ip.octets());
    // 32..38 is the address being asked for: unknown, so zero
    frame[38..42].copy_from_slice(&ip.octets());
    frame
}

/// Announce one interface. Looks everything up each time, in case it has changed.
fn announce(netdev: &str) -> Result<()> {
    let interface = datalink::interfaces()
        .into_iter()
        .find(|i| i.name == netdev)
        .context("no such interface")?;
    let mac = interface.mac.context("it has no MAC address")?;
    // Without an address this is an ARP probe, which the switch learns from just as well
    let ip = interface
        .ips
        .iter()
        .find_map(|ip| match ip {
            IpNetwork::V4(ip) => Some(ip.ip()),
            IpNetwork::V6(_) => None,
        })
        .unwrap_or(Ipv4Addr::UNSPECIFIED);
    let frame = gratuitous_arp(mac.octets(), ip);
    let socket = Socket::from(raw_socket_on(interface.index)?);
    socket.set_nonblocking(true)?;
    let sent = socket.send(&frame)?;
    if sent != frame.len() {
        bail!(io::Error::from(io::ErrorKind::WriteZero));
    }
    Ok(())
}

/// Turn a panic into an error. What it said has already been printed.
fn no_panic(work: impl FnOnce() -> Result<()> + UnwindSafe) -> Result<()> {
    catch_unwind(work).unwrap_or_else(|_| bail!("panicked (see above)"))
}

/// Announce these interfaces now, and then every INTERVAL for as long as the runtime lasts
pub fn start(runtime: &Handle, netdevs: &[String]) {
    let mut announcer = Announcer::new(netdevs);
    // Before returning, so that the switch knows before any packets are expected
    announcer.announce();
    runtime.spawn(async move {
        loop {
            tokio::time::sleep(INTERVAL).await;
            announcer.announce();
        }
    });
}

/// Announces interfaces, and logs when that starts or stops working
struct Announcer {
    /// Each interface, and whether the last attempt failed
    netdevs: Vec<(String, bool)>,
}

impl Announcer {
    fn new(netdevs: &[String]) -> Self {
        Announcer {
            netdevs: netdevs.iter().map(|n| (n.clone(), false)).collect(),
        }
    }

    fn announce(&mut self) {
        for (netdev, failed) in &mut self.netdevs {
            // Nothing would restart us after a panic, so it is just another failure
            let result = no_panic(|| announce(netdev));
            let failed_before = std::mem::replace(failed, result.is_err());
            match result {
                Ok(()) if failed_before => info!("Announcing {netdev} to the switch works again"),
                Ok(()) => (),
                Err(e) if !failed_before => warn!(
                    "Cannot announce {netdev} to the switch, which may flood its packets \
                     to other ports: {e:#}"
                ),
                Err(_) => (),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arp_frame() {
        let mac = [0xa0, 0x88, 0xc2, 1, 2, 3];
        let frame = gratuitous_arp(mac, Ipv4Addr::new(192, 168, 1, 201));
        #[rustfmt::skip]
        let expected = [
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xa0, 0x88, 0xc2, 1, 2, 3, 0x08, 0x06,
            0, 1, 0x08, 0, 6, 4, 0, 1,
            0xa0, 0x88, 0xc2, 1, 2, 3, 192, 168, 1, 201,
            0, 0, 0, 0, 0, 0, 192, 168, 1, 201,
        ];
        assert_eq!(frame[..42], expected);
        assert_eq!(frame[42..], [0; 18]);
    }

    #[test]
    fn panic_is_an_error() {
        assert!(no_panic(|| panic!("on purpose")).is_err());
        assert!(no_panic(|| Ok(())).is_ok());
    }

    #[test]
    fn missing_interface_is_an_error() {
        assert!(announce("no-such-netdev").is_err());
    }
}
