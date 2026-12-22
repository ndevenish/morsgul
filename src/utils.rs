use std::collections::HashMap;

use colored::Colorize;
use epicars::ServerEvent;
use tokio::sync::broadcast::error::RecvError;
use tracing::{debug, info};

use std::io;
use std::net::Ipv4Addr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

use anyhow::{Context, Result, bail};

use bytemuck::{Pod, Zeroable};
use pnet::datalink;

pub async fn watch_lifecycle(
    mut recv: tokio::sync::broadcast::Receiver<ServerEvent>,
    read: bool,
    write: bool,
) {
    let mut peers = HashMap::new();
    let mut client_id: HashMap<u64, String> = HashMap::new();
    let mut channel_names = HashMap::new();
    loop {
        let event = match recv.recv().await {
            Ok(event) => event,
            Err(RecvError::Closed) => break,
            Err(RecvError::Lagged(n)) => {
                debug!("Warning: Lagged behind in server event listening (missed {n} events)");
                continue;
            }
        };

        match event {
            ServerEvent::CircuitOpened { id, peer } => {
                peers.insert(id, peer);
            }
            ServerEvent::CircuitClose { id } => {
                peers.remove(&id);
                client_id.remove(&id);
                channel_names.remove(&id);
            }
            ServerEvent::ClientIdentified {
                circuit_id,
                client_hostname,
                client_username,
            } => {
                let user_str = format!("{}@{}", client_username.magenta(), client_hostname.blue());
                client_id.insert(circuit_id, user_str);
                channel_names.insert(circuit_id, HashMap::new());
            }
            ServerEvent::CreateChannel {
                circuit_id,
                channel_id,
                channel_name,
            } => {
                channel_names
                    .entry(circuit_id)
                    .or_insert_with(HashMap::new)
                    .insert(channel_id, channel_name);
            }
            ServerEvent::ClearChannel {
                circuit_id,
                channel_id,
            } => {
                channel_names
                    .get_mut(&circuit_id)
                    .and_then(|v| v.remove(&channel_id));
            }
            ServerEvent::Read {
                circuit_id,
                channel_id,
                success,
            } => {
                if read {
                    let user_str = &client_id.get(&circuit_id).cloned().unwrap_or_else(|| {
                        format!("(unknown user {}", circuit_id.to_string().green())
                    });
                    let channel_name = channel_names
                        .get(&circuit_id)
                        .and_then(|m| m.get(&channel_id))
                        .cloned()
                        .unwrap_or(format!("(Unknown {circuit_id}:{channel_id})"));
                    info!(
                        "{:5} {name} by {user_str}",
                        if success {
                            "Read".green()
                        } else {
                            "Read (failed) ".red()
                        },
                        name = channel_name.bold(),
                    );
                }
            }
            ServerEvent::Write {
                circuit_id,
                channel_id,
                success,
            } => {
                if write {
                    let user_str = &client_id.get(&circuit_id).cloned().unwrap_or_else(|| {
                        format!("(unknown user {}", circuit_id.to_string().green())
                    });
                    let channel_name = channel_names
                        .get(&circuit_id)
                        .and_then(|m| m.get(&channel_id))
                        .cloned()
                        .unwrap_or(format!("(Unknown {circuit_id}:{channel_id})"));
                    info!(
                        "{:5} {name} by {user_str}",
                        if success {
                            "Write".yellow()
                        } else {
                            "Write (failed)".red()
                        },
                        name = channel_name.bold(),
                    );
                }
            }
            ServerEvent::Subscribe {
                circuit_id,
                channel_id,
            } => {
                if read {
                    let user_str = &client_id.get(&circuit_id).cloned().unwrap_or_else(|| {
                        format!("(unknown user {}", circuit_id.to_string().green())
                    });
                    let channel_name = channel_names
                        .get(&circuit_id)
                        .and_then(|m| m.get(&channel_id))
                        .cloned()
                        .unwrap_or(format!("(Unknown {circuit_id}:{channel_id})"));
                    info!("{user_str} subscribed to {}", channel_name.bold());
                }
            }
            ServerEvent::Unsubscribe {
                circuit_id,
                channel_id,
            } => {
                if read {
                    let user_str = &client_id.get(&circuit_id).cloned().unwrap_or_else(|| {
                        format!("(unknown user {}", circuit_id.to_string().green())
                    });
                    let channel_name = channel_names
                        .get(&circuit_id)
                        .and_then(|m| m.get(&channel_id))
                        .cloned()
                        .unwrap_or(format!("(Unknown {circuit_id}:{channel_id})"));
                    info!("{user_str} unsubscribed from {}", channel_name.bold());
                }
            }
        }
    }
}

pub fn ball_spinner() -> impl Iterator<Item = &'static str> {
    [
        "( ●    )",
        "(  ●   )",
        "(   ●  )",
        "(    ● )",
        "(     ●)",
        "(    ● )",
        "(   ●  )",
        "(  ●   )",
        "( ●    )",
        "(●     )",
    ]
    .iter()
    .copied()
    .cycle()
}

#[repr(C)]
#[derive(Debug, Copy, Clone, Zeroable, Pod)]
pub struct DelugeTrigger {
    pub frames: u128,
    pub exptime: f32,
    pub uuid: [u8; 12],
}
impl Default for DelugeTrigger {
    fn default() -> Self {
        DelugeTrigger {
            frames: 0,
            exptime: 0.0,
            uuid: rand::random(),
        }
    }
}

pub use rxring::SlsDetectorHeader;

pub enum SlsDetectorType {
    Generic = 0,
    Eiger = 1,
    Gotthard = 2,
    Jungfrau = 3,
    ChipTestBoard = 4,
    Moench = 5,
    Mythen3 = 6,
    Gotthard2 = 7,
}

impl TryFrom<u8> for SlsDetectorType {
    type Error = ();

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(SlsDetectorType::Generic),
            1 => Ok(SlsDetectorType::Eiger),
            2 => Ok(SlsDetectorType::Gotthard),
            3 => Ok(SlsDetectorType::Jungfrau),
            4 => Ok(SlsDetectorType::ChipTestBoard),
            5 => Ok(SlsDetectorType::Moench),
            6 => Ok(SlsDetectorType::Mythen3),
            7 => Ok(SlsDetectorType::Gotthard2),
            _ => Err(()),
        }
    }
}

/// Interfaces with an IPv4 address that starts with `prefix`, in order of address
pub fn interfaces_with_prefix(prefix: u8) -> Vec<String> {
    let mut found: Vec<(Ipv4Addr, String)> = datalink::interfaces()
        .into_iter()
        .filter_map(|x| {
            let address = x.ips.iter().find_map(|ip| match ip {
                pnet::ipnetwork::IpNetwork::V4(ip) if ip.ip().octets()[0] == prefix => {
                    Some(ip.ip())
                }
                _ => None,
            })?;
            Some((address, x.name))
        })
        .collect();
    found.sort();
    found.into_iter().map(|(_, name)| name).collect()
}

/// An unbound raw packet socket. Fails with PermissionDenied without
/// CAP_NET_RAW.
pub fn raw_socket() -> io::Result<OwnedFd> {
    // Protocol 0: do not queue received packets
    // SAFETY: a plain system call, whose result is checked before being owned
    unsafe {
        let fd = libc::socket(libc::AF_PACKET, libc::SOCK_RAW | libc::SOCK_CLOEXEC, 0);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(OwnedFd::from_raw_fd(fd))
    }
}

/// A raw packet socket that sends whole Ethernet frames out of one interface
pub fn raw_socket_on(interface_index: u32) -> io::Result<OwnedFd> {
    let socket = raw_socket()?;
    // SAFETY: sockaddr_ll is plain data, for which all-zero is valid
    let mut addr: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
    addr.sll_family = libc::AF_PACKET as u16;
    addr.sll_ifindex = interface_index as i32;
    // SAFETY: `addr` outlives the call, and the length is its own size
    let rc = unsafe {
        libc::bind(
            socket.as_raw_fd(),
            (&raw const addr).cast(),
            size_of_val(&addr) as libc::socklen_t,
        )
    };
    match rc {
        0 => Ok(socket),
        _ => Err(io::Error::last_os_error()),
    }
}

/// Fail with instructions if we do not have CAP_NET_RAW. `what` needs it.
pub fn check_raw_permission(what: &str) -> Result<()> {
    match raw_socket() {
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            let exe = std::env::current_exe()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|_| "PROGRAM".to_string());
            bail!(
                "{what} needs CAP_NET_RAW, which this process does not have.\n\
                 Run as root, or grant it (again after every rebuild) with:\n\
                 \n    sudo setcap cap_net_raw+ep {exe}\n"
            )
        }
        Err(e) => Err(e).context("cannot open a raw packet socket"),
        Ok(_) => Ok(()),
    }
}
