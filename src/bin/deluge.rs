//! Deluge
//!
//! Flood a Jungfrau receiver with test data, in place of the detector.
//!
//! Whole Ethernet frames are sent through AF_PACKET sockets, so that traffic
//! between two interfaces of the same host really goes out of one and into the
//! other. (Ordinary UDP between two local addresses never leaves the kernel.)
//! This needs root or CAP_NET_RAW.
//!
//! By default each stream sends complete, in-order images, with pixels that
//! depend only on the packet number (`rx-probe --static-payload`). With
//! `--scenario`, packets are lost and reordered according to
//! `rxring::scenario`, and pixels depend on the frame number too.
//!
//! Without `--frames` it waits for broadcasts from `deluge-trigger`.
//!
//! Port of rxproto's C++ `tx_probe`.
use std::{
    io,
    net::{Ipv4Addr, UdpSocket},
    os::fd::{AsRawFd, OwnedFd},
    str::FromStr,
    sync::{Arc, mpsc},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use bytemuck::bytes_of;
use clap::Parser;
use morgul_gpu::gains;
use morgul_gpu::pedestals::expected_mode;
use morsgul::utils::{DelugeTrigger, check_raw_permission, raw_socket_on};
use pnet::datalink::{self, MacAddr};
use rxring::SlsDetectorHeader;
use rxring::header::{
    ETH_IP_UDP_BYTES, FRAME_BYTES, PACKETS_PER_FRAME, PAYLOAD_BYTES, SPLIT_OFFSET,
    WIRE_PACKET_BYTES,
};
use rxring::packet::Route;
use rxring::pattern::{dark_value, make_header};
use rxring::scenario::{Fault, ScenarioConfig, generate};

/// Source UDP port, as used by tx_probe
const SOURCE_PORT: u16 = 40001;
/// Packets per sendmmsg call
const SEND_BATCH: usize = 32;

#[derive(Parser, Debug)]
#[command(version, about, long_about=None)]
struct Args {
    /// Interface to send from, and the MAC and IP address to send to, e.g.
    /// "ens3f1np1,a0:88:c2:cd:40:de,192.168.1.201". Repeat for more ports.
    #[arg(long, required = true)]
    link: Vec<Link>,

    /// Streams to send on each link. Ports count up across all links.
    #[arg(long, default_value_t = 9)]
    streams: usize,

    /// The first target port to send data to
    #[arg(long, short, default_value_t = 30000)]
    target_port: u16,

    /// Source IP address to put in the packets
    #[arg(long, default_value = "192.168.1.250")]
    source_ip: Ipv4Addr,

    /// The port to listen for broadcast triggers on
    #[arg(default_value_t = 9999, long)]
    trigger_port: u16,

    /// Send this many images now, then exit, instead of waiting for triggers
    #[arg(long)]
    frames: Option<u64>,

    /// With --frames: seconds per image. 0 sends as fast as possible.
    #[arg(long, default_value_t = 0.0, requires = "frames")]
    exptime: f32,

    /// Frame number of the first image. Later acquisitions carry on counting.
    #[arg(long, default_value_t = 1000)]
    first_frame: u64,

    /// Pin the streams to consecutive cores, starting with this one
    #[arg(long)]
    first_core: Option<usize>,

    /// Lose and reorder packets, and give every image different pixels
    #[arg(long)]
    scenario: bool,

    /// Send a pedestal run: F images in each loop, and L loops for each forced gain.
    /// The number of images is 2*F*L, whatever --frames or the trigger says.
    #[arg(long, value_name = "F,L", value_parser = parse_pedestal, conflicts_with = "scenario")]
    pedestal: Option<(u32, u32)>,

    /// Pedestal runs: do not set the forced gain bits in the packet headers
    #[arg(long, requires = "pedestal")]
    no_gain_flags: bool,

    /// Send dark images like those of a pedestal run, with this much added to
    /// every pixel (in detector units, G0)
    #[arg(long, value_name = "ADU", conflicts_with_all = ["scenario", "pedestal"])]
    signal: Option<u16>,

    /// Send the images in this file on every stream: raw 16-bit half modules, one after
    /// another. With --pedestal, that is only used for the header flags.
    #[arg(long, value_name = "FILE", conflicts_with_all = ["scenario", "signal"])]
    replay: Option<std::path::PathBuf>,

    /// Send the images of --replay this many times over
    #[arg(
        long,
        default_value_t = 1,
        requires = "replay",
        conflicts_with = "pedestal"
    )]
    repeat: u64,

    /// Do not send this stream at all. Can be repeated.
    #[arg(long, value_name = "STREAM")]
    silent: Vec<usize>,

    /// Make a stream say that it is in another's position. Can be repeated.
    #[arg(long = "pose", value_name = "STREAM,AS", value_parser = parse_pose)]
    poses: Vec<(usize, usize)>,

    /// Pedestal runs: this stream stays in G0, as if broken. Can be repeated.
    #[arg(long, value_name = "STREAM", requires = "pedestal")]
    broken: Vec<usize>,

    /// Pedestal runs and --signal: lose this image, on every stream. Can be repeated.
    #[arg(long, value_name = "INDEX")]
    lose_image: Vec<u64>,

    /// Scenario seed for the first stream; stream N uses seed + N
    #[arg(long, default_value_t = 1, requires = "scenario")]
    seed: u64,

    /// Chance that a packet is lost
    #[arg(long, default_value_t = 0.0, requires = "scenario")]
    drop: f64,

    /// Chance that a packet swaps places with the next one
    #[arg(long, default_value_t = 0.0, requires = "scenario")]
    swap: f64,
}

fn parse_pedestal(s: &str) -> Result<(u32, u32), String> {
    let (f, l) = s.split_once(',').ok_or("expected F,L")?;
    let number = |v: &str| v.parse::<u32>().map_err(|e| format!("'{v}': {e}"));
    match (number(f)?, number(l)?) {
        (f, l) if f > 0 && l > 0 => Ok((f, l)),
        _ => Err("F and L must be at least 1".to_string()),
    }
}

/// Images that look like the detector's
#[derive(Debug, Clone)]
struct Simulation {
    pedestal: Option<(u32, u32)>,
    gain_flags: bool,
    broken: bool,
    signal: u16,
    lose_images: Vec<u64>,
    /// Send these instead of simulated images
    replay: Option<Arc<Vec<u8>>>,
    repeat: u64,
}

#[derive(Debug, Clone)]
struct Link {
    interface: String,
    mac: MacAddr,
    ip: Ipv4Addr,
}

impl FromStr for Link {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let [interface, mac, ip] = s.split(',').collect::<Vec<_>>()[..] else {
            return Err("expected INTERFACE,MAC,IP".to_string());
        };
        Ok(Link {
            interface: interface.to_string(),
            mac: mac.parse().map_err(|e| format!("bad MAC '{mac}': {e}"))?,
            ip: ip.parse().map_err(|e| format!("bad IP '{ip}': {e}"))?,
        })
    }
}

/// A socket that sends whole Ethernet frames out of one interface
struct RawSender(OwnedFd);

impl RawSender {
    fn new(interface_index: u32) -> io::Result<Self> {
        let sender = RawSender(raw_socket_on(interface_index)?);
        // Hand packets straight to the driver, skipping traffic control
        sender.set_option(libc::SOL_PACKET, libc::PACKET_QDISC_BYPASS, 1)?;
        let buffer = 64 * 1024 * 1024;
        // SO_SNDBUFFORCE can pass the system limit, but needs CAP_NET_ADMIN
        sender
            .set_option(libc::SOL_SOCKET, libc::SO_SNDBUFFORCE, buffer)
            .or_else(|_| sender.set_option(libc::SOL_SOCKET, libc::SO_SNDBUF, buffer))?;
        Ok(sender)
    }

    fn set_option(&self, level: i32, name: i32, value: i32) -> io::Result<()> {
        // SAFETY: `value` outlives the call, and the length is its own size
        let rc = unsafe {
            libc::setsockopt(
                self.0.as_raw_fd(),
                level,
                name,
                (&raw const value).cast(),
                size_of_val(&value) as libc::socklen_t,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    /// Send up to SEND_BATCH packets of WIRE_PACKET_BYTES, stored end to end,
    /// waiting whenever the interface is busy
    fn send_batch(&self, packets: &[u8]) -> io::Result<()> {
        let (packets, rest) = packets.as_chunks::<WIRE_PACKET_BYTES>();
        assert!(rest.is_empty() && packets.len() <= SEND_BATCH);
        // SAFETY: both are plain data, for which all-zero is valid
        let mut iov: [libc::iovec; SEND_BATCH] = unsafe { std::mem::zeroed() };
        let mut msgs: [libc::mmsghdr; SEND_BATCH] = unsafe { std::mem::zeroed() };
        for ((packet, iov), msg) in packets.iter().zip(&mut iov).zip(&mut msgs) {
            iov.iov_base = packet.as_ptr().cast_mut().cast();
            iov.iov_len = packet.len();
            msg.msg_hdr.msg_iov = iov;
            msg.msg_hdr.msg_iovlen = 1;
        }
        let mut todo = &mut msgs[..packets.len()];
        while !todo.is_empty() {
            // SAFETY: `todo` points at `iov`, which points at `packets`. All
            // outlive the call, and sending does not write to the packets.
            let sent = unsafe {
                libc::sendmmsg(
                    self.0.as_raw_fd(),
                    todo.as_mut_ptr(),
                    todo.len() as libc::c_uint,
                    0,
                )
            };
            if sent < 0 {
                let e = io::Error::last_os_error();
                match e.raw_os_error() {
                    Some(libc::EAGAIN | libc::ENOBUFS | libc::EINTR) => continue,
                    _ => return Err(e),
                }
            }
            todo = &mut todo[sent as usize..];
        }
        Ok(())
    }
}

/// Wait until `due`: sleep while it is far off, then spin
fn wait_until(due: Instant) {
    loop {
        let left = due.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        } else if left > Duration::from_micros(200) {
            thread::sleep(left - Duration::from_micros(100));
        } else {
            std::hint::spin_loop();
        }
    }
}

fn parse_pose(s: &str) -> Result<(usize, usize), String> {
    let (stream, pose) = s.split_once(',').ok_or("expected STREAM,AS")?;
    let number = |s: &str| s.parse().map_err(|e| format!("bad stream '{s}': {e}"));
    Ok((number(stream)?, number(pose)?))
}

/// One stream: a half module, sending to one UDP port
struct Stream {
    sender: RawSender,
    route: Route,
    /// Number, from 0
    index: usize,
    /// (row, column) to say it is from
    position: (usize, usize),
    next_frame: u64,
    scenario: Option<ScenarioConfig>,
    simulation: Option<Simulation>,
    silent: bool,
}

impl Stream {
    fn header(&self, frame: u64, packet: u32, exptime: f32) -> SlsDetectorHeader {
        let mut header = make_header(frame, packet);
        header.module_id = (self.index / 2) as u16;
        let (row, column) = self.position;
        header.row = row as u16;
        header.column = column as u16;
        if exptime > 0.0 {
            header.exposure_length = (exptime * 1e7) as u32; // 100 ns units
        }
        header
    }

    /// Send one acquisition, returning the number of packets sent
    fn send(&mut self, frames: u64, exptime: f32) -> io::Result<u64> {
        let pedestal = self.simulation.as_ref().and_then(|s| s.pedestal);
        let replay = self.simulation.as_ref().and_then(|s| s.replay.as_ref());
        let frames = match (replay, pedestal) {
            (Some(r), _) => {
                (r.len() / FRAME_BYTES) as u64 * self.simulation.as_ref().unwrap().repeat
            }
            (_, Some((f, l))) => 2 * f as u64 * l as u64,
            _ => frames,
        };
        let first_frame = self.next_frame;
        self.next_frame += frames;
        if self.silent {
            return Ok(0);
        }
        if let Some(simulation) = &self.simulation {
            return self.send_simulation(simulation, first_frame, frames, exptime);
        }
        match self.scenario.clone() {
            None => self.send_perfect(first_frame, frames, exptime),
            Some(config) => self.send_scenario(
                &ScenarioConfig {
                    first_frame,
                    frames: frames as usize,
                    ..config
                },
                exptime,
            ),
        }
    }

    /// Complete images. The packets are built once, and only their SLS headers
    /// rewritten for each image, to be fast enough to fill the link.
    fn send_perfect(&self, first_frame: u64, frames: u64, exptime: f32) -> io::Result<u64> {
        let mut image = vec![0u8; PACKETS_PER_FRAME * WIRE_PACKET_BYTES];
        let packets = image.as_chunks_mut::<WIRE_PACKET_BYTES>().0;
        for (p, out) in packets.iter_mut().enumerate() {
            let header = self.header(first_frame, p as u32, exptime);
            self.route.write_packet(0, &header, 0, out);
        }
        let start = Instant::now();
        for i in 0..frames {
            let packets = image.as_chunks_mut::<WIRE_PACKET_BYTES>().0;
            for (p, out) in packets.iter_mut().enumerate() {
                let header = self.header(first_frame + i, p as u32, exptime);
                out[ETH_IP_UDP_BYTES..SPLIT_OFFSET].copy_from_slice(bytes_of(&header));
            }
            wait_until(start + Duration::from_secs_f64(exptime as f64 * i as f64));
            for batch in image.chunks(SEND_BATCH * WIRE_PACKET_BYTES) {
                self.sender.send_batch(batch)?;
            }
        }
        Ok(frames * PACKETS_PER_FRAME as u64)
    }

    /// One image for each gain mode is made in advance, and sent as needed
    fn send_simulation(
        &self,
        simulation: &Simulation,
        first_frame: u64,
        frames: u64,
        exptime: f32,
    ) -> io::Result<u64> {
        let mut images: Vec<Vec<u8>> = (0..3u8)
            .map(|mode| {
                let mut image = vec![0u8; PACKETS_PER_FRAME * WIRE_PACKET_BYTES];
                let packets = image.as_chunks_mut::<WIRE_PACKET_BYTES>().0;
                for (p, out) in packets.iter_mut().enumerate() {
                    let header = self.header(first_frame, p as u32, exptime);
                    self.route.write_packet(0, &header, 0, out);
                    let pixels = out[SPLIT_OFFSET..].as_chunks_mut::<2>().0;
                    for (i, pixel) in pixels.iter_mut().enumerate() {
                        let index = p * PAYLOAD_BYTES / 2 + i;
                        let value = dark_value(self.index, index, mode) + simulation.signal;
                        let gain_bits = [0b00, 0b01, 0b11][mode as usize] << 14;
                        *pixel = (gain_bits | value.min(0x3fff)).to_ne_bytes();
                    }
                }
                image
            })
            .collect();
        let mut sent = 0;
        let start = Instant::now();
        for i in (0..frames).filter(|i| !simulation.lose_images.contains(i)) {
            let mode = match simulation.pedestal {
                Some((f, l)) if !simulation.broken => expected_mode(i, f, l),
                _ => 0,
            };
            let image = &mut images[mode as usize];
            let packets = image.as_chunks_mut::<WIRE_PACKET_BYTES>().0;
            if let Some(replay) = &simulation.replay {
                let n = i as usize % (replay.len() / FRAME_BYTES);
                let pixels = &replay[n * FRAME_BYTES..][..FRAME_BYTES];
                let payloads = pixels.as_chunks::<PAYLOAD_BYTES>().0;
                for (out, payload) in packets.iter_mut().zip(payloads) {
                    out[SPLIT_OFFSET..].copy_from_slice(payload);
                }
            }
            for (p, out) in packets.iter_mut().enumerate() {
                let mut header = self.header(first_frame + i, p as u32, exptime);
                if simulation.gain_flags {
                    header.daq_info |= [0b00, 0b01, 0b11][mode as usize] << 12;
                }
                out[ETH_IP_UDP_BYTES..SPLIT_OFFSET].copy_from_slice(bytes_of(&header));
            }
            wait_until(start + Duration::from_secs_f64(exptime as f64 * i as f64));
            for batch in image.chunks(SEND_BATCH * WIRE_PACKET_BYTES) {
                self.sender.send_batch(batch)?;
            }
            sent += PACKETS_PER_FRAME as u64;
        }
        Ok(sent)
    }

    /// Packets lost and reordered as `config` says, spread evenly over time
    fn send_scenario(&self, config: &ScenarioConfig, exptime: f32) -> io::Result<u64> {
        let arrivals = generate(config);
        let period = exptime as f64 / PACKETS_PER_FRAME as f64;
        let mut packet = vec![0u8; WIRE_PACKET_BYTES];
        let start = Instant::now();
        for (i, arrival) in arrivals.iter().enumerate() {
            let mut header = self.header(arrival.frame, arrival.packet, exptime);
            if arrival.fault == Fault::BadVersion {
                header.version = 99;
            }
            self.route
                .write_packet(i as u16, &header, arrival.frame, &mut packet);
            wait_until(start + Duration::from_secs_f64(period * i as f64));
            self.sender.send_batch(&packet)?;
        }
        Ok(arrivals.len() as u64)
    }
}

/// The stream threads, and how to talk to them
struct Streams {
    start: Vec<mpsc::Sender<DelugeTrigger>>,
    done: mpsc::Receiver<io::Result<u64>>,
}

impl Streams {
    fn launch(args: &Args) -> Result<Self> {
        let count = args.link.len() * args.streams;
        ensure!(count > 0, "no streams to send");
        ensure!(
            args.target_port as usize + count - 1 <= u16::MAX as usize,
            "{count} streams from port {} go past the last port",
            args.target_port
        );
        let replay = match &args.replay {
            Some(file) => {
                let images = std::fs::read(file)
                    .with_context(|| format!("cannot read {}", file.display()))?;
                ensure!(
                    !images.is_empty() && images.len().is_multiple_of(FRAME_BYTES),
                    "{} is not whole half-module images",
                    file.display()
                );
                Some(Arc::new(images))
            }
            None => None,
        };
        let interfaces = datalink::interfaces();
        let (done_tx, done) = mpsc::channel();
        let mut start = Vec::new();
        for index in 0..count {
            let link = &args.link[index / args.streams];
            let interface = interfaces
                .iter()
                .find(|i| i.name == link.interface)
                .with_context(|| format!("no interface called {}", link.interface))?;
            let src_mac = interface
                .mac
                .with_context(|| format!("{} has no MAC address", link.interface))?;
            let pose = args.poses.iter().find(|(stream, _)| *stream == index);
            let mut stream = Stream {
                position: gains::position_of_stream(
                    gains::JF9M,
                    pose.map_or(index, |(_, pose)| *pose),
                ),
                sender: RawSender::new(interface.index)
                    .with_context(|| format!("cannot send on {}", link.interface))?,
                route: Route {
                    src_mac: src_mac.octets(),
                    dst_mac: link.mac.octets(),
                    src_ip: args.source_ip,
                    dst_ip: link.ip,
                    src_port: SOURCE_PORT,
                    dst_port: args.target_port + index as u16,
                },
                index,
                next_frame: args.first_frame,
                scenario: args.scenario.then(|| ScenarioConfig {
                    seed: args.seed + index as u64,
                    drop_prob: args.drop,
                    swap_prob: args.swap,
                    ..Default::default()
                }),
                simulation: (args.pedestal.is_some() || args.signal.is_some() || replay.is_some())
                    .then(|| Simulation {
                        pedestal: args.pedestal,
                        gain_flags: !args.no_gain_flags,
                        broken: args.broken.contains(&index),
                        signal: args.signal.unwrap_or(0),
                        lose_images: args.lose_image.clone(),
                        replay: replay.clone(),
                        repeat: args.repeat,
                    }),
                silent: args.silent.contains(&index),
            };
            if index % args.streams == 0 {
                println!(
                    "{} -> {} ({}), ports {}-{}",
                    link.interface,
                    link.ip,
                    link.mac,
                    stream.route.dst_port,
                    stream.route.dst_port as usize + args.streams - 1
                );
            }
            let core = args.first_core.map(|c| c + index);
            let (tx, rx) = mpsc::channel::<DelugeTrigger>();
            let done = done_tx.clone();
            thread::spawn(move || {
                if let Some(id) = core
                    && !core_affinity::set_for_current(core_affinity::CoreId { id })
                {
                    eprintln!("Warning: could not pin to core {id}");
                }
                for t in rx {
                    if done.send(stream.send(t.frames as u64, t.exptime)).is_err() {
                        break;
                    }
                }
            });
            start.push(tx);
        }
        Ok(Streams { start, done })
    }

    /// Send one acquisition on every stream and wait for them all to finish
    fn run(&self, trigger: DelugeTrigger) -> Result<()> {
        println!(
            "Sending {} images per stream{}",
            trigger.frames,
            if trigger.exptime > 0.0 {
                format!(" at {:.0} Hz", 1.0 / trigger.exptime)
            } else {
                " as fast as possible".to_string()
            }
        );
        let start = Instant::now();
        for tx in &self.start {
            tx.send(trigger).context("a stream thread has died")?;
        }
        let mut packets = 0;
        for _ in &self.start {
            packets += self
                .done
                .recv()
                .context("a stream thread has died")?
                .context("sending failed")?;
        }
        let seconds = start.elapsed().as_secs_f64();
        println!(
            "Sent {packets} packets in {seconds:.2} s ({:.0} packets/s, {:.2} Gb/s)",
            packets as f64 / seconds,
            (packets * WIRE_PACKET_BYTES as u64 * 8) as f64 / seconds / 1e9
        );
        Ok(())
    }
}

fn main() -> Result<()> {
    let args = Args::parse();
    check_raw_permission("sending raw packets")?;
    ensure!(
        args.exptime.is_finite() && args.exptime >= 0.0,
        "bad --exptime {}",
        args.exptime
    );
    let streams = Streams::launch(&args)?;

    if let Some(frames) = args.frames {
        return streams.run(DelugeTrigger {
            frames: frames as u128,
            exptime: args.exptime,
            ..Default::default()
        });
    }

    let socket = UdpSocket::bind(("0.0.0.0", args.trigger_port))
        .with_context(|| format!("cannot listen on port {}", args.trigger_port))?;
    println!("Waiting for triggers on port {}", args.trigger_port);
    let mut last_uuid = None;
    // One byte too long, so an oversized message is not mistaken for a trigger
    let mut buf = [0u8; size_of::<DelugeTrigger>() + 1];
    loop {
        let (size, from) = socket.recv_from(&mut buf)?;
        let Ok(trigger) = bytemuck::try_pod_read_unaligned::<DelugeTrigger>(&buf[..size]) else {
            eprintln!("Ignoring {size} bytes from {from}: not a trigger");
            continue;
        };
        if !trigger.exptime.is_finite()
            || trigger.exptime < 0.0
            || u64::try_from(trigger.frames).is_err()
        {
            eprintln!("Ignoring nonsense trigger from {from}: {trigger:?}");
            continue;
        }
        // deluge-trigger broadcasts on every interface, so the same trigger can
        // arrive more than once
        if last_uuid == Some(trigger.uuid) {
            continue;
        }
        last_uuid = Some(trigger.uuid);
        streams.run(trigger)?;
    }
}
