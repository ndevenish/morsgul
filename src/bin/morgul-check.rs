//! Take the place of the writer, and check the images against what `deluge` sent

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytemuck::cast_slice;
use clap::Parser;
use morgul_gpu::{PIXELS, gains};
use morsgul::live::calibration::energy_kev;
use rxring::header::PAYLOAD_BYTES;
use rxring::pattern::{check_payload, is_zero_payload};
use serde::Deserialize;

#[derive(Parser, Clone)]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    #[arg(long, default_value_t = 31001)]
    zmq_port: u16,
    #[arg(long, default_value_t = 9)]
    streams: u16,
    /// As given to `deluge`: frame number of the first image
    #[arg(long, default_value_t = 1000)]
    first_frame: u64,
    /// The sender is using the same pixels for every image
    #[arg(long)]
    static_payload: bool,
    /// The sender is using --signal with this value, so check corrected images
    #[arg(long, requires = "gain_maps")]
    signal: Option<u16>,
    #[arg(long)]
    gain_maps: Option<std::path::PathBuf>,
    /// Angstrom, for --signal
    #[arg(long, default_value_t = 1.0)]
    wavelength: f64,
    /// Check the pixels of one image in this many
    #[arg(long, default_value_t = 1)]
    verify_every: u64,
    /// Save every message to files in this directory, instead of checking the pixels.
    /// Adds to files that are already there.
    #[arg(long, value_name = "DIR")]
    record: Option<std::path::PathBuf>,
    /// Stop when nothing has arrived for this many seconds
    #[arg(long, default_value_t = 3.0)]
    idle: f32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Header {
    acquisition: u32,
    frame_index: u64,
    row: u16,
    column: u16,
    shape: (u16, u16),
    bitmode: u8,
    /// C++ morgul does not say
    #[serde(default)]
    corrected: bool,
}

/// What one stream got in one run
#[derive(Default)]
struct Seen {
    indices: BTreeSet<u64>,
    /// (row, column)
    positions: BTreeSet<(u16, u16)>,
    repeated: u64,
    corrected: u64,
    verified: u64,
    corrupt: u64,
    packets_missing: u64,
    bytes: u64,
}

/// What a corrected image should be: the dark image is the same as in the pedestal
/// run, so only the signal is left. It is also turned upside down.
fn expected_photons(args: &Args, (row, column): (u16, u16)) -> Result<Option<Vec<u16>>> {
    let (Some(signal), Some(maps)) = (args.signal, &args.gain_maps) else {
        return Ok(None);
    };
    let (row, column) = (row as usize, column as usize);
    let map = gains::load(maps, gains::JF9M[row / 2][column], row % 2)?;
    let energy = energy_kev(args.wavelength).context("bad wavelength")? as f32 as f64;
    let photons = |gain: &f64| (signal as f64 / (gain * energy)) as f32;
    let rows = map[..PIXELS].as_chunks::<1024>().0.iter().rev();
    Ok(Some(
        rows.flatten()
            .map(|g| photons(g).round_ties_even().max(0.0) as u16)
            .collect(),
    ))
}

fn check_stream(args: &Args, stream: u16) -> Result<BTreeMap<u32, Seen>> {
    let socket = zmq::Context::new().socket(zmq::PULL)?;
    socket.set_rcvhwm(1000)?;
    socket.set_rcvtimeo(100)?;
    socket.connect(&format!("tcp://{}:{}", args.host, args.zmq_port + stream))?;
    let mut expected = None;
    let mut last_position = None;
    let mut seen = BTreeMap::<u32, Seen>::new();
    let mut last = None;
    let mut received = 0u64;
    let started = Instant::now();
    loop {
        let message = match socket.recv_multipart(0) {
            Ok(m) => m,
            Err(zmq::Error::EAGAIN) => {
                let quiet = last.map_or(started.elapsed() / 5, |t: Instant| t.elapsed());
                if quiet > Duration::from_secs_f32(args.idle) {
                    return Ok(seen);
                }
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        last = Some(Instant::now());
        let [header, chunk] = &message[..] else {
            bail!("expected 2 parts, got {}", message.len());
        };
        let header: Header = serde_json::from_slice(header)?;
        if (header.shape, header.bitmode) != ((1024, 256), 16) {
            bail!("unexpected image shape or bit depth");
        }
        let position = (header.row, header.column);
        if last_position != Some(position) {
            expected = expected_photons(args, position)?;
        }
        last_position = Some(position);
        let run = seen.entry(header.acquisition).or_default();
        run.positions.insert(position);
        run.bytes += chunk.len() as u64;
        run.repeated += !run.indices.insert(header.frame_index) as u64;
        run.corrected += header.corrected as u64;
        received += 1;
        if let Some(dir) = &args.record {
            // Native lengths of the two parts, then the parts
            let name = format!("{}_{stream:02}", header.acquisition);
            let mut file = std::fs::File::options()
                .create(true)
                .append(true)
                .open(dir.join(name))?;
            file.write_all(&(message[0].len() as u32).to_le_bytes())?;
            file.write_all(&(chunk.len() as u32).to_le_bytes())?;
            file.write_all(&message[0])?;
            file.write_all(chunk)?;
            continue;
        }
        if !received.is_multiple_of(args.verify_every) {
            continue;
        }
        let image = morgul_gpu::decompress(chunk)?;
        if let (true, Some(expected)) = (header.corrected, &expected) {
            run.verified += 1;
            run.corrupt += (image != *expected) as u64;
            continue;
        }
        if args.signal.is_some() {
            continue; // raw, and not one of the patterns
        }
        let sent_as = if args.static_payload {
            0
        } else {
            args.first_frame + header.frame_index
        };
        run.verified += 1;
        let mut good = true;
        for (p, data) in cast_slice::<u16, u8>(&image)
            .as_chunks::<PAYLOAD_BYTES>()
            .0
            .iter()
            .enumerate()
        {
            if is_zero_payload(data) {
                run.packets_missing += 1;
            } else {
                good &= check_payload(sent_as, p as u32, data).is_none();
            }
        }
        run.corrupt += !good as u64;
    }
}

fn main() -> Result<()> {
    let args = Args::parse();
    if let Some(dir) = &args.record {
        std::fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    }
    let threads: Vec<_> = (0..args.streams)
        .map(|i| {
            let args = args.clone();
            std::thread::spawn(move || check_stream(&args, i))
        })
        .collect();
    let mut runs = BTreeMap::<u32, Vec<Seen>>::new();
    for (i, t) in threads.into_iter().enumerate() {
        match t.join().expect("a checking thread panicked") {
            Ok(seen) => {
                for (run, s) in seen {
                    runs.entry(run).or_default().push(s);
                }
            }
            Err(e) => bail!("stream {i}: {e}"),
        }
    }
    let mut good = !runs.is_empty();
    for (run, streams) in &runs {
        let sum = |f: fn(&Seen) -> u64| streams.iter().map(f).sum::<u64>();
        let first = streams.iter().filter_map(|s| s.indices.first()).min();
        let last = streams.iter().filter_map(|s| s.indices.last()).max();
        println!(
            "run {run}: {} streams, {} images (index {}-{}), {} repeated, {} corrected, {:.2} GB; checked {}: {} corrupt, {} packets missing",
            streams.len(),
            sum(|s| s.indices.len() as u64),
            first.unwrap_or(&0),
            last.unwrap_or(&0),
            sum(|s| s.repeated),
            sum(|s| s.corrected),
            sum(|s| s.bytes) as f64 / 1e9,
            sum(|s| s.verified),
            sum(|s| s.corrupt),
            sum(|s| s.packets_missing),
        );
        good &= sum(|s| s.corrupt + s.repeated) == 0;
        let positions: BTreeSet<_> = streams.iter().flat_map(|s| &s.positions).collect();
        if positions.len() != streams.len() || streams.iter().any(|s| s.positions.len() != 1) {
            println!("run {run}: streams moved, or are from the same place");
            good = false;
        }
    }
    if !good {
        bail!("no images, or bad images");
    }
    Ok(())
}
