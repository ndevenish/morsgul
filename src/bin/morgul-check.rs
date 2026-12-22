//! Take the place of the writer, and check the images against what `deluge` sent

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::sync::{Arc, Mutex};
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
    /// Check the pixels of one image in this many, or 0 for none. Images from a real
    /// detector do not have the pattern that this looks for.
    #[arg(long, default_value_t = 1)]
    verify_every: u64,
    /// Save every message to files in this directory, instead of checking the pixels.
    /// Adds to files that are already there.
    #[arg(long, value_name = "DIR")]
    record: Option<std::path::PathBuf>,
    /// Stop when nothing has arrived for this many seconds. Otherwise, keep going until
    /// Ctrl-C.
    #[arg(long)]
    idle: Option<f32>,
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
    summary: Summary,
}

#[derive(Default, Clone)]
struct Summary {
    images: u64,
    first: u64,
    final_index: u64,
    /// (row, column)
    positions: BTreeSet<(u16, u16)>,
    repeated: u64,
    corrected: u64,
    verified: u64,
    corrupt: u64,
    packets_missing: u64,
    bytes: u64,
    last: Option<Instant>,
}

impl Seen {
    fn add(&mut self, header: &Header, bytes: usize) {
        let index = header.frame_index;
        let is_new = self.indices.insert(index);
        let s = &mut self.summary;
        s.first = if s.images == 0 {
            index
        } else {
            s.first.min(index)
        };
        s.final_index = s.final_index.max(index);
        s.images += is_new as u64;
        s.repeated += !is_new as u64;
        s.positions.insert((header.row, header.column));
        s.corrected += header.corrected as u64;
        s.bytes += bytes as u64;
        s.last = Some(Instant::now());
    }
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

/// `runs` is what this stream got in each run
fn check_stream(args: &Args, stream: u16, runs: &Mutex<BTreeMap<u32, Seen>>) -> Result<()> {
    let socket = zmq::Context::new().socket(zmq::PULL)?;
    socket.set_rcvhwm(1000)?;
    socket.set_rcvtimeo(100)?;
    socket.connect(&format!("tcp://{}:{}", args.host, args.zmq_port + stream))?;
    let mut expected = None;
    let mut last_position = None;
    let mut last = None;
    let mut received = 0u64;
    let started = Instant::now();
    loop {
        let message = match socket.recv_multipart(0) {
            Ok(m) => m,
            Err(zmq::Error::EAGAIN) => {
                let quiet = last.map_or(started.elapsed() / 5, |t: Instant| t.elapsed());
                let idle = args.idle.map(Duration::from_secs_f32);
                if idle.is_some_and(|idle| quiet > idle) {
                    return Ok(());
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
        let id = header.acquisition;
        // The main thread wants this lock too, so do not check the pixels while we have it
        let update = |change: &dyn Fn(&mut Seen)| {
            change(runs.lock().unwrap().entry(id).or_default());
        };
        update(&|seen| seen.add(&header, chunk.len()));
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
        // Without --signal, we do not know what a corrected image should be
        let unknown = header.corrected && expected.is_none();
        if unknown || !received.is_multiple_of(args.verify_every) {
            continue;
        }
        let image = morgul_gpu::decompress(chunk)?;
        if let (true, Some(expected)) = (header.corrected, &expected) {
            let corrupt = image != *expected;
            update(&|seen| {
                seen.summary.verified += 1;
                seen.summary.corrupt += corrupt as u64;
            });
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
        let mut good = true;
        let mut missing = 0;
        for (p, data) in cast_slice::<u16, u8>(&image)
            .as_chunks::<PAYLOAD_BYTES>()
            .0
            .iter()
            .enumerate()
        {
            if is_zero_payload(data) {
                missing += 1;
            } else {
                good &= check_payload(sent_as, p as u32, data).is_none();
            }
        }
        update(&|seen| {
            seen.summary.verified += 1;
            seen.summary.corrupt += !good as u64;
            seen.summary.packets_missing += missing;
        });
    }
}

/// A run has ended if there is nothing from it for this long
const RUN_OVER: Duration = Duration::from_secs(1);

fn main() -> Result<()> {
    let args = Args::parse();
    if let Some(dir) = &args.record {
        std::fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    }
    let streams: Vec<_> = (0..args.streams)
        .map(|_| Arc::new(Mutex::new(BTreeMap::new())))
        .collect();
    let mut threads: Vec<_> = (0..args.streams)
        .zip(&streams)
        .map(|(i, runs)| {
            let (args, runs) = (args.clone(), runs.clone());
            (i, std::thread::spawn(move || check_stream(&args, i, &runs)))
        })
        .collect();

    println!(
        "Taking images from {} streams, starting with {}:{}",
        args.streams, args.host, args.zmq_port
    );

    // How many images each run had when we last reported it, and whether they were good
    let mut reported = BTreeMap::<u32, (u64, bool)>::new();
    loop {
        // Before looking at the results, so that the last look is at all of them
        let finished = threads.iter().all(|(_, t)| t.is_finished());
        let ended;
        (ended, threads) = threads.into_iter().partition(|(_, t)| t.is_finished());
        for (i, t) in ended {
            let result = t.join().expect("a checking thread panicked");
            result.with_context(|| format!("stream {i}"))?;
        }

        // One lock at a time: a stream has to wait while we have its lock, and we may have to
        // wait a long time for the lock of a busy one
        let mut runs = BTreeMap::<u32, Vec<Summary>>::new();
        for stream in &streams {
            for (id, seen) in stream.lock().unwrap().iter() {
                runs.entry(*id).or_default().push(seen.summary.clone());
            }
        }
        for (id, run) in runs {
            let images = run.iter().map(|s| s.images).sum();
            let last = run.iter().filter_map(|s| s.last).max();
            let quiet = last.is_some_and(|t| t.elapsed() > RUN_OVER);
            let is_new = reported.get(&id).is_none_or(|(n, _)| *n != images);
            if is_new && (quiet || finished) {
                reported.insert(id, (images, report(id, &run)));
            }
        }
        if finished {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    if reported.is_empty() || reported.values().any(|(_, good)| !good) {
        bail!("no images, or bad images");
    }
    Ok(())
}

/// Print what became of a run. Returns whether it was good.
fn report(run: u32, streams: &[Summary]) -> bool {
    let sum = |f: fn(&Summary) -> u64| streams.iter().map(f).sum::<u64>();
    let first = streams.iter().map(|s| s.first).min();
    let last = streams.iter().map(|s| s.final_index).max();
    println!(
        "run {run}: {} streams, {} images (index {}-{}), {} repeated, {} corrected, {:.2} GB; checked {}: {} corrupt, {} packets missing",
        streams.len(),
        sum(|s| s.images),
        first.unwrap_or(0),
        last.unwrap_or(0),
        sum(|s| s.repeated),
        sum(|s| s.corrected),
        sum(|s| s.bytes) as f64 / 1e9,
        sum(|s| s.verified),
        sum(|s| s.corrupt),
        sum(|s| s.packets_missing),
    );
    let positions: BTreeSet<_> = streams.iter().flat_map(|s| &s.positions).collect();
    let moved = positions.len() != streams.len() || streams.iter().any(|s| s.positions.len() != 1);
    if moved {
        println!("run {run}: streams moved, or are from the same place");
    }
    !moved && sum(|s| s.corrupt + s.repeated) == 0
}
