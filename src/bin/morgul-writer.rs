use morsgul::pvs::DEFAULT_WRITER_PREFIX;
use std::{
    collections::BTreeMap,
    io::Write,
    num::NonZeroU16,
    panic::{self, UnwindSafe},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, RecvTimeoutError},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use clap::Parser;
use colored::Colorize;
use epicars::providers::intercom::Intercom;
use epicars::{ServerBuilder, ServerHandle, providers::IntercomProvider};
use hdf5_sys::h5p::H5P_DEFAULT;
use indicatif::ProgressBar;
use morsgul::utils::{ball_spinner, watch_lifecycle};
use serde::Deserialize;
use time::macros::format_description;
use tokio::runtime::Runtime;
use tracing::{debug, error, info, level_filters::LevelFilter, warn};
use tracing_subscriber::fmt::time::LocalTime;

#[derive(Parser, Debug)]
struct Args {
    /// The ZeroMQ connection string, including port
    #[clap(value_parser = parse_zmq_address_and_port)]
    connection_string: (String, u16),
    /// The number of listeners to launch.
    listeners: NonZeroU16,

    /// The number of ports to skip e.g. if running distributed
    #[clap(long, default_value_t = 0u16)]
    skipped_ports: u16,

    /// Show various levels of debug output
    #[clap(short, action = clap::ArgAction::Count)]
    verbose: u8,
    /// Prefix for PV exposed via epics
    #[clap(default_value = DEFAULT_WRITER_PREFIX)]
    pv_prefix: String,
}

/// Parse a ZeroMQ connection string into address, port parts
///
/// This should work for non-TCP connections, as ":" is a valid part of
/// the name for other connection types.
fn parse_zmq_address_and_port(value: &str) -> Result<(String, u16), String> {
    let Some(idx) = value.rfind(":") else {
        return Err(
            "No colon present in address; You must provide a port-like numeric identifier as 'addr:num'".to_string(),
        );
    };
    let (left, right) = value.split_at(idx);
    let Ok(port) = right[1..].parse::<u16>() else {
        return Err(format!("Could not parse port '{right}' as number"));
    };
    if !left.contains("://") {
        Ok((format!("tcp://{left}"), port))
    } else {
        Ok((left.to_string(), port))
    }
}

// class Header(BaseModel):
//     frameIndex: int
//     row: int
//     column: int
//     shape: Tuple[int, int]
//     detshape: Tuple[int, int]
//     bitmode: int
//     expLength: int
//     acquisition: int

//     @property
//     def hmi(self):
//         return self.detshape[1] * self.column + self.row

#[derive(Deserialize, Clone, Copy)]
struct Header {
    #[serde(rename = "frameIndex")]
    frame_index: u32,
    row: u8,
    column: u8,
    shape: (u16, u16),
    #[serde(rename = "detShape", alias = "detshape")]
    det_shape: (u16, u16),

    #[allow(dead_code)]
    bitmode: u8,
    #[serde(rename = "expLength")]
    exposure_length: usize,
    acquisition: u32,
}

impl Header {
    fn get_module_index(&self) -> u16 {
        // As the Python writer numbers them: down each column in turn
        self.det_shape.1 * self.column as u16 + self.row as u16
    }
}
#[derive(Clone, Debug)]
struct SharedState {
    cancelled: Arc<AtomicBool>,
    pv: SharedPV,
    state: mpsc::Sender<(u16, LifeCycleState)>,
}

#[derive(Debug)]
struct ThreadState {
    data_transferred: Arc<AtomicUsize>,
    frames: Arc<AtomicUsize>,
}
impl ThreadState {
    fn new() -> Self {
        ThreadState {
            data_transferred: Arc::new(AtomicUsize::new(0)),
            frames: Arc::new(AtomicUsize::new(0)),
        }
    }
}

/// Holds PV accessors for threads to get shared info from
// TODO: `ready`, `received_frames` and `subfolder` are served but not used yet
#[allow(dead_code)]
#[derive(Clone, Debug)]
struct SharedPV {
    filepath: Intercom<String>,
    filename: Intercom<String>,
    frames: Intercom<i32>,
    received_frames: Intercom<i32>,
    ready: Intercom<bool>,
    subfolder: Intercom<bool>,
}
#[allow(dead_code)]
impl SharedPV {
    pub fn get_filename_template(&self) -> PathBuf {
        let path: PathBuf = [
            self.filepath.load(),
            self.filename.load(), // format!(
                                  //     "{}_{{acquisition}}_{{module:02}}_{{index:06}}.h5",

                                  // ),
        ]
        .iter()
        .collect();

        path
    }
    /// Set the ready state. Only writes to PV if changed.
    pub fn set_ready(&mut self, ready: bool) {
        if self.ready.load() != ready {
            self.ready.store(ready);
        }
    }
    pub fn get_frames(&self) -> u32 {
        self.frames.load().max(0i32) as u32
    }
    pub fn set_received_frames(&mut self, frames: u32) {
        self.received_frames
            .store(frames.min(i32::MAX as u32) as i32);
    }
}

async fn start_ca_server(prefix: &str) -> (ServerHandle, SharedPV) {
    info!("Starting IOC with prefix: {}", prefix.bold());
    let mut provider = IntercomProvider::new();
    let pvs = SharedPV {
        filepath: provider
            .build_pv(
                &format!("{prefix}FilePath"),
                "/dls/i24/data/2025/cm40647-4/jungfrau/2025-10-11/test".to_string(),
            )
            .minimum_length(128)
            .rbv(true)
            .build()
            .unwrap(),
        filename: provider
            .build_pv(&format!("{prefix}FileName"), "somewrite".to_string())
            .minimum_length(128)
            .rbv(true)
            .build()
            .unwrap(),
        frames: provider
            .add_pv(&format!("{prefix}NumCapture"), 3600i32)
            .unwrap(),
        received_frames: provider
            .add_pv(&format!("{prefix}NumCaptured"), 0i32)
            .unwrap(),
        ready: provider
            .build_pv(&format!("{prefix}Ready"), false)
            .rbv(true)
            .build()
            .unwrap(),
        subfolder: provider
            .add_pv(&format!("{prefix}Subfolder"), false)
            .unwrap(),
    };
    let server = ServerBuilder::new(provider).start().await.unwrap();
    let listen = server.listen_to_events();
    tokio::spawn(async move {
        watch_lifecycle(listen, false, true).await;
    });
    (server, pvs)
}

/// Catch unwinds in the thread, then set a cancellation token before resuming
fn listener_thread_safety_handler<F>(cancel_token: Arc<AtomicBool>, task: F)
where
    F: FnOnce() + Send + UnwindSafe,
{
    match panic::catch_unwind(task) {
        Ok(_) => (),
        Err(err) => {
            cancel_token.store(true, Ordering::Relaxed);
            panic::resume_unwind(err);
        }
    }
}

/// What a listener tells the main thread. Each one follows the runs on its own, so
/// that one which gets nothing cannot hold up the others.
#[derive(Debug)]
enum LifeCycleState {
    Started {
        acquisition: u32,
        expected_frames: usize,
    },
    Frame {
        acquisition: u32,
        size: usize,
    },
    Complete {
        acquisition: u32,
        /// Images from beyond the expected number, which were not written
        extra_frames: usize,
    },
}

/// How a run is going, over every listener
struct Collection {
    expected_frames: usize,
    started: Vec<u16>,
    complete: usize,
    frames: usize,
    extra_frames: usize,
    bytes: usize,
    progress: ProgressBar,
    last_update: Instant,
}

/// How long to wait for more listeners to start, once those that did have finished
const COLLECTION_LINGER: Duration = Duration::from_secs(1);

/// Take account of something a listener has told us
fn follow(
    collections: &mut BTreeMap<u32, Collection>,
    port: u16,
    update: LifeCycleState,
    pv: &SharedPV,
    opts: &Args,
) {
    match update {
        LifeCycleState::Started {
            acquisition,
            expected_frames,
        } => {
            let c = collections.entry(acquisition).or_insert_with(|| {
                info!(
                    "Started acquisition {}, expect {} images",
                    acquisition.to_string().bright_cyan(),
                    expected_frames.to_string().bright_cyan()
                );
                info!(
                    "Writing to data files {}",
                    pv.get_filename_template().to_string_lossy().purple()
                );
                Collection {
                    expected_frames,
                    started: Vec::new(),
                    complete: 0,
                    frames: 0,
                    extra_frames: 0,
                    bytes: 0,
                    progress: ProgressBar::new(
                        expected_frames as u64 * opts.listeners.get() as u64,
                    ),
                    last_update: Instant::now(),
                }
            });
            c.started.push(port);
            c.last_update = Instant::now();
        }
        LifeCycleState::Frame { acquisition, size } => {
            if let Some(c) = collections.get_mut(&acquisition) {
                c.frames += 1;
                c.bytes += size;
                c.progress.inc(1);
                c.last_update = Instant::now();
            }
        }
        LifeCycleState::Complete {
            acquisition,
            extra_frames,
        } => {
            if let Some(c) = collections.get_mut(&acquisition) {
                c.complete += 1;
                c.extra_frames += extra_frames;
                c.last_update = Instant::now();
            }
        }
    }
}

fn report(acquisition: u32, c: &Collection, listeners: std::ops::Range<u16>) {
    c.progress.finish_and_clear();
    info!(
        "Acquisition {acquisition} complete. {} frames written for {} bytes",
        c.frames, c.bytes
    );
    let silent: Vec<_> = listeners.filter(|p| !c.started.contains(p)).collect();
    if !silent.is_empty() {
        error!("Acquisition {acquisition}: nothing from ports {silent:?}");
    }
    let missing = (c.expected_frames * c.started.len()).saturating_sub(c.frames);
    if missing > 0 {
        error!("Acquisition {acquisition}: {missing} images missing from the ports that sent some");
    }
    if c.extra_frames > 0 {
        error!(
            "Acquisition {acquisition}: {} images not written, as only {} were expected from each port",
            c.extra_frames, c.expected_frames
        );
    }
}

fn main() {
    let opts = Args::parse();
    tracing_subscriber::fmt()
        .with_max_level(match opts.verbose {
            0 => LevelFilter::INFO,
            1 => LevelFilter::DEBUG,
            2.. => LevelFilter::TRACE,
        })
        .with_timer(LocalTime::new(format_description!(
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:3]"
        )))
        .with_target(opts.verbose != 0)
        .with_level(opts.verbose != 0)
        .init();

    println!(
        r#" ███▄ ▄███▓ ▒█████   ██▀███    ▄████  █    ██  ██▓
▓██▒▀█▀ ██▒▒██▒  ██▒▓██ ▒ ██▒ ██▒ ▀█▒ ██  ▓██▒▓██▒
▓██    ▓██░▒██░  ██▒▓██ ░▄█ ▒▒██░▄▄▄░▓██  ▒██░▒██░
▒██    ▒██ ▒██   ██░▒██▀▀█▄  ░▓█  ██▓▓▓█  ░██░▒██░
▒██▒   ░██▒░ ████▓▒░░██▓ ▒██▒░▒▓███▀▒▒▒█████▓ ░██████▒
░ ▒░   ░  ░░ ▒░▒░▒░ ░ ▒▓ ░▒▓░ ░▒   ▒ ░▒▓▒ ▒ ▒ ░ ▒░▓  ░
░  ░      ░  ░ ▒ ▒░   ░▒ ░ ▒░  ░   ░ ░░▒░ ░ ░ ░ ░ ▒  ░
░      ░   ░ ░ ░ ▒    ░░   ░ ░ ░   ░  ░░░ ░ ░   ░ ░
       ░       ░ ░     ░           ░    ░         ░  ░
          _       __     _ __
         | |     / /____(_) /____  _____(rs)
         | | /| / / ___/ / __/ _ \/ ___/
         | |/ |/ / /  / / /_/  __/ /
         |__/|__/_/  /_/\__/\___/_/"#
    );
    // Files cannot be created without it, so better to find out now
    if !hdf5::filters::Filter::user(BITSHUFFLE_FILTER, &[]).is_available() {
        error!(
            "HDF5 cannot find the bitshuffle filter. Set HDF5_PLUGIN_PATH to the directory of libh5bshuf.so"
        );
        std::process::exit(1);
    }
    let start_port = opts.connection_string.1 + opts.skipped_ports;
    info!(
        "Connecting {} listeners to {}",
        opts.listeners.to_string().bold(),
        format!(
            "{}:{}-{}",
            opts.connection_string.0,
            start_port,
            start_port + opts.listeners.get()
        )
        .blue()
    );
    let runtime = Runtime::new().unwrap();
    let (server, pvs) = runtime.block_on(async { start_ca_server(&opts.pv_prefix).await });

    // Make the shared communication object
    let (sender, state_rec) = mpsc::channel();
    let shared_state = SharedState {
        cancelled: Arc::new(AtomicBool::new(false)),
        pv: pvs,
        state: sender,
    };

    // Keep track of per-thread stats
    let mut status_data = Vec::new();
    let mut status_frames = Vec::new();

    let mut threads = Vec::new();
    for port in start_port..(start_port + opts.listeners.get()) {
        let conn_str = opts.connection_string.0.clone();
        // Pull out the cancellation token so that we can cancel it on panic
        let token: Arc<AtomicBool> = shared_state.cancelled.clone();
        let this_thread_state = shared_state.clone();
        let threadstat = ThreadState::new();
        status_data.push(threadstat.data_transferred.clone());
        status_frames.push(threadstat.frames.clone());
        threads.push(thread::spawn(move || {
            listener_thread_safety_handler(token, || {
                do_single_listener(this_thread_state, conn_str, port);
            });
        }));
    }
    let listeners = start_port..(start_port + opts.listeners.get());
    let mut collections = BTreeMap::<u32, Collection>::new();
    let mut spinner = ball_spinner();
    let mut last_spin = Instant::now();
    info!("Ready for acquisition");
    // While all the threads run, we coordinate the shared data/state
    while !shared_state.cancelled.load(Ordering::Relaxed) {
        match state_rec.recv_timeout(Duration::from_millis(100)) {
            Ok((port, update)) => follow(&mut collections, port, update, &shared_state.pv, &opts),
            Err(RecvTimeoutError::Timeout) => (),
            Err(RecvTimeoutError::Disconnected) => break,
        }
        // Over once every listener has finished, or those that took part have, and it
        // is too late for any more to join in
        collections.retain(|acquisition, c| {
            let all = c.started.len() == listeners.len();
            let over = c.complete == c.started.len()
                && (all || c.last_update.elapsed() > COLLECTION_LINGER);
            if over {
                report(*acquisition, c, listeners.clone());
            }
            !over
        });
        if collections.is_empty() && last_spin.elapsed() > Duration::from_millis(100) {
            print!("      {}\r", spinner.next().unwrap());
            let _ = std::io::stdout().flush();
            last_spin = Instant::now();
        }
    }

    // Now, wait for all threads to finish...
    for thread in threads {
        thread.join().unwrap();
    }

    // ... and close down the PV server
    runtime.block_on(async {
        let _ = server.stop().await;
    });

    info!("All threads terminated, closing.");
}

struct HDF5Writer {
    filename_template: PathBuf,
    header: Header,
    current_filename: Option<PathBuf>,
    current_file: Option<hdf5::File>,
    current_dataset: Option<hdf5::Dataset>,
    frames: usize,
}
/// The number registered for the bitshuffle filter
const BITSHUFFLE_FILTER: i32 = 32008;

/// What pixels read as in images that were never written, as in the virtual datasets from
/// Python morgul. Zeroes would look like an image without any counts.
const MISSING: u16 = 0x8000;

fn create_hdf5_file(filename: &Path, frames: usize, header: Header) -> Result<hdf5::File> {
    let _ = std::fs::create_dir(filename.parent().unwrap());
    let h5 = hdf5::File::create_excl(filename)?;
    // The detector counts in units of 100 ns. Same type and sum as the Python writer, as
    // the offline tools compare these exactly.
    h5.new_dataset::<f64>()
        .shape(())
        .create("exptime")?
        .write_scalar(&(header.exposure_length as f64 * 1e-7))?;
    h5.new_dataset::<u8>()
        .shape(())
        .create("row")?
        .write_scalar(&header.row)?;
    h5.new_dataset::<u8>()
        .shape(())
        .create("column")?
        .write_scalar(&header.column)?;
    h5.new_dataset::<f32>()
        .shape(())
        .create("timestamp")?
        .write_scalar(
            &(SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("System time is before unix epoch!")
                .as_secs_f32()),
        )?;
    h5.new_dataset_builder()
        .chunk((1usize, header.shape.1 as usize, header.shape.0 as usize))
        .add_filter(BITSHUFFLE_FILTER, &[0, 2])
        .empty::<u16>()
        .shape([frames, header.shape.1 as usize, header.shape.0 as usize])
        .fill_value(MISSING)
        .create("data")?;

    Ok(h5)
}

impl HDF5Writer {
    fn new(filename_template: PathBuf, header: Header, frames: usize) -> Self {
        assert!(!filename_template.as_os_str().is_empty());
        HDF5Writer {
            filename_template,
            header,
            current_filename: None,
            current_file: None,
            current_dataset: None,
            frames,
        }
    }

    fn write_frame(&mut self, index: usize, data: &[u8]) -> Result<()> {
        // For when we want to roll over multiple files
        let file_index = 0;
        let filename = self
            .filename_template
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(PathBuf::from(format!(
                "{}_{acquisition}_{module:02}_{index:06}.h5",
                self.filename_template
                    .file_name()
                    .map(|v| v.to_string_lossy())
                    .unwrap_or(std::borrow::Cow::Borrowed("Unnamed")),
                acquisition = self.header.acquisition,
                module = self.header.get_module_index(),
                index = file_index
            )));
        if Some(&filename) != self.current_filename.as_ref() {
            // Close one if open already
            self.close();
            debug!("Creating output file {}", filename.to_string_lossy());
            let file = create_hdf5_file(filename.as_path(), self.frames, self.header)
                .with_context(|| format!("cannot create {}", filename.display()))?;
            self.current_filename = Some(filename);
            self.current_dataset = Some(file.dataset("data")?);
            self.current_file = Some(file);
        }
        // Do a direct chunk write to this file
        if let Some(ref dataset) = self.current_dataset {
            let chunk_offset = [index as u64, 0u64, 0u64];
            unsafe {
                let status = hdf5_sys::h5d::H5Dwrite_chunk(
                    dataset.id(),
                    H5P_DEFAULT,
                    0u32,
                    chunk_offset.as_ptr(),
                    data.len(),
                    data.as_ptr() as *const _,
                );
                if status != 0 {
                    error!("Error writing chunk {chunk_offset:?}");
                    bail!(hdf5::Error::query().unwrap());
                }
            }
        }

        Ok(())
    }
    fn close(&mut self) {
        if let Some(file) = self.current_file.take() {
            let _ = file.close();
        }
        self.current_filename = None;
        self.current_dataset = None;
    }
}
impl Drop for HDF5Writer {
    fn drop(&mut self) {
        self.close();
    }
}

#[tracing::instrument(name = "listener", skip(shared, connection_str))]
fn do_single_listener(shared: SharedState, connection_str: String, port: u16) {
    debug!("Starting port {port}");
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PULL).unwrap();
    socket.set_rcvhwm(50000).unwrap();
    socket.connect(&format!("{connection_str}:{port}")).unwrap();

    // Ends a run if nothing arrives for this long
    const RUN_TIMEOUT: Duration = Duration::from_secs(2);
    socket.set_rcvtimeo(200).unwrap();
    let mut current: Option<ListenerRun> = None;
    let mut last_message = Instant::now();
    while !shared.cancelled.load(Ordering::Relaxed) {
        let messages = match socket.recv_multipart(0) {
            Ok(messages) => messages,
            Err(zmq::Error::EAGAIN) => {
                let timed_out = last_message.elapsed() > RUN_TIMEOUT;
                if let Some(run) = current.take_if(|r| timed_out || r.frames == r.expected_frames) {
                    if timed_out {
                        info!("{port}: Timed out waiting for more images");
                    }
                    run.finish(&shared, port);
                }
                continue;
            }
            Err(x) => {
                warn!("Got unexpected zeroMQ error: {x}");
                continue;
            }
        };
        last_message = Instant::now();
        let [header, data] = &messages[..] else {
            error!("{port}: Ignoring a message with {} parts", messages.len());
            continue;
        };
        let header: Header = match serde_json::from_slice(header) {
            Ok(header) => header,
            Err(e) => {
                error!("{port}: Ignoring a message with a bad header: {e}");
                continue;
            }
        };
        // Images from another acquisition mean that ours is over
        if let Some(run) = current.take_if(|r| r.acquisition != header.acquisition) {
            run.finish(&shared, port);
        }
        let run = current.get_or_insert_with(|| {
            let expected_frames = shared.pv.get_frames() as usize;
            let _ = shared.state.send((
                port,
                LifeCycleState::Started {
                    acquisition: header.acquisition,
                    expected_frames,
                },
            ));
            ListenerRun {
                acquisition: header.acquisition,
                expected_frames,
                frames: 0,
                extra_frames: 0,
                // Without a file name there is nowhere to write to
                writer: Some(shared.pv.get_filename_template())
                    .filter(|t| t.file_name().is_some())
                    .map(|t| HDF5Writer::new(t, header, expected_frames)),
            }
        });
        let index = header.frame_index as usize;
        if index >= run.expected_frames {
            run.extra_frames += 1;
            continue;
        }
        if let Some(writer) = &mut run.writer {
            match writer.write_frame(index, data) {
                Ok(()) => {
                    run.frames += 1;
                    let _ = shared.state.send((
                        port,
                        LifeCycleState::Frame {
                            acquisition: run.acquisition,
                            size: data.len(),
                        },
                    ));
                }
                Err(e) => {
                    error!("{port}: Not writing any more of this acquisition: {e:#}");
                    run.writer = None;
                }
            }
        }
    }
    if let Some(run) = current {
        run.finish(&shared, port);
    }
}

/// One listener's part in a run
struct ListenerRun {
    acquisition: u32,
    expected_frames: usize,
    /// Images written
    frames: usize,
    extra_frames: usize,
    /// None if it has failed
    writer: Option<HDF5Writer>,
}

impl ListenerRun {
    fn finish(self, shared: &SharedState, port: u16) {
        drop(self.writer); // closes the file
        let _ = shared.state.send((
            port,
            LifeCycleState::Complete {
                acquisition: self.acquisition,
                extra_frames: self.extra_frames,
            },
        ));
    }
}
