//! Receive images from the detector, and send them on to be written.
//!
//! See PLAN.md.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Parser, ValueEnum};
use morgul_gpu::gains;
use morsgul::live::announce::Announcer;
use morsgul::live::calibration::{Gains, PedestalLibrary};
use morsgul::live::coordinator::{Coordinator, Event, Layout, Received};
use morsgul::live::output::{self, HostImage, OutputConfig};
use morsgul::live::run::{Membership, Runs};
use morsgul::live::settings::SettingsMonitor;
use morsgul::live::status::StatusPvs;
use morsgul::live::stream::{self, Progress, SharedCalibration, StreamGpu};
use morsgul::pvs::{DEFAULT_STATUS_PREFIX, MetaPvOptions};
use morsgul::utils::{check_raw_permission, interfaces_with_prefix};
use nix::sched::{CpuSet, sched_getaffinity, sched_setaffinity};
use nix::unistd::Pid;
use rxverbs::RdmaConfig;
use rxverbs::cuda::cudarc::driver::CudaContext;
use time::macros::format_description;
use tracing::{error, info, level_filters::LevelFilter, warn};
use tracing_subscriber::fmt::time::LocalTime;

#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// Network interface to receive on. Repeat for more, in order of UDP port.
    /// [default: every interface with an address starting 192]
    #[arg(long = "netdev", value_name = "IFACE")]
    netdevs: Vec<String>,
    /// Streams on each interface
    #[arg(long, default_value_t = 9)]
    streams: u16,
    /// UDP port of the first stream. The others follow it.
    #[arg(long, short, default_value_t = 30000)]
    udp_port: u16,
    /// Port to send the first stream's images from. The others follow it.
    #[arg(long, default_value_t = 31001)]
    zmq_port: u16,
    #[arg(long, value_enum, default_value_t = Detector::Jf9m)]
    detector: Detector,
    /// Use all of a core for each stream, looking for packets, instead of sleeping until
    /// they arrive. Loses images if other programs want those cores.
    #[arg(long)]
    poll: bool,
    /// With --poll: core for the first receive thread. The others follow it.
    #[arg(long, default_value_t = 0, requires = "poll")]
    first_core: usize,
    /// Packets each stream's receive ring holds, in GPU memory (8 KiB each). A multiple
    /// of 64. The default holds 107 ms at 2.4 kHz.
    #[arg(long, default_value_t = 16384)]
    slots: usize,
    /// Images each stream can hold while they wait to be compressed (512 KiB each)
    #[arg(long, default_value_t = 1024)]
    buffers: usize,
    /// Compressed images each stream can queue for the writer
    #[arg(long, default_value_t = 10000)]
    send_queue: i32,
    /// Seconds to wait for the writer when that queue is full, before giving up on
    /// sending the rest of the run
    #[arg(long, default_value_t = 10.0)]
    send_timeout: f32,
    /// A run ends if there are no packets for this many milliseconds, or for three
    /// times the longest gap between images so far
    #[arg(long, default_value_t = 500)]
    end_timeout: u64,
    /// Directory of the gain maps
    #[arg(long, env = "GAIN_MAPS", default_value = "/scratch/nickd/GAINS")]
    gain_maps: PathBuf,
    /// Where to keep pedestals for the next time we start. C++ morgul uses
    /// /dev/shm/pedestals.h5, in the same format.
    #[arg(long, default_value = "/dev/shm/morgul-live-pedestals.h5")]
    pedestal_file: PathBuf,
    #[command(flatten)]
    pvs: MetaPvOptions,
    /// Prefix of the PVs that say how we are doing. Empty to not serve any.
    #[arg(long, env = "MORGUL_STATUS_PREFIX", default_value = DEFAULT_STATUS_PREFIX)]
    status_prefix: String,
    /// Show debug output
    #[arg(short, action = clap::ArgAction::Count)]
    verbose: u8,
}

#[derive(ValueEnum, Debug, Clone, Copy)]
enum Detector {
    Jf1m,
    Jf9m,
}

impl Detector {
    fn layout(self) -> Layout {
        match self {
            Detector::Jf1m => gains::JF1M,
            Detector::Jf9m => gains::JF9M,
        }
    }
    /// (columns, rows) of half modules
    fn shape(self) -> (u16, u16) {
        (
            self.layout()[0].len() as u16,
            self.layout().len() as u16 * 2,
        )
    }
}

/// Restrict the calling thread to these cores
fn use_cores(cores: impl IntoIterator<Item = usize>) -> Result<()> {
    let mut set = CpuSet::new();
    for core in cores {
        set.set(core)?;
    }
    sched_setaffinity(Pid::from_raw(0), &set)?;
    Ok(())
}

/// Run a thread's work, reporting an error or a panic
fn guard(stream: usize, events: &Sender<Event>, work: impl FnOnce() -> Result<()>) {
    let error = match catch_unwind(AssertUnwindSafe(work)) {
        Ok(Ok(())) => return,
        Ok(Err(e)) => format!("{e:#}"),
        Err(_) => "panicked (see above)".to_string(),
    };
    let _ = events.send(Event::Failed { stream, error });
}

fn main() -> Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_max_level(match args.verbose {
            0 => LevelFilter::INFO,
            1 => LevelFilter::DEBUG,
            2.. => LevelFilter::TRACE,
        })
        .with_timer(LocalTime::new(format_description!(
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:3]"
        )))
        .with_target(args.verbose != 0)
        .init();

    check_raw_permission("receiving raw packets")?;
    if !args.slots.is_multiple_of(64) || args.slots < 512 {
        bail!("--slots must be a multiple of 64, and at least 512");
    }
    if args.buffers == 0 {
        bail!("--buffers must be at least 1");
    }
    let netdevs = if args.netdevs.is_empty() {
        interfaces_with_prefix(192)
    } else {
        args.netdevs.clone()
    };
    if netdevs.is_empty() {
        bail!("no interface has an address starting 192: choose one with --netdev");
    }
    let per_nic = args.streams as usize;
    let streams = netdevs.len() * per_nic;
    if streams == 0 {
        bail!("--streams must be at least 1");
    }

    // Receive threads that poll get a core each, and everything else stays off those
    let allowed = sched_getaffinity(Pid::from_raw(0))?;
    let is_allowed = |c: usize| c < CpuSet::count() && allowed.is_set(c).unwrap_or(false);
    let receive_cores = match args.poll {
        true => args.first_core..args.first_core + streams,
        // Pinning threads that sleep makes them worse at coping with a busy machine
        false => 0..0,
    };
    if let Some(core) = receive_cores.clone().find(|c| !is_allowed(*c)) {
        bail!("receiving needs cores {receive_cores:?}, but core {core} is not available");
    }
    let other_cores: Vec<_> = (0..CpuSet::count())
        .filter(|c| is_allowed(*c) && !receive_cores.contains(c))
        .collect();
    if other_cores.is_empty() {
        bail!("no cores left for compressing images");
    }
    use_cores(other_cores.iter().copied())?;

    // Before anything that takes time, so that the settings have time to arrive
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let client = runtime
        .block_on(epicars::Client::new())
        .context("cannot start the EPICS client")?;
    let settings = SettingsMonitor::start(runtime.handle(), Arc::new(client), &args.pvs);

    let (status, _status_server) = match args.status_prefix.is_empty() {
        true => (None, None),
        false => {
            // e.g. if another user's IOC on this host has the port. Not worth losing
            // data for.
            match runtime.block_on(StatusPvs::serve(&args.status_prefix)) {
                Ok((pvs, server)) => (Some(pvs), Some(server)),
                Err(e) => {
                    error!("Carrying on without status PVs: {e:#}");
                    (None, None)
                }
            }
        }
    };

    let layout = args.detector.layout();
    let (columns, rows) = args.detector.shape();
    if streams > (columns * rows) as usize {
        bail!(
            "{streams} streams is more than the detector's {}",
            columns * rows
        );
    }
    let calibration = SharedCalibration {
        gains: Arc::new(Gains::load(&args.gain_maps, layout)),
        pedestals: Arc::new(PedestalLibrary::new(Some(args.pedestal_file.clone()))),
        rows: rows as usize,
    };
    for (exposure_ns, modules, outdated) in calibration.pedestals.summary() {
        info!(
            "Have pedestals for {} ms, {modules} half modules, {outdated} of them outdated",
            exposure_ns as f64 / 1e6
        );
    }

    let ctx = CudaContext::new(0).context("no CUDA device")?;
    let runs = Arc::new(Runs::new({
        let settings = settings.clone();
        move || settings.freeze()
    }));
    let stop = Arc::new(AtomicBool::new(false));
    let failed_setup = Arc::new(AtomicBool::new(false));
    // Loading a CUDA module stops every other thread's GPU work, so nobody starts
    // receiving until everybody is ready
    let ready = Arc::new(Barrier::new(streams + 1));
    let (events, incoming) = channel();
    let mut progress = Vec::new();
    let mut threads = Vec::new();

    for i in 0..streams {
        let ring = RdmaConfig {
            netdev: netdevs[i / per_nic].clone(),
            udp_port: args.udp_port + i as u16,
            slots: args.slots,
            mirrored: false,
            payload_cuda: true,
            can_sleep: !args.poll,
            ..Default::default()
        };
        let output_config = OutputConfig {
            port: args.zmq_port + i as u16,
            queue: args.send_queue,
            send_timeout: Duration::from_secs_f32(args.send_timeout),
            detector_shape: args.detector.shape(),
        };
        let stream_progress = Arc::new(Progress::default());
        progress.push(stream_progress.clone());
        let (to_output, images) = channel();
        let (give_back, returned) = channel();

        let output_events = events.clone();
        threads.push(
            thread::Builder::new()
                .name(format!("output_{i}"))
                .spawn(move || {
                    guard(i, &output_events, || {
                        output::run(&output_config, images, give_back, |run, stats| {
                            let run = run.clone();
                            let _ = output_events.send(Event::Sent { run, stats });
                        })
                    })
                })?,
        );

        let core = receive_cores.clone().nth(i);
        let (ctx, runs, stop, events) = (ctx.clone(), runs.clone(), stop.clone(), events.clone());
        let (ready, failed_setup) = (ready.clone(), failed_setup.clone());
        let calibration = calibration.clone();
        let (buffers, timeout) = (args.buffers, Duration::from_millis(args.end_timeout));
        threads.push(
            thread::Builder::new()
                .name(format!("receive_{i}"))
                .spawn(move || {
                    guard(i, &events, || {
                        // Whatever happens, everybody must reach the barrier
                        let setup = catch_unwind(AssertUnwindSafe(|| -> Result<_> {
                            if let Some(core) = core {
                                use_cores([core])?;
                            }
                            let spare = (0..buffers)
                                .map(|_| HostImage::new(&ctx))
                                .collect::<Result<Vec<_>, _>>()?;
                            Ok((StreamGpu::new(&ctx, &ring, calibration, i)?, spare))
                        }));
                        if !matches!(setup, Ok(Ok(_))) {
                            failed_setup.store(true, Relaxed);
                        }
                        ready.wait();
                        let (gpu, spare) = match setup {
                            Ok(result) => result?,
                            Err(_) => bail!("panicked while starting (see above)"),
                        };
                        if failed_setup.load(Relaxed) {
                            return Ok(()); // some other stream reports it
                        }
                        stream::receive(
                            gpu,
                            Membership::new(runs, timeout),
                            spare,
                            returned,
                            to_output,
                            &stream_progress,
                            !args.poll,
                            &stop,
                            |run| {
                                let run = run.clone();
                                let _ = events.send(Event::Started { run });
                            },
                            |run, stats, module| {
                                let _ = events.send(Event::Received {
                                    run: run.clone(),
                                    received: Box::new(Received {
                                        stream: i,
                                        stats,
                                        module,
                                    }),
                                });
                            },
                        )
                    })
                })?,
        );
    }
    drop(events);
    ready.wait();
    if !failed_setup.load(Relaxed) {
        let mut announcer = Announcer::new(&netdevs);
        announcer.announce();
        runtime.spawn(announcer.run());
        info!(
            "Receiving {streams} streams on {}, UDP ports {}-{}, {}. Sending from ports {}-{}",
            netdevs.join(", "),
            args.udp_port,
            args.udp_port as usize + streams - 1,
            match receive_cores.is_empty() {
                true => "any core".to_string(),
                false => format!("cores {}-{}", receive_cores.start, receive_cores.end - 1),
            },
            args.zmq_port,
            args.zmq_port as usize + streams - 1,
        );
        // Not fatal: the IOC may start later
        let settings = settings.clone();
        runtime.spawn(async move {
            tokio::time::sleep(Duration::from_secs(3)).await;
            for problem in settings.freeze().problems {
                warn!("Not ready for a run yet: {problem}");
            }
        });
    }

    runtime.spawn({
        let stop = stop.clone();
        async move {
            let mut terminate =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("cannot handle SIGTERM");
            tokio::select! {
                _ = tokio::signal::ctrl_c() => (),
                _ = terminate.recv() => (),
            }
            info!("Stopping");
            stop.store(true, Relaxed);
            let _ = tokio::signal::ctrl_c().await;
            std::process::exit(1);
        }
    });

    let result = Coordinator::new(
        settings,
        calibration.pedestals,
        layout,
        status,
        progress,
        &netdevs,
    )
    .run(incoming, &stop);
    for t in threads {
        let _ = t.join();
    }
    result
}
