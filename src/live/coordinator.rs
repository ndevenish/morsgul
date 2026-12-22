//! Follows every stream through each run, and reports how it went

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use tracing::{error, info, warn};

use super::output::OutputStats;
use super::run::{LINGER, Run};
use super::settings::SettingsMonitor;
use super::stream::{Progress, StreamStats};
use crate::pvs::RunMode;

/// What the streams tell the coordinator
pub enum Event {
    /// A stream has a packet from this run
    Started { run: Arc<Run> },
    /// A stream has received all it is going to of this run
    Received {
        stream: usize,
        run: Arc<Run>,
        stats: StreamStats,
    },
    /// A stream has sent on all it is going to of this run
    Sent { run: Arc<Run>, stats: OutputStats },
    /// A thread has failed, so we cannot go on
    Failed { stream: usize, error: String },
}

/// Counts the packets a NIC had to drop because the ring they were for was full
struct DropCounter {
    netdev: String,
    last: Option<u64>,
}

impl DropCounter {
    fn new(netdev: &str) -> Self {
        let mut c = DropCounter {
            netdev: netdev.to_string(),
            last: None,
        };
        c.last = c.read();
        if c.last.is_none() {
            warn!(
                "{netdev}: cannot read out_of_buffer, so packets dropped by the NIC will not be reported"
            );
        }
        c
    }

    fn read(&self) -> Option<u64> {
        let devices = format!("/sys/class/net/{}/device/infiniband", self.netdev);
        let device = std::fs::read_dir(devices).ok()?.next()?.ok()?.path();
        std::fs::read_to_string(device.join("ports/1/hw_counters/out_of_buffer"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    /// How many since the last call
    fn take(&mut self) -> u64 {
        let now = self.read();
        let new = now.zip(self.last).map_or(0, |(n, l)| n.saturating_sub(l));
        self.last = now;
        new
    }
}

struct Record {
    run: Arc<Run>,
    joined: usize,
    received: Vec<(usize, StreamStats)>,
    sent: Vec<OutputStats>,
    last_event: Instant,
}

pub struct Coordinator {
    settings: SettingsMonitor,
    progress: Vec<Arc<Progress>>,
    nics: Vec<DropCounter>,
    /// By run id
    records: BTreeMap<u32, Record>,
    last_progress: Instant,
}

impl Coordinator {
    pub fn new(
        settings: SettingsMonitor,
        progress: Vec<Arc<Progress>>,
        netdevs: &[String],
    ) -> Self {
        Coordinator {
            settings,
            progress,
            nics: netdevs.iter().map(|n| DropCounter::new(n)).collect(),
            records: BTreeMap::new(),
            last_progress: Instant::now(),
        }
    }

    /// Runs until `stop` is set, and every thread has finished with `events`
    pub fn run(mut self, events: Receiver<Event>, stop: &AtomicBool) -> Result<()> {
        let mut failure = None;
        loop {
            match events.recv_timeout(Duration::from_millis(50)) {
                Ok(Event::Failed { stream, error }) => {
                    error!("Stream {stream} failed: {error}");
                    failure.get_or_insert(stream);
                    // Carrying on without a stream would lose data quietly
                    stop.store(true, Relaxed);
                }
                Ok(event) => self.event(event),
                Err(RecvTimeoutError::Timeout) => (),
                Err(RecvTimeoutError::Disconnected) => break,
            }
            self.finish_runs(false);
            self.show_progress();
        }
        self.finish_runs(true);
        match failure {
            Some(stream) => bail!("stopped because stream {stream} failed"),
            None => Ok(()),
        }
    }

    fn event(&mut self, event: Event) {
        let run = match &event {
            Event::Started { run } | Event::Received { run, .. } | Event::Sent { run, .. } => run,
            Event::Failed { .. } => return,
        };
        let record = self.records.entry(run.id).or_insert_with(|| {
            announce(run);
            Record {
                run: run.clone(),
                joined: 0,
                received: Vec::new(),
                sent: Vec::new(),
                last_event: Instant::now(),
            }
        });
        record.last_event = Instant::now();
        match event {
            Event::Started { .. } => record.joined += 1,
            Event::Received { stream, stats, .. } => record.received.push((stream, stats)),
            Event::Sent { stats, .. } => record.sent.push(stats),
            Event::Failed { .. } => (),
        }
    }

    fn finish_runs(&mut self, all: bool) {
        let streams = self.progress.len();
        let finished: Vec<u32> = self
            .records
            .iter()
            .filter(|(_, r)| {
                let idle = r.received.len() == r.joined && r.sent.len() == r.joined;
                all || idle && (r.joined == streams || r.last_event.elapsed() > LINGER)
            })
            .map(|(id, _)| *id)
            .collect();
        for id in finished {
            let record = self.records.remove(&id).expect("just listed");
            self.report(record);
        }
    }

    fn show_progress(&mut self) {
        if self.last_progress.elapsed() < Duration::from_secs(1) {
            return;
        }
        self.last_progress = Instant::now();
        let Some(record) = self.records.values().next_back() else {
            return;
        };
        let images = |p: &Arc<Progress>| p.images.load(Relaxed);
        let most = self.progress.iter().map(images).max().unwrap_or(0);
        let expected = match record.run.settings.num_images {
            0 => "?".to_string(),
            n => n.to_string(),
        };
        info!("Run {}: {most}/{expected} images", record.run.id);
    }

    fn report(&mut self, record: Record) {
        let Record {
            run,
            received,
            sent,
            ..
        } = record;
        for problem in self.settings.changed_just_after(run.started) {
            error!("Run {}: {problem}", run.id);
        }
        let expected = run.settings.num_images as u64;
        let sum = |f: fn(&StreamStats) -> u64| received.iter().map(|(_, s)| f(s)).sum::<u64>();
        for (stream, s) in &received {
            let missing = (expected + s.extra_images).saturating_sub(s.images);
            if missing > 0 {
                error!(
                    "Run {}: stream {stream} is missing {missing} whole images",
                    run.id
                );
            }
        }
        if received.len() < self.progress.len() {
            let quiet: Vec<_> = (0..self.progress.len())
                .filter(|i| received.iter().all(|(s, _)| s != i))
                .collect();
            error!("Run {}: nothing received by streams {quiet:?}", run.id);
        }
        let extra = received.iter().map(|(_, s)| s.extra_images).max();
        if let Some(extra @ 1..) = extra {
            error!(
                "Run {}: {extra} more images than the {expected} expected",
                run.id
            );
        }
        let dropped = sum(|s| s.images_dropped);
        if dropped > 0 {
            error!(
                "Run {}: {dropped} images dropped because compressing or sending did not keep up",
                run.id
            );
        }
        for nic in &mut self.nics {
            let n = nic.take();
            if n > 0 {
                error!(
                    "Run {}: {} dropped {n} packets because we did not keep up",
                    run.id, nic.netdev
                );
            }
        }
        let unusual = [
            ("malformed", sum(|s| s.bad_packets)),
            ("late", sum(|s| s.late_packets)),
            ("repeated", sum(|s| s.duplicate_packets)),
        ];
        for (what, n) in unusual {
            if n > 0 {
                warn!("Run {}: {n} {what} packets", run.id);
            }
        }

        let total = |f: fn(&OutputStats) -> u64| sent.iter().map(f).sum::<u64>();
        let time = |f: fn(&OutputStats) -> Duration| sent.iter().map(f).sum::<Duration>();
        let unsent = total(|s| s.images_unsent);
        if unsent > 0 {
            error!("Run {}: {unsent} images not sent", run.id);
        }
        info!(
            "Run {} finished in {:.2} s: {} images from {} streams, {} incomplete ({} packets missing)",
            run.id,
            run.started.elapsed().as_secs_f32(),
            sum(|s| s.images),
            received.len(),
            sum(|s| s.incomplete_images),
            sum(|s| s.packets_missing),
        );
        info!(
            "Run {}: sent {} images, {:.1} GB. CPU time {:.1} s compressing, {:.1} s sending. Fewest spare buffers {}",
            run.id,
            total(|s| s.images_sent),
            total(|s| s.bytes_sent) as f64 / 1e9,
            time(|s| s.compressing).as_secs_f32(),
            time(|s| s.sending).as_secs_f32(),
            received
                .iter()
                .map(|(_, s)| s.fewest_spare)
                .min()
                .unwrap_or(0),
        );
    }
}

fn announce(run: &Run) {
    let s = &run.settings;
    info!(
        "Run {} started: {} images, {:?} mode, first frame number {}",
        run.id, s.num_images, s.mode, run.first_frame
    );
    for problem in &run.problems {
        error!("Run {}: {problem}", run.id);
    }
    if s.mode != RunMode::Raw {
        error!(
            "Run {}: {:?} mode is not implemented yet. The images are sent on RAW, uncorrected",
            run.id, s.mode
        );
    }
}
