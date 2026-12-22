//! Follows every stream through each run, and reports how it went

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use morgul_gpu::pedestals::run_is_good;
use tracing::{error, info, warn};

use super::calibration::{self, PedestalLibrary};
use super::output::OutputStats;
use super::run::{LINGER, Run};
use super::settings::SettingsMonitor;
use super::status::{Status, StatusPvs};
use super::stream::{Module, Outcome, Progress, StreamStats};
use crate::pvs::RunMode;

/// Names of the modules, by row and then column
pub type Layout = &'static [&'static [&'static str]];

/// What the streams tell the coordinator
pub enum Event {
    /// A stream has a packet from this run
    Started { run: Arc<Run> },
    /// A stream has received all it is going to of this run
    Received {
        run: Arc<Run>,
        received: Box<Received>,
    },
    /// A stream has sent on all it is going to of this run
    Sent { run: Arc<Run>, stats: OutputStats },
    /// A thread has failed, so we cannot go on
    Failed { stream: usize, error: String },
}

/// One stream's part in a run
#[derive(Debug)]
pub struct Received {
    pub stream: usize,
    pub stats: StreamStats,
    pub module: Module,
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
    received: Vec<Received>,
    sent: Vec<OutputStats>,
    last_event: Instant,
}

pub struct Coordinator {
    settings: SettingsMonitor,
    pedestals: Arc<PedestalLibrary>,
    layout: Layout,
    status: Option<StatusPvs>,
    progress: Vec<Arc<Progress>>,
    nics: Vec<DropCounter>,
    /// UDP port of the first stream
    udp_port: u16,
    /// Which half module each stream is, once it has said so
    positions: Vec<Option<usize>>,
    /// By run id
    records: BTreeMap<u32, Record>,
    last_progress: Instant,
    /// The last progress shown: which run, and how many images
    shown: Option<(u32, u64)>,
}

impl Coordinator {
    /// There is one `progress` for each stream
    pub fn new(
        settings: SettingsMonitor,
        pedestals: Arc<PedestalLibrary>,
        layout: Layout,
        status: Option<StatusPvs>,
        progress: Vec<Arc<Progress>>,
        netdevs: &[String],
        udp_port: u16,
    ) -> Self {
        Coordinator {
            udp_port,
            positions: vec![None; progress.len()],
            settings,
            pedestals,
            layout,
            status,
            progress,
            nics: netdevs.iter().map(|n| DropCounter::new(n)).collect(),
            records: BTreeMap::new(),
            last_progress: Instant::now(),
            shown: None,
        }
    }

    /// Runs until `stop` is set, and every thread has finished with `events`
    pub fn run(mut self, events: Receiver<Event>, stop: &AtomicBool) -> Result<()> {
        let mut failure = None;
        loop {
            match events.recv_timeout(Duration::from_millis(50)) {
                Ok(Event::Failed { stream, error }) => {
                    error!("Stream {stream} failed: {error}");
                    failure.get_or_insert(format!("stream {stream} failed"));
                    // Carrying on without a stream would lose data quietly
                    stop.store(true, Relaxed);
                }
                Ok(event) => self.event(event),
                Err(RecvTimeoutError::Timeout) => (),
                Err(RecvTimeoutError::Disconnected) => break,
            }
            self.finish_runs(false);
            self.show_progress();
            // Runs in progress already have their settings, but later ones could get old
            // values
            if self.records.is_empty()
                && failure.is_none()
                && let Some(why) = self.settings.failure()
            {
                failure = Some(why.to_string());
                stop.store(true, Relaxed);
            }
        }
        self.finish_runs(true);
        match failure {
            Some(why) => bail!("stopped: {why}"),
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
            // A short run would only show how far it had got at the start
            self.last_progress = Instant::now();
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
            Event::Received { received, .. } => record.received.push(*received),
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
        let run = record.run.clone();
        if self.shown != Some((run.id, most)) {
            self.show_images(&run, most);
        }
    }

    fn show_images(&mut self, run: &Run, images: u64) {
        let expected = match run.settings.num_images {
            0 => "?".to_string(),
            n => n.to_string(),
        };
        info!("Run {}: {images}/{expected} images", run.id);
        self.shown = Some((run.id, images));
    }

    fn report(&mut self, record: Record) {
        let Record {
            run,
            mut received,
            sent,
            ..
        } = record;
        received.sort_by_key(|r| r.stream);
        // Do not leave the progress of a run unfinished
        let most = received.iter().map(|r| r.stats.images).max().unwrap_or(0);
        if self.shown.is_some_and(|(id, n)| id == run.id && n != most) {
            self.show_images(&run, most);
        }
        let mut status = Status {
            errors: self.settings.changed_just_after(run.started),
            ..Default::default()
        };
        status.errors.extend(run.problems.iter().cloned());
        self.learn_positions(&received, &mut status);
        self.report_losses(&run, &received, &sent, &mut status);
        self.report_calibration(&run, &received, &mut status);
        if run.settings.mode == Some(RunMode::Pedestal) {
            self.finish_pedestals(&run, received.iter_mut(), &mut status);
        }

        // The settings were already reported when the run started
        for e in status.errors.iter().filter(|e| !run.problems.contains(e)) {
            error!("Run {}: {e}", run.id);
        }
        for w in &status.warnings {
            warn!("Run {}: {w}", run.id);
        }
        self.summarise(&run, &received, &sent);
        if let Some(pvs) = &self.status {
            pvs.publish(run.id, &status);
        }
    }

    /// Remember where each stream is from, as the headers say, and check that it makes sense
    fn learn_positions(&mut self, received: &[Received], status: &mut Status) {
        let mut ports = BTreeMap::<usize, Vec<String>>::new();
        for r in received {
            let (now, port) = (r.module.half_module, self.port(r.stream));
            ports.entry(now).or_default().push(port.clone());
            if let Some(before) = self.positions[r.stream].replace(now)
                && before != now
            {
                let (before, now) = (self.name(before), self.name(now));
                status
                    .errors
                    .push(format!("{port} was {before}, but is now {now}"));
            }
            if r.module.moved_images > 0 {
                let (n, name) = (r.module.moved_images, self.name(now));
                status.errors.push(format!(
                    "{port} started as {name}, but then {n} images were from somewhere else"
                ));
            }
        }
        for (half_module, ports) in ports {
            if ports.len() > 1 {
                let (name, ports) = (self.name(half_module), ports.join(" and "));
                status.errors.push(format!("{ports} are both {name}"));
            }
        }
    }

    /// Names of the half modules that these streams would have been
    fn silent_names(&self, silent: &[usize]) -> Vec<String> {
        let total = self.layout.len() * 2 * self.layout[0].len();
        // If there is a stream for every half module, an unknown one is what is left over
        let mut left = (0..total).filter(|m| !self.positions.contains(&Some(*m)));
        let unknown = self.positions.iter().filter(|p| p.is_none()).count();
        let can_tell = left.clone().count() == unknown;
        silent
            .iter()
            .map(|&stream| match self.positions[stream] {
                Some(m) => self.name(m),
                None if can_tell => left.next().map_or(self.port(stream), |m| self.name(m)),
                None => self.port(stream),
            })
            .collect()
    }

    fn port(&self, stream: usize) -> String {
        format!("UDP port {}", self.udp_port as usize + stream)
    }

    fn name(&self, half_module: usize) -> String {
        calibration::name(self.layout, half_module)
    }

    /// A list of modules, for a message
    fn which(&self, modules: &[String]) -> String {
        match modules.len() == self.progress.len() {
            true => "every module".to_string(),
            false => modules.join(", "),
        }
    }

    /// Images and packets that did not make it
    fn report_losses(
        &mut self,
        run: &Run,
        received: &[Received],
        sent: &[OutputStats],
        status: &mut Status,
    ) {
        let expected = run.settings.num_images as u64;
        let sum = |f: fn(&StreamStats) -> u64| received.iter().map(|r| f(&r.stats)).sum::<u64>();
        let mut short = BTreeMap::<u64, Vec<String>>::new();
        for r in received {
            let missing = (expected + r.stats.extra_images).saturating_sub(r.stats.images);
            if missing > 0 {
                let name = self.name(r.module.half_module);
                short.entry(missing).or_default().push(name);
            }
        }
        for (missing, modules) in short {
            let which = self.which(&modules);
            status
                .errors
                .push(format!("{missing} whole images missing from {which}"));
        }
        let incomplete = received.iter().filter(|r| r.stats.incomplete_images > 0);
        let modules: Vec<_> = incomplete
            .map(|r| self.name(r.module.half_module))
            .collect();
        if !modules.is_empty() {
            status.errors.push(format!(
                "{} images not sent, with {} packets missing, from {}",
                sum(|s| s.incomplete_images),
                sum(|s| s.packets_missing),
                self.which(&modules)
            ));
        }
        let silent: Vec<_> = (0..self.progress.len())
            .filter(|i| received.iter().all(|r| r.stream != *i))
            .collect();
        status.modules_silent = self.silent_names(&silent);
        if !silent.is_empty() {
            let names = status.modules_silent.join(", ");
            let ports: Vec<_> = silent.iter().map(|i| self.port(*i)).collect();
            let ports = ports.join(", ");
            status
                .errors
                .push(format!("nothing received from {names} ({ports})"));
        }
        if let Some(extra @ 1..) = received.iter().map(|r| r.stats.extra_images).max() {
            status
                .errors
                .push(format!("{extra} more images than the {expected} expected"));
        }
        let dropped = sum(|s| s.images_dropped);
        if dropped > 0 {
            status.errors.push(format!(
                "{dropped} images dropped because compressing or sending did not keep up"
            ));
        }
        let unsent = sent.iter().map(|s| s.images_unsent).sum::<u64>();
        if unsent > 0 {
            status
                .errors
                .push(format!("{unsent} images not sent, as nothing took them"));
        }
        for nic in &mut self.nics {
            let n = nic.take();
            if n > 0 {
                status.errors.push(format!(
                    "{} dropped {n} packets because we did not keep up",
                    nic.netdev
                ));
            }
        }
        let fullest = fullest_ring(received);
        if fullest > 0.5 {
            status.warnings.push(format!(
                "a receive ring got {:.0}% full: packets are lost at 100%",
                fullest * 100.0
            ));
        }
        for (what, n) in [
            ("malformed", sum(|s| s.bad_packets)),
            ("late", sum(|s| s.late_packets)),
            ("repeated", sum(|s| s.duplicate_packets)),
        ] {
            if n > 0 {
                status.warnings.push(format!("{n} {what} packets"));
            }
        }
    }

    /// Images that should have been corrected, and how well they could be
    fn report_calibration(&self, run: &Run, received: &[Received], status: &mut Status) {
        // Say each thing once, with the modules it applies to
        let mut errors = BTreeMap::<String, Vec<String>>::new();
        let mut flagged = [0u64; 3];
        let mut bad = Vec::new();
        for r in received {
            let name = self.name(r.module.half_module);
            let problem = match &r.module.outcome {
                Outcome::NoPedestals { exposure_ns } => Some(format!(
                    "nothing sent, no pedestals for {} ms",
                    *exposure_ns as f64 / 1e6
                )),
                Outcome::NotCorrected(why) => Some(format!("nothing sent, {why}")),
                Outcome::Corrected { outdated: true } => {
                    Some("corrected with outdated pedestals".to_string())
                }
                _ => None,
            };
            if matches!(
                r.module.outcome,
                Outcome::NoPedestals { .. } | Outcome::Corrected { outdated: true }
            ) {
                bad.push(name.clone());
            }
            for p in problem.into_iter().chain(r.module.problems.iter().cloned()) {
                errors.entry(p).or_default().push(name.clone());
            }
            for (total, n) in flagged.iter_mut().zip(r.module.header_modes) {
                *total += n;
            }
        }
        // Without a wavelength, nobody looked at the pedestals
        if run.settings.mode == Some(RunMode::Normal)
            && run
                .settings
                .wavelength
                .and_then(calibration::energy_kev)
                .is_some()
        {
            status.pedestals_bad = Some(bad);
        }
        for (problem, modules) in errors {
            let which = self.which(&modules);
            status.errors.push(format!("{problem}: {which}"));
        }
        if run.settings.mode != Some(RunMode::Pedestal) {
            match flagged {
                [_, 0, 0] => (),
                [0, _, 0] | [0, 0, _] => status
                    .warnings
                    .push("the detector was in a fixed gain mode".to_string()),
                _ => status.errors.push(
                    "the headers look like a pedestal run, but the mode was not Pedestal"
                        .to_string(),
                ),
            }
        }
    }

    /// Decide whether to use the pedestals from a run
    fn finish_pedestals<'a>(
        &self,
        run: &Run,
        received: impl Iterator<Item = &'a mut Received>,
        status: &mut Status,
    ) {
        let mut passed = BTreeMap::new();
        let mut exposures = BTreeMap::<u64, usize>::new();
        let mut failed = Vec::new();
        let mut warnings = BTreeMap::<String, Vec<String>>::new();
        let (mut with_flags, mut without_flags) = (0, 0);
        let mut seen = BTreeSet::new();
        for r in received {
            seen.insert(r.module.half_module);
            let name = self.name(r.module.half_module);
            let Outcome::Pedestals {
                exposure_ns,
                verdict,
                values,
            } = std::mem::take(&mut r.module.outcome)
            else {
                continue;
            };
            match verdict.no_header_flags {
                true => without_flags += 1,
                false => with_flags += 1,
            }
            for w in &verdict.warnings {
                warnings.entry(w.clone()).or_default().push(name.clone());
            }
            match verdict.failure {
                Some(why) => failed.push(format!("{name} ({why})")),
                None => {
                    *exposures.entry(exposure_ns).or_default() += 1;
                    passed.insert(r.module.half_module, (exposure_ns, values));
                }
            }
        }
        for (warning, modules) in warnings {
            let which = self.which(&modules);
            status.warnings.push(format!("{warning}: {which}"));
        }
        // They should all agree
        let exposure = exposures.iter().max_by_key(|(_, n)| **n).map(|(e, _)| *e);
        let mut new = BTreeMap::new();
        for (half_module, (exposure_ns, values)) in passed {
            if Some(exposure_ns) == exposure {
                new.insert(half_module, values);
            } else {
                let name = self.name(half_module);
                failed.push(format!("{name} (a different exposure time)"));
            }
        }
        if without_flags > 0 {
            status.warnings.push(match with_flags {
                0 => "no header said that the gain was forced, so only the pixels were checked"
                    .to_string(),
                _ => format!("{without_flags} half modules have no forced gain in their headers"),
            });
        }

        let streams = self.progress.len();
        match exposure {
            Some(exposure_ns) if run_is_good(new.len(), streams) => {
                if !failed.is_empty() {
                    let failed = failed.join(", ");
                    status.errors.push(format!("no new pedestals for {failed}"));
                }
                info!(
                    "Run {}: new pedestals for {} of {streams} half modules, for {} ms",
                    run.id,
                    new.len(),
                    exposure_ns as f64 / 1e6
                );
                let bad = seen.iter().filter(|m| !new.contains_key(m));
                let bad = bad.map(|m| self.name(*m));
                status.pedestals_bad = Some(bad.chain(status.modules_silent.clone()).collect());
                if let Err(e) = self.pedestals.register(exposure_ns, new) {
                    status.errors.push(format!("{e:#}"));
                }
            }
            _ => {
                // The reasons are probably all alike
                let example = failed
                    .first()
                    .map_or(String::new(), |f| format!(", e.g. {f}"));
                status.errors.push(format!(
                    "pedestals not used: only {} of {streams} half modules were good{example}",
                    new.len()
                ));
            }
        }
        self.pedestals.set_pending(false);
    }

    fn summarise(&self, run: &Run, received: &[Received], sent: &[OutputStats]) {
        let sum = |f: fn(&StreamStats) -> u64| received.iter().map(|r| f(&r.stats)).sum::<u64>();
        let total = |f: fn(&OutputStats) -> u64| sent.iter().map(f).sum::<u64>();
        let time = |f: fn(&OutputStats) -> Duration| sent.iter().map(f).sum::<Duration>();
        info!(
            "Run {} finished in {:.2} s: {} images from {} streams, {} incomplete",
            run.id,
            run.started.elapsed().as_secs_f32(),
            sum(|s| s.images),
            received.len(),
            sum(|s| s.incomplete_images),
        );
        info!(
            "Run {}: sent {} images, {:.1} GB. Spent {:.1} s compressing, {:.1} s sending. Fewest spare buffers {}",
            run.id,
            total(|s| s.images_sent),
            total(|s| s.bytes_sent) as f64 / 1e9,
            time(|s| s.compressing).as_secs_f32(),
            time(|s| s.sending).as_secs_f32(),
            received
                .iter()
                .map(|r| r.stats.fewest_spare)
                .min()
                .unwrap_or(0),
        );
        let longest = |f: fn(&StreamStats) -> Duration| {
            let longest = received.iter().map(|r| f(&r.stats)).max();
            longest.unwrap_or_default().as_secs_f64() * 1e3
        };
        let working = received.iter().map(|r| r.stats.working).sum::<Duration>();
        info!(
            "Run {}: receiving took {:.2} s of work for each stream. Fullest ring {:.1}%, longest gap {:.2} ms, {:.1} sleeps per image, slowest to finish {:.2} ms",
            run.id,
            working.as_secs_f64() / received.len().max(1) as f64,
            fullest_ring(received) * 100.0,
            longest(|s| s.longest_gap),
            sum(|s| s.sleeps) as f64 / sum(|s| s.images).max(1) as f64,
            longest(|s| s.ending),
        );
    }
}

/// Of any stream, from 0 to 1
fn fullest_ring(received: &[Received]) -> f32 {
    let rings = received.iter().map(|r| r.stats.fullest_ring);
    rings.fold(0.0, f32::max)
}

fn announce(run: &Run) {
    let s = &run.settings;
    info!(
        "Run {} started: {} images, {} mode, first frame number {}",
        run.id,
        s.num_images,
        s.mode.map_or("unknown".to_string(), |m| format!("{m:?}")),
        run.first_frame
    );
    for problem in &run.problems {
        error!("Run {}: {problem}", run.id);
    }
}
