//! Settings of a run, from EPICS.
//!
//! The PVs are monitored all the time, so that the values are already in memory
//! when the first packet of a run arrives.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use epicars::Client;
use epicars::dbr::DbrValue;
use tokio::runtime::Handle;
use tokio::time::MissedTickBehavior;
use tracing::{error, info, warn};

use crate::pvs::{MetaPv, MetaPvOptions, RunMode};

/// Read every PV this often, as a monitor does not tell us that its IOC has gone
const CHECK_INTERVAL: Duration = Duration::from_secs(2);
/// Warn if a PV has not been read for this long
const STALE: Duration = Duration::from_secs(8);
/// Warn if a PV changes this close to the start of a run
const TOO_CLOSE: Duration = Duration::from_secs(1);

/// The settings of one run
#[derive(Debug, Clone, PartialEq)]
pub struct RunSettings {
    /// 0 if not known
    pub num_images: u32,
    /// None if not known
    pub mode: Option<RunMode>,
    pub pedestal_frames: u32,
    pub pedestal_loops: u32,
    /// Angstrom
    pub wavelength: Option<f64>,
}

/// Do the settings of a pedestal run make sense?
pub fn check_pedestal(num_images: u32, frames: u32, loops: u32) -> Result<(), String> {
    if frames < 2 || loops < 1 {
        Err(format!(
            "cannot have {frames} pedestal frames and {loops} loops"
        ))
    } else if num_images as u64 != 2 * frames as u64 * loops as u64 {
        Err(format!(
            "{frames} pedestal frames and {loops} loops do not make {num_images} images"
        ))
    } else {
        Ok(())
    }
}

/// Settings as they were at one moment
#[derive(Debug, Clone)]
pub struct Frozen {
    pub settings: RunSettings,
    /// Reasons to doubt the settings
    pub problems: Vec<String>,
}

/// What we know about one PV
#[derive(Debug, Clone)]
struct Reading {
    name: String,
    /// The value, or why it cannot be used
    value: Option<Result<f64, String>>,
    /// When we last heard from the IOC
    confirmed: Option<Instant>,
    /// When the value last changed, not counting the first time we read it
    changes: Vec<Instant>,
}

impl Reading {
    fn new(name: String) -> Self {
        Reading {
            name,
            value: None,
            confirmed: None,
            changes: Vec::new(),
        }
    }

    fn update(&mut self, value: Result<f64, String>, now: Instant) {
        self.confirmed = Some(now);
        if self.value.as_ref().is_some_and(|old| *old != value) {
            // Only the recent ones matter
            self.changes.retain(|t| now - *t < Duration::from_secs(60));
            self.changes.push(now);
        }
        self.value = Some(value);
    }
}

struct Readings {
    num_images: Reading,
    mode: Reading,
    pedestal_frames: Reading,
    pedestal_loops: Reading,
    wavelength: Reading,
}

impl Readings {
    fn all(&mut self) -> [&mut Reading; 5] {
        [
            &mut self.num_images,
            &mut self.mode,
            &mut self.pedestal_frames,
            &mut self.pedestal_loops,
            &mut self.wavelength,
        ]
    }

    fn freeze(&self, now: Instant) -> Frozen {
        let (settings, mut problems) = self.settings(now);
        for r in self.used(settings.mode) {
            if let Some(age) = r.changes.last().map(|t| now - *t)
                && let Some(Ok(value)) = &r.value
                && age < TOO_CLOSE
            {
                problems.push(format!(
                    "{} changed to {value} only {} ms before the first packet",
                    r.name,
                    age.as_millis()
                ));
            }
        }
        Frozen { settings, problems }
    }

    /// The ones that matter to a run in this mode
    fn used(&self, mode: Option<RunMode>) -> Vec<&Reading> {
        let mut used = vec![&self.num_images, &self.mode];
        match mode {
            Some(RunMode::Normal) => used.push(&self.wavelength),
            Some(RunMode::Raw) | None => (),
            Some(RunMode::Pedestal) => used.extend([&self.pedestal_frames, &self.pedestal_loops]),
        }
        used
    }

    /// The settings, and what is wrong with them apart from when they changed
    fn settings(&self, now: Instant) -> (RunSettings, Vec<String>) {
        let mut problems = Vec::new();
        let mut read = |r: &Reading| -> Option<f64> {
            let value = match &r.value {
                None => {
                    problems.push(format!("{} has never been read", r.name));
                    return None;
                }
                Some(Err(e)) => {
                    problems.push(format!("{}: {e}", r.name));
                    return None;
                }
                Some(Ok(v)) => *v,
            };
            if let Some(age) = r.confirmed.map(|t| now - t)
                && age > STALE
            {
                problems.push(format!(
                    "{} has not been readable for {:.0} s: using its last value, {value}",
                    r.name,
                    age.as_secs_f32()
                ));
            }
            Some(value)
        };

        let count = |v: Option<f64>| v.map_or(0, |v| v.max(0.0) as u32);
        let num_images = count(read(&self.num_images));
        let mode = read(&self.mode);
        // Only complain about the ones this run needs
        let pedestal = mode == Some(RunMode::Pedestal as i32 as f64);
        let (pedestal_frames, pedestal_loops) = if pedestal {
            (
                count(read(&self.pedestal_frames)),
                count(read(&self.pedestal_loops)),
            )
        } else {
            (0, 0)
        };
        let wavelength = if mode == Some(RunMode::Normal as i32 as f64) {
            read(&self.wavelength)
        } else {
            self.wavelength.value.clone().and_then(Result::ok)
        };

        if pedestal && let Err(e) = check_pedestal(num_images, pedestal_frames, pedestal_loops) {
            problems.push(format!("{e}: not making pedestals from this run"));
        }
        if num_images == 0 {
            problems.push("the number of images is not known".to_string());
        }
        let mode = match mode.map(|v| RunMode::try_from(v as i32)) {
            Some(Ok(mode)) => Some(mode),
            Some(Err(e)) => {
                problems.push(format!("{e}: sending nothing from this run"));
                None
            }
            None => {
                problems
                    .push("the run mode is not known: sending nothing from this run".to_string());
                None
            }
        };
        let settings = RunSettings {
            num_images,
            mode,
            pedestal_frames,
            pedestal_loops,
            wavelength,
        };
        (settings, problems)
    }
}

/// Decides when to say whether we are ready for a run
#[derive(Default)]
struct Readiness {
    last: Option<usize>,
    reported: Option<usize>,
}

impl Readiness {
    /// Is this number of problems news? Only once it has lasted for two checks, as a
    /// script may be part way through setting the PVs.
    fn is_news(&mut self, problems: usize) -> bool {
        let settled = self.last.replace(problems) == Some(problems);
        settled && self.reported.replace(problems) != Some(problems)
    }
}

/// Keeps the settings up to date
#[derive(Clone)]
pub struct SettingsMonitor {
    readings: Arc<Mutex<Readings>>,
    /// Why a PV is no longer monitored, if that ever happens
    failure: Arc<OnceLock<String>>,
}

/// Run `watch`, which should never end, and note it in `failure` if it does
async fn supervise(
    name: String,
    watch: impl Future<Output = ()> + Send + 'static,
    failure: Arc<OnceLock<String>>,
) {
    let why = match tokio::spawn(watch).await {
        Ok(()) => "the EPICS client has stopped".to_string(),
        Err(e) if e.is_cancelled() => return, // we are exiting
        Err(e) => e.to_string(),
    };
    let message = format!("no longer monitoring {name}: {why}");
    error!("Settings: {message}. Stopping when no run is in progress");
    let _ = failure.set(message); // the first one is enough
}

impl SettingsMonitor {
    /// Start monitoring, on `runtime`
    pub fn start(runtime: &Handle, client: Arc<Client>, pvs: &MetaPvOptions) -> Self {
        let readings = Readings {
            num_images: Reading::new(pvs.name(MetaPv::NumCapture)),
            mode: Reading::new(pvs.name(MetaPv::RunMode)),
            pedestal_frames: Reading::new(pvs.name(MetaPv::PedestalFrames)),
            pedestal_loops: Reading::new(pvs.name(MetaPv::PedestalLoops)),
            wavelength: Reading::new(pvs.wavelength_pv.clone()),
        };
        let monitor = SettingsMonitor {
            readings: Arc::new(Mutex::new(readings)),
            failure: Arc::default(),
        };
        for i in 0..5 {
            let name = monitor.readings.lock().unwrap().all()[i].name.clone();
            let watch = monitor.clone().watch(client.clone(), i);
            runtime.spawn(supervise(name, watch, monitor.failure.clone()));
        }
        monitor
    }

    /// The settings as they are now. Never waits for the network.
    pub fn freeze(&self) -> Frozen {
        let mut frozen = self.readings.lock().unwrap().freeze(Instant::now());
        frozen.problems.extend(self.failure().map(str::to_string));
        frozen
    }

    /// Why the settings can no longer be trusted. Once set, this never recovers.
    pub fn failure(&self) -> Option<&str> {
        self.failure.get().map(String::as_str)
    }

    /// Log whether the settings are ready for a run, whenever that changes
    pub async fn report_readiness(self) {
        let mut readiness = Readiness::default();
        // The PVs need a moment to connect
        tokio::time::sleep(Duration::from_secs(2)).await;
        loop {
            let (_, problems) = self.readings.lock().unwrap().settings(Instant::now());
            if readiness.is_news(problems.len()) {
                if problems.is_empty() {
                    info!("Settings are ready for a run");
                }
                for problem in problems {
                    warn!("Not ready for a run: {problem}");
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// PVs that changed just after `start`, and so perhaps too late
    pub fn changed_just_after(&self, start: Instant) -> Vec<String> {
        let mut readings = self.readings.lock().unwrap();
        let mut late = Vec::new();
        for r in readings.all() {
            if let Some(t) = r
                .changes
                .iter()
                .find(|t| **t > start && **t - start < TOO_CLOSE)
            {
                late.push(format!(
                    "{} changed {} ms after the first packet, too late for this run",
                    r.name,
                    (*t - start).as_millis()
                ));
            }
        }
        late
    }

    async fn watch(self, client: Arc<Client>, which: usize) {
        let name = self.readings.lock().unwrap().all()[which].name.clone();
        let update = |value: Result<f64, String>| {
            self.readings.lock().unwrap().all()[which].update(value, Instant::now());
        };
        let mut watcher = client.watch::<DbrValue>(&name);
        let mut check = tokio::time::interval(CHECK_INTERVAL);
        check.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                changed = watcher.changed() => {
                    if changed.is_err() {
                        return; // the client has been stopped
                    }
                    if let Ok(value) = watcher.borrow_and_update() {
                        update(number(&value));
                    }
                }
                _ = check.tick() => {
                    let read = client.get::<DbrValue>(&name);
                    if let Ok(Ok(value)) = tokio::time::timeout(CHECK_INTERVAL, read).await {
                        update(number(&value));
                    }
                }
            }
        }
    }
}

fn number(value: &DbrValue) -> Result<f64, String> {
    f64::try_from(value).map_err(|_| format!("expected a number, not {value:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn readings(now: Instant, values: [f64; 5]) -> Readings {
        let mut r = Readings {
            num_images: Reading::new("N".into()),
            mode: Reading::new("MODE".into()),
            pedestal_frames: Reading::new("F".into()),
            pedestal_loops: Reading::new("L".into()),
            wavelength: Reading::new("W".into()),
        };
        for (reading, v) in r.all().into_iter().zip(values) {
            reading.update(Ok(v), now);
        }
        r
    }

    #[tokio::test]
    async fn a_watcher_that_ends_is_a_failure() {
        let failure = Arc::<OnceLock<String>>::default();
        supervise("A".into(), async { panic!("on purpose") }, failure.clone()).await;
        let message = failure.get().unwrap();
        assert!(message.contains("monitoring A"), "{message}");
        assert!(message.contains("on purpose"), "{message}");

        let failure = Arc::<OnceLock<String>>::default();
        supervise("B".into(), async {}, failure.clone()).await;
        assert!(failure.get().unwrap().contains("client has stopped"));
    }

    #[test]
    fn good_settings_have_no_problems() {
        let t = Instant::now();
        let f = readings(t, [2000.0, 2.0, 20.0, 50.0, 0.6]).freeze(t);
        assert_eq!(f.problems, Vec::<String>::new());
        assert_eq!(
            f.settings,
            RunSettings {
                num_images: 2000,
                mode: Some(RunMode::Pedestal),
                pedestal_frames: 20,
                pedestal_loops: 50,
                wavelength: Some(0.6)
            }
        );
    }

    #[test]
    fn readiness_is_reported_when_it_settles() {
        let mut r = Readiness::default();
        let news: Vec<bool> = [2, 2, 2, 0, 0, 0, 1, 0, 0, 1, 1]
            .into_iter()
            .map(|problems| r.is_news(problems))
            .collect();
        let expected = [0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 1].map(|n| n == 1);
        assert_eq!(news, expected);
    }

    #[test]
    fn a_recent_change_does_not_affect_readiness() {
        let t = Instant::now();
        let mut r = readings(t, [100.0, 1.0, 0.0, 0.0, 0.6]);
        r.num_images.update(Ok(200.0), t);
        assert_eq!(r.settings(t).1, Vec::<String>::new());
        assert_eq!(r.freeze(t).problems.len(), 1);
    }

    #[test]
    fn unknown_settings_are_reported_not_fatal() {
        let t = Instant::now();
        let mut r = readings(t, [100.0, 7.0, 0.0, 0.0, 0.6]);
        let f = r.freeze(t);
        assert_eq!((f.settings.num_images, f.settings.mode), (100, None));
        assert_eq!(f.problems.len(), 1, "{:?}", f.problems);

        r.num_images = Reading::new("N".into());
        r.mode = Reading::new("MODE".into());
        let f = r.freeze(t);
        assert_eq!((f.settings.num_images, f.settings.mode), (0, None));
        assert!(f.problems.iter().any(|p| p == "N has never been read"));
        assert!(f.problems.iter().any(|p| p == "MODE has never been read"));
    }

    #[test]
    fn stale_and_recently_changed_values_are_reported() {
        let t = Instant::now();
        let s = Duration::from_secs(1);
        let mut r = readings(t, [100.0, 1.0, 0.0, 0.0, 0.6]);
        assert_eq!(r.freeze(t + 5 * s).problems.len(), 0);
        // N changes, and MODE is read again but is the same
        r.num_images.update(Ok(200.0), t + 9 * s);
        r.mode.update(Ok(1.0), t + 9 * s);
        let f = r.freeze(t + 9 * s + s / 2);
        assert_eq!(f.settings.num_images, 200);
        assert_eq!(f.problems.len(), 1, "{:?}", f.problems);
        assert!(f.problems[0].contains("500 ms before"), "{:?}", f.problems);
        // Nobody answers after that
        let f = r.freeze(t + 30 * s);
        assert_eq!(f.settings.num_images, 200);
        assert!(f.problems[0].contains("not been readable for 21 s"));
    }
}
