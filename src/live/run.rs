//! Which run does a packet belong to?
//!
//! Nothing announces a run: it starts with the first packet any stream gets. That
//! stream freezes the settings and the first frame number for all the others (see
//! [`Runs`]). A stream's part in a run ends when it has every image, when packets
//! stop, or when a packet arrives that can only be from another run (see
//! [`Membership`]).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::settings::{Frozen, RunSettings};

/// How many frames late a packet can be. The same as the assembler allows.
const STRAGGLE: u64 = rxring::LOOKBACK;
/// The shortest time between two runs
const PAUSE: Duration = Duration::from_millis(20);
/// How long after a run stragglers from it can still turn up
const STRAGGLE_TIME: Duration = Duration::from_secs(1);

/// One run, shared by every stream taking part
#[derive(Debug)]
pub struct Run {
    /// Counts up from 0
    pub id: u32,
    pub settings: RunSettings,
    /// Anything wrong with the settings when they were frozen
    pub problems: Vec<String>,
    /// The detector's number for the first image
    pub first_frame: u64,
    pub started: Instant,
}

impl Run {
    /// Index of a frame in the run, or None if it is from before the run
    pub fn index(&self, frame: u64) -> Option<u64> {
        frame.checked_sub(self.first_frame)
    }

    fn expects(&self, frame: u64) -> bool {
        let n = self.settings.num_images as u64;
        frame + STRAGGLE >= self.first_frame && (n == 0 || frame < self.first_frame + n)
    }
}

/// How long a run can still be joined after every stream in it has finished. In a
/// very short run, some streams finish before others have seen a packet.
pub const LINGER: Duration = Duration::from_millis(500);

/// The current run, if there is one
pub struct Runs {
    freeze: Box<dyn Fn() -> Frozen + Send + Sync>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The latest run, which may have ended
    current: Option<Arc<Run>>,
    /// Streams taking part in `current`
    active: usize,
    /// When the last of them left
    ended: Option<Instant>,
    next_id: u32,
}

impl Runs {
    /// `freeze` is called at the first packet of each run. It must not block.
    pub fn new(freeze: impl Fn() -> Frozen + Send + Sync + 'static) -> Self {
        Runs {
            freeze: Box::new(freeze),
            state: Mutex::default(),
        }
    }

    /// A stream has a packet for a run that it is not taking part in: join the
    /// current run, or start a new one. `previous` is the last run the stream took
    /// part in, which it knows this packet is not from.
    pub fn join(&self, frame: u64, previous: Option<&Run>, now: Instant) -> Arc<Run> {
        let mut state = self.state.lock().unwrap();
        if let Some(run) = &state.current
            && previous.is_none_or(|p| p.id < run.id)
            && run.expects(frame)
            && state.ended.is_none_or(|t| now - t < LINGER)
        {
            let run = run.clone();
            state.ended = None;
            state.active += 1;
            return run;
        }
        let Frozen { settings, problems } = (self.freeze)();
        let run = Arc::new(Run {
            id: state.next_id,
            settings,
            problems,
            first_frame: frame,
            started: now,
        });
        state.next_id += 1;
        state.ended = None;
        state.current = Some(run.clone());
        state.active = 1;
        run
    }

    /// A stream's part in `run` has ended
    pub fn leave(&self, run: &Run, now: Instant) {
        let mut state = self.state.lock().unwrap();
        // Unless some other stream has already started the next run
        if state.current.as_ref().is_some_and(|r| r.id == run.id) {
            state.active -= 1;
            if state.active == 0 {
                state.ended = Some(now);
            }
        }
    }
}

/// What to do with a packet
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// It is part of the run this stream is in
    Current,
    /// It is from another run: end this one, if in one, and call [`Membership::join`]
    NewRun,
    /// It is a late packet from a run that has ended
    Straggler,
}

/// One stream's part in the runs
pub struct Membership {
    runs: Arc<Runs>,
    run: Option<Arc<Run>>,
    /// The last run we were in, the newest frame we saw of it, and when it ended
    last: Option<(Arc<Run>, u64, Instant)>,
    newest: u64,
    last_packet: Instant,
    /// Longest time between two packets in this run
    longest_gap: Duration,
    /// How long without packets ends a run, if images are arriving quickly
    timeout: Duration,
}

impl Membership {
    pub fn new(runs: Arc<Runs>, timeout: Duration) -> Self {
        Membership {
            runs,
            run: None,
            last: None,
            newest: 0,
            last_packet: Instant::now(),
            longest_gap: Duration::ZERO,
            timeout,
        }
    }

    pub fn run(&self) -> Option<&Arc<Run>> {
        self.run.as_ref()
    }

    /// Decide about a packet from `frame` that arrived at `now`
    pub fn packet(&mut self, frame: u64, now: Instant) -> Verdict {
        let Some(run) = &self.run else {
            return match &self.last {
                Some((run, newest, ended))
                    if is_straggler(run, *newest, frame) && now - *ended < STRAGGLE_TIME =>
                {
                    Verdict::Straggler
                }
                _ => Verdict::NewRun,
            };
        };
        // Still getting late packets from the run before?
        if let Some((last, newest, ended)) = &self.last
            && !run.expects(frame)
            && is_straggler(last, *newest, frame)
            && now - *ended < STRAGGLE_TIME
        {
            return Verdict::Straggler;
        }

        let gap = now - self.last_packet;
        // The detector has started counting again
        let restarted = frame + STRAGGLE < self.newest.max(run.first_frame);
        // More images than expected are from a new run only if there was a pause.
        // Otherwise the expected number is wrong, and it is still the same run.
        let too_many =
            !run.expects(frame) && frame > self.newest && gap > (self.longest_gap * 3).max(PAUSE);
        if restarted || too_many {
            return Verdict::NewRun;
        }
        self.longest_gap = self.longest_gap.max(gap);
        self.last_packet = now;
        self.newest = self.newest.max(frame);
        Verdict::Current
    }

    /// Take part in the run that a [`Verdict::NewRun`] packet belongs to
    ///
    /// # Panics
    /// If still in a run.
    pub fn join(&mut self, frame: u64, now: Instant) -> Arc<Run> {
        assert!(self.run.is_none(), "still in a run");
        let run = self
            .runs
            .join(frame, self.last.as_ref().map(|(run, ..)| &**run), now);
        self.run = Some(run.clone());
        self.newest = frame;
        self.last_packet = now;
        self.longest_gap = Duration::ZERO;
        run
    }

    /// Have packets stopped for long enough that the run must be over? Allows for
    /// images that are far apart, going by `exposure` and by how it went so far.
    ///
    /// `complete` if we have the last image expected. There is still a short wait
    /// then, in case there are more images than expected.
    pub fn timed_out(&self, now: Instant, exposure: Duration, complete: bool) -> bool {
        let slowest = self.longest_gap.max(exposure) * 3;
        let limit = if complete {
            slowest.clamp(PAUSE, 5 * PAUSE)
        } else {
            slowest.max(self.timeout)
        };
        self.run.is_some() && now - self.last_packet > limit
    }

    /// Our part in the run is over
    pub fn leave(&mut self, now: Instant) {
        if let Some(run) = self.run.take() {
            self.runs.leave(&run, now);
            self.last = Some((run, self.newest, now));
        }
    }
}

impl Drop for Membership {
    fn drop(&mut self) {
        self.leave(Instant::now());
    }
}

/// Could `frame` be a late packet from `run`, which has ended, and of which the
/// newest frame seen was `newest`?
fn is_straggler(run: &Run, newest: u64, frame: u64) -> bool {
    // The first frame again is more likely to be a new run of very few images
    frame <= newest && frame + STRAGGLE >= newest && frame != run.first_frame
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pvs::RunMode;

    fn runs(num_images: u32) -> Arc<Runs> {
        Arc::new(Runs::new(move || Frozen {
            settings: RunSettings {
                num_images,
                mode: Some(RunMode::Raw),
                pedestal_frames: 0,
                pedestal_loops: 0,
                wavelength: None,
            },
            problems: vec![],
        }))
    }

    /// A stream, and its own clock
    struct Stream(Membership, Instant);
    impl Stream {
        fn new(runs: &Arc<Runs>) -> Self {
            let m = Membership::new(runs.clone(), Duration::from_millis(500));
            Stream(m, Instant::now())
        }
        fn wait(&mut self, ms: u64) {
            self.1 += Duration::from_millis(ms);
        }
        /// Deal with a packet as the receive loop does. Returns the run it went to.
        fn get(&mut self, frame: u64) -> Option<(u32, u64)> {
            match self.0.packet(frame, self.1) {
                Verdict::Straggler => return None,
                Verdict::Current => (),
                Verdict::NewRun => {
                    self.0.leave(self.1);
                    self.0.join(frame, self.1);
                }
            }
            let run = self.0.run().unwrap();
            Some((run.id, run.index(frame).unwrap()))
        }
        fn end(&mut self) {
            self.0.leave(self.1);
        }
    }

    #[test]
    fn streams_share_a_run_and_its_first_frame() {
        let runs = runs(10);
        let (mut a, mut b) = (Stream::new(&runs), Stream::new(&runs));
        assert_eq!(a.get(100), Some((0, 0)));
        // b lost its first image, but the numbering does not shift
        assert_eq!(b.get(101), Some((0, 1)));
        assert_eq!(a.get(101), Some((0, 1)));
    }

    #[test]
    fn a_run_is_over_when_every_stream_has_left() {
        let runs = runs(10);
        let (mut a, mut b) = (Stream::new(&runs), Stream::new(&runs));
        a.get(100);
        b.get(100);
        a.end();
        assert!(runs.state.lock().unwrap().ended.is_none());
        b.end();
        assert!(runs.state.lock().unwrap().ended.is_some());
        assert_eq!(b.get(110), Some((1, 0)));
        assert_eq!(a.get(110), Some((1, 0)));
    }

    #[test]
    fn counter_restarts_while_a_stream_is_still_waiting() {
        let runs = runs(10);
        let (mut a, mut b) = (Stream::new(&runs), Stream::new(&runs));
        // b loses the last image, so is still in the run when the next one starts
        for f in 1..=9 {
            b.get(f);
        }
        for f in 1..=10 {
            a.get(f);
        }
        a.end();
        a.wait(50);
        b.wait(50);
        assert_eq!(a.get(1), Some((1, 0)));
        assert_eq!(b.get(1), Some((1, 0)));
        // b leaving the old run must not have ended the new one
        assert_eq!(runs.state.lock().unwrap().active, 2);
    }

    #[test]
    fn counter_carries_on_while_a_stream_is_still_waiting() {
        let runs = runs(10);
        let (mut a, mut b) = (Stream::new(&runs), Stream::new(&runs));
        for f in 1..=9 {
            b.get(f);
            b.wait(1);
        }
        for f in 1..=10 {
            a.get(f);
        }
        a.end();
        b.wait(100);
        assert_eq!(b.get(11), Some((1, 0)));
        assert_eq!(a.get(11), Some((1, 0)));
    }

    #[test]
    fn more_images_than_expected_stay_in_the_run() {
        let runs = runs(10);
        let mut a = Stream::new(&runs);
        for f in 0..100 {
            assert_eq!(a.get(f), Some((0, f)));
            a.wait(1);
        }
    }

    #[test]
    fn stragglers_do_not_start_a_run() {
        for next in [1, 11] {
            let runs = runs(10);
            let mut a = Stream::new(&runs);
            for f in 1..=10 {
                a.get(f);
            }
            a.end();
            assert_eq!(a.get(9), None);
            assert!(runs.state.lock().unwrap().ended.is_some());
            // Nor when the next run has started
            assert_eq!(a.get(next), Some((1, 0)));
            if next == 11 {
                assert_eq!(a.get(8), None);
            }
            assert_eq!(a.get(next + 1), Some((1, 1)));
        }
    }

    #[test]
    fn repeated_single_images_are_separate_runs() {
        let runs = runs(1);
        let mut a = Stream::new(&runs);
        for id in 0..3 {
            assert_eq!(a.get(1), Some((id, 0)));
            a.end();
            a.wait(100);
        }
    }

    #[test]
    fn one_stream_can_finish_before_another_starts() {
        let runs = runs(1);
        let (mut a, mut b) = (Stream::new(&runs), Stream::new(&runs));
        for id in 0..3 {
            assert_eq!(a.get(1), Some((id, 0)));
            a.end();
            assert_eq!(b.get(1), Some((id, 0)));
            b.end();
            a.wait(50);
            b.wait(50);
        }
        // Too long after to be the same run
        let mut c = Stream::new(&runs);
        c.wait(1000);
        assert_eq!(c.get(1), Some((3, 0)));
    }

    #[test]
    fn slow_images_do_not_time_out() {
        let runs = runs(10);
        let mut a = Stream::new(&runs);
        a.get(1);
        a.wait(900);
        assert!(!a.0.timed_out(a.1, Duration::from_millis(800), false));
        assert!(a.0.timed_out(a.1, Duration::ZERO, false));
        // One gap that long has been seen, so now it is allowed for
        a.get(2);
        a.wait(900);
        assert!(!a.0.timed_out(a.1, Duration::ZERO, false));
        assert!(a.0.timed_out(a.1, Duration::ZERO, true));
        a.wait(2000);
        assert!(a.0.timed_out(a.1, Duration::ZERO, false));
    }
}
