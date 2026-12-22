//! Receive one stream: a thread that polls the NIC and starts the GPU work

use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, Sender};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use morgul_gpu::pedestals::{
    HeaderCheck, Verdict as PedestalVerdict, expected_mode, forced_mode, judge,
};
use morgul_gpu::{Bitshuffle, Calibration, Correction, PedestalSums};
use rxring::header::{FRAME_BYTES, PACKETS_PER_FRAME};
use rxring::{PacketRing, SlsDetectorHeader};
use rxverbs::cuda::cudarc::driver::{
    CudaContext, CudaEvent, CudaSlice, CudaStream, DevicePtr, result,
};
use rxverbs::cuda::{EventPool, err};
use rxverbs::{GpuAssembler, GpuFrame, POLL_BATCH, RdmaConfig, RdmaRing};

use super::calibration::{Gains, PedestalLibrary, energy_kev};
use super::output::{HostImage, Output};
use super::run::{Membership, Run, Verdict};
use super::settings::check_pedestal;
use crate::pvs::RunMode;

/// Progress in the current run, for display
#[derive(Debug, Default)]
pub struct Progress {
    pub images: AtomicU64,
}

/// What became of one stream's images in one run
#[derive(Debug, Default)]
pub enum Outcome {
    /// Sent on uncorrected, as asked
    #[default]
    Raw,
    /// Should have been corrected, but could not be for this reason, so not sent
    NotCorrected(&'static str),
    /// Not sent, as there are none for this exposure time
    NoPedestals { exposure_ns: u64 },
    Corrected {
        /// With pedestals older than those of other modules
        outdated: bool,
    },
    /// Sent on uncorrected, and made into pedestals
    Pedestals {
        exposure_ns: u64,
        verdict: PedestalVerdict,
        values: Vec<f32>,
    },
}

/// Which half module a stream turned out to be, and what became of its images
#[derive(Debug, Default)]
pub struct Module {
    pub half_module: usize,
    pub outcome: Outcome,
    /// Other things that should be known
    pub problems: Vec<String>,
    /// Images that said they were from some other half module than the first one did
    pub moved_images: u64,
    /// Images whose headers say they were in each forced gain mode, G0 meaning
    /// that it was not forced
    pub header_modes: [u64; 3],
}

// The longest to sleep without looking, as only packets wake us
/// While the GPU is working, as its end does not wake us
const WAIT_FOR_GPU: Duration = Duration::from_millis(1);
/// During a run, to notice when it ends
const WAIT_IN_RUN: Duration = Duration::from_millis(5);
/// Between runs, to notice new pedestals and when to stop
const WAIT_IDLE: Duration = Duration::from_millis(50);

/// How one stream did in one run
#[derive(Debug, Clone, Copy, Default)]
pub struct StreamStats {
    /// Images received, complete or not
    pub images: u64,
    /// Images with packets missing. These are not sent or used.
    pub incomplete_images: u64,
    /// Images beyond the number expected
    pub extra_images: u64,
    /// Packets missing from incomplete images
    pub packets_missing: u64,
    /// Images dropped because the output thread did not keep up
    pub images_dropped: u64,
    /// Malformed, late or repeated packets
    pub bad_packets: u64,
    pub late_packets: u64,
    pub duplicate_packets: u64,
    /// How few spare output buffers there were at the worst time
    pub fewest_spare: usize,
    /// How full the ring got, from 0 to 1. Packets are lost when it is full.
    pub fullest_ring: f32,
    /// The longest that this thread was away from the ring, doing something else
    pub longest_gap: Duration,
    /// Times that it slept
    pub sleeps: u64,
    /// Time spent on packets and images, and not only on looking for them
    pub working: Duration,
    /// Time from the end of the run until ready for the next one
    pub ending: Duration,
}

/// Keeps track of how well a thread keeps up with its ring
struct Pace {
    slots: f32,
    /// When we last looked at the ring, and whether there was anything to do
    last: Instant,
    worked: bool,
    slept: Duration,
    /// Packets taken without having caught up, and the slots in use before those
    backlog: u64,
    in_use: u64,
}

impl Pace {
    fn new(slots: usize) -> Self {
        Pace {
            slots: slots as f32,
            last: Instant::now(),
            worked: false,
            slept: Duration::ZERO,
            backlog: 0,
            in_use: 0,
        }
    }

    /// We have just taken `n` packets from the ring, and now `in_use` slots are in use
    fn polled(&mut self, n: usize, in_use: u64, now: Instant, stats: &mut StreamStats) {
        let slept = std::mem::take(&mut self.slept);
        stats.sleeps += (slept > Duration::ZERO) as u64;
        let away = (now - self.last).saturating_sub(slept);
        self.last = now;
        stats.longest_gap = stats.longest_gap.max(away);
        if self.worked {
            stats.working += away;
        }
        if self.backlog == 0 {
            self.in_use = in_use - n as u64;
        }
        self.backlog += n as u64;
        // Too high if slots are freed while catching up, so this errs on the safe side
        let used = ((self.in_use + self.backlog) as f32 / self.slots).min(1.0);
        stats.fullest_ring = stats.fullest_ring.max(used);
        if n < POLL_BATCH {
            self.backlog = 0; // caught up
        }
    }
}

/// Everything that lives on the GPU for one stream. Creating it loads CUDA
/// modules, so every stream must do that before any of them starts receiving.
pub struct StreamGpu {
    stream: Arc<CudaStream>,
    bitshuffle: Bitshuffle,
    /// Where images are bitshuffled. One will do, as `stream` runs things in order.
    shuffled: u64,
    _shuffled_memory: CudaSlice<u8>,
    calibrator: Calibrator,
    assembler: GpuAssembler<RdmaRing>,
}

/// The calibration that all the streams share
#[derive(Clone)]
pub struct SharedCalibration {
    pub gains: Arc<Gains>,
    pub pedestals: Arc<PedestalLibrary>,
    /// Half modules in a column of the detector
    pub rows: usize,
}

/// Corrects one stream's images, or makes pedestals from them
struct Calibrator {
    shared: SharedCalibration,
    stream: Arc<CudaStream>,
    kernels: Correction,
    /// Where images are corrected
    corrected: u64,
    _corrected_memory: CudaSlice<u8>,
    sums: PedestalSums,
    /// On the GPU, and which half module they are for
    gains: Option<(usize, Calibration<f64>)>,
    /// On the GPU, if we have any for `pedestals_for`
    pedestals: Option<(Calibration<f32>, bool)>,
    /// (library version, exposure time in ns, half module)
    pedestals_for: Option<(u64, u64, usize)>,
    /// What to do with the images of this run
    action: Action,
    headers: HeaderCheck,
    module: Module,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Action {
    PassOn,
    /// Send nothing, so that nobody mistakes it for corrected data
    Withhold,
    Correct {
        energy_kev: f32,
    },
    Accumulate {
        frames: u32,
        loops: u32,
        exposure_ns: u64,
    },
}

impl Calibrator {
    fn new(
        stream: &Arc<CudaStream>,
        shared: SharedCalibration,
        half_module: usize,
    ) -> io::Result<Self> {
        // SAFETY: correcting an image writes all of it, before anything reads it
        let memory = unsafe { stream.alloc::<u8>(FRAME_BYTES) }.map_err(err)?;
        let corrected = memory.device_ptr(stream).0;
        let mut c = Calibrator {
            stream: stream.clone(),
            kernels: Correction::new(stream)?,
            corrected,
            _corrected_memory: memory,
            sums: PedestalSums::new(stream)?,
            gains: None,
            pedestals: None,
            pedestals_for: None,
            action: Action::PassOn,
            headers: HeaderCheck::default(),
            module: Module::default(),
            shared,
        };
        c.load_gains(half_module)?;
        // Most likely the exposure time that will be used next
        if let Some((exposure_ns, ..)) = c.shared.pedestals.summary().last() {
            c.load_pedestals(*exposure_ns, half_module)?;
        }
        Ok(c)
    }

    fn load_gains(&mut self, half_module: usize) -> io::Result<()> {
        if self.gains.as_ref().is_none_or(|(m, _)| *m != half_module) {
            self.gains = match self.shared.gains.get(half_module) {
                Some(map) => Some((half_module, Calibration::upload(&self.stream, &map)?)),
                None => None,
            };
        }
        Ok(())
    }

    fn load_pedestals(&mut self, exposure_ns: u64, half_module: usize) -> io::Result<()> {
        let wanted = (self.shared.pedestals.version(), exposure_ns, half_module);
        if self.pedestals_for != Some(wanted) {
            self.pedestals = match self.shared.pedestals.get(exposure_ns, half_module) {
                Some(p) => Some((Calibration::upload(&self.stream, &p.values)?, p.outdated)),
                None => None,
            };
            self.pedestals_for = Some(wanted);
        }
        Ok(())
    }

    /// Between runs, fetch new pedestals if there are any, so that they are ready
    fn idle(&mut self) -> io::Result<()> {
        match self.pedestals_for {
            Some((version, exposure_ns, half_module))
                if version != self.shared.pedestals.version() =>
            {
                self.load_pedestals(exposure_ns, half_module)
            }
            _ => Ok(()),
        }
    }

    /// Where the detector says an image is from
    fn half_module(&self, header: &SlsDetectorHeader) -> usize {
        header.column as usize * self.shared.rows + header.row as usize
    }

    fn start(&mut self, run: &Run, header: &SlsDetectorHeader) -> io::Result<()> {
        let half_module = self.half_module(header);
        let exposure_ns = header.exposure_length as u64 * 100;
        self.module = Module {
            half_module,
            ..Default::default()
        };
        self.headers = HeaderCheck::default();
        self.action = Action::PassOn;
        let s = &run.settings;
        match s.mode {
            None => {
                self.action = Action::Withhold;
                self.module.outcome = Outcome::NotCorrected("the run mode is not known");
            }
            Some(RunMode::Raw) => (),
            Some(RunMode::Pedestal) => {
                // Otherwise the reason is in the run's own list of problems
                if check_pedestal(s.num_images, s.pedestal_frames, s.pedestal_loops).is_ok() {
                    self.shared.pedestals.set_pending(true);
                    self.sums.clear()?;
                    // So that the new ones are fetched as soon as they are ready
                    self.pedestals_for = Some((0, exposure_ns, half_module));
                    self.pedestals = None;
                    self.action = Action::Accumulate {
                        frames: s.pedestal_frames,
                        loops: s.pedestal_loops,
                        exposure_ns,
                    };
                }
            }
            Some(RunMode::Normal) => {
                self.action = Action::Withhold;
                if self.shared.pedestals.is_pending() {
                    let p = "started before the last pedestal run had been dealt with";
                    self.module.problems.push(p.to_string());
                }
                self.load_gains(half_module)?;
                self.load_pedestals(exposure_ns, half_module)?;
                let energy = s.wavelength.and_then(energy_kev);
                self.module.outcome = match (energy, &self.gains, &self.pedestals) {
                    (None, ..) => Outcome::NotCorrected("no wavelength"),
                    (_, None, _) => Outcome::NotCorrected("no gain map"),
                    (.., None) => Outcome::NoPedestals { exposure_ns },
                    (Some(energy), Some(_), Some((_, outdated))) => {
                        self.action = Action::Correct {
                            energy_kev: energy as f32,
                        };
                        Outcome::Corrected {
                            outdated: *outdated,
                        }
                    }
                };
            }
        }
        Ok(())
    }

    /// Launch what this run needs done to an image. Returns the image to send on, if any,
    /// and whether it is corrected.
    fn image(&mut self, f: &GpuFrame<'_>, index: u64) -> io::Result<Option<(u64, bool)>> {
        if let Some(mode) = forced_mode(f.header.daq_info) {
            self.module.header_modes[mode as usize] += 1;
        }
        if self.half_module(f.header) != self.module.half_module {
            // The calibration we have is for somewhere else
            self.module.moved_images += 1;
            return Ok(match self.action {
                Action::PassOn | Action::Accumulate { .. } => Some((f.data, false)),
                Action::Correct { .. } | Action::Withhold => None,
            });
        }
        match self.action {
            Action::PassOn => Ok(Some((f.data, false))),
            Action::Withhold => Ok(None),
            Action::Accumulate { frames, loops, .. } => {
                self.headers.image(index, f.header.daq_info, frames, loops);
                let mode = expected_mode(index, frames, loops);
                // SAFETY: `f.data` is a whole image, valid until the stream gets here
                unsafe { self.kernels.accumulate(f.data, &mut self.sums, mode) }?;
                Ok(Some((f.data, false)))
            }
            Action::Correct { energy_kev } => {
                let (Some((_, gains)), Some((pedestals, _))) = (&self.gains, &self.pedestals)
                else {
                    unreachable!("checked at the start of the run");
                };
                // SAFETY: as above, and nothing else uses `corrected`. The maps are only
                // replaced between runs, and are freed in order with the stream's work.
                unsafe {
                    self.kernels
                        .correct(gains, pedestals, f.data, self.corrected, energy_kev)
                }?;
                Ok(Some((self.corrected, true)))
            }
        }
    }

    /// Waits for the GPU
    fn end(&mut self) -> io::Result<Module> {
        let mut module = std::mem::take(&mut self.module);
        if let Action::Accumulate { exposure_ns, .. } = self.action {
            let (values, n) = self.kernels.finalize(&self.sums)?;
            let mut verdict = judge(&self.headers, &n);
            if module.moved_images > 0 {
                verdict.failure = Some("its position changed".to_string());
            }
            module.outcome = Outcome::Pedestals {
                exposure_ns,
                verdict,
                values,
            };
        }
        self.action = Action::PassOn;
        Ok(module)
    }
}

impl StreamGpu {
    /// `half_module` is which one we will probably receive. Its calibration is loaded in
    /// advance, but the headers decide.
    pub fn new(
        ctx: &Arc<CudaContext>,
        ring: &RdmaConfig,
        calibration: SharedCalibration,
        half_module: usize,
    ) -> Result<Self> {
        let stream = ctx.new_stream().map_err(err)?;
        let ring = RdmaRing::new(ring)
            .with_context(|| format!("cannot receive on {}:{}", ring.netdev, ring.udp_port))?;
        // SAFETY: bitshuffling an image writes all of it, before anything reads it
        let memory = unsafe { stream.alloc::<u8>(FRAME_BYTES) }.map_err(err)?;
        let shuffled = memory.device_ptr(&stream).0;
        Ok(StreamGpu {
            bitshuffle: Bitshuffle::new(&stream)?,
            shuffled,
            _shuffled_memory: memory,
            calibrator: Calibrator::new(&stream, calibration, half_module)?,
            assembler: GpuAssembler::new(ring, stream.clone())?,
            stream,
        })
    }
}

/// An image the GPU is working on
struct Pending {
    done: CudaEvent,
    run: Arc<Run>,
    index: u64,
    header: SlsDetectorHeader,
    corrected: bool,
    image: HostImage,
}

/// The half of a stream that deals with whole images
struct Images<'a> {
    events: EventPool,
    calibrator: Calibrator,
    bitshuffle: Bitshuffle,
    shuffled: u64,
    spare: Vec<HostImage>,
    returned: Receiver<HostImage>,
    pending: VecDeque<Pending>,
    output: &'a Sender<Output>,
    progress: &'a Progress,
    run: Option<Arc<Run>>,
    stats: StreamStats,
    /// We have the last image of the run
    complete: bool,
}

impl Images<'_> {
    /// Launch the GPU work on an image
    fn process(&mut self, f: &GpuFrame<'_>) -> io::Result<()> {
        let run = self.run.clone().expect("images only arrive during a run");
        let Some(index) = run.index(f.header.frame_number) else {
            return Ok(()); // from before the first image, so was counted as late
        };
        let missing = PACKETS_PER_FRAME as u32 - f.packet_mask.count_ones();
        self.stats.images += 1;
        self.stats.incomplete_images += (missing > 0) as u64;
        let expected = run.settings.num_images as u64;
        self.stats.extra_images += (expected > 0 && index >= expected) as u64;
        self.stats.packets_missing += missing as u64;
        self.progress.images.store(self.stats.images, Relaxed);
        self.complete |= missing == 0 && index + 1 == expected;

        // The gaps would look like pixels without any counts, in images and in pedestals
        if missing > 0 {
            return Ok(());
        }

        // Even if we have to drop the image, it should count towards the pedestals
        let Some((data, corrected)) = self.calibrator.image(f, index)? else {
            return Ok(());
        };

        self.spare.extend(self.returned.try_iter());
        self.stats.fewest_spare = self.stats.fewest_spare.min(self.spare.len());
        let Some(mut image) = self.spare.pop() else {
            self.stats.images_dropped += 1;
            return Ok(());
        };
        // SAFETY: both are FRAME_BYTES, and stay valid until the stream gets there:
        // `data` by the assembler's rules or ours, `shuffled` as nothing else uses it
        unsafe {
            self.bitshuffle.launch(f.stream, data, self.shuffled)?;
        }
        // SAFETY: `image` is kept in `pending` until the copy has finished
        unsafe {
            result::memcpy_dtoh_async(image.bytes_mut(), self.shuffled, f.stream.cu_stream())
        }
        .map_err(err)?;
        self.pending.push_back(Pending {
            done: self.events.record()?,
            run,
            index,
            header: *f.header,
            corrected,
            image,
        });
        Ok(())
    }

    /// Pass on what the GPU has finished. Never waits.
    /// Returns the number of images.
    fn collect(&mut self) -> io::Result<usize> {
        let before = self.pending.len();
        while let Some(oldest) = self.pending.front() {
            if !oldest.done.try_is_complete().map_err(err)? {
                break;
            }
            let p = self.pending.pop_front().expect("just seen");
            self.events.give_back(p.done);
            let sent = self.output.send(Output::Image {
                run: p.run,
                index: p.index,
                header: p.header,
                corrected: p.corrected,
                image: p.image,
            });
            sent.map_err(|_| io::Error::other("the output thread has stopped"))?;
        }
        Ok(before - self.pending.len())
    }
}

/// Receive until `stop`. `started` and `ended` are called for each run.
#[allow(clippy::too_many_arguments)]
pub fn receive(
    gpu: StreamGpu,
    mut membership: Membership,
    spare: Vec<HostImage>,
    returned: Receiver<HostImage>,
    output: Sender<Output>,
    progress: &Progress,
    sleep: bool,
    stop: &AtomicBool,
    started: impl Fn(&Arc<Run>),
    ended: impl Fn(&Arc<Run>, StreamStats, Module),
) -> Result<()> {
    let StreamGpu {
        stream,
        bitshuffle,
        shuffled,
        _shuffled_memory,
        calibrator,
        mut assembler,
    } = gpu;
    let buffers = spare.len();
    let images = RefCell::new(Images {
        events: EventPool::new(&stream),
        calibrator,
        bitshuffle,
        shuffled,
        spare,
        returned,
        pending: VecDeque::new(),
        output: &output,
        progress,
        run: None,
        stats: StreamStats::default(),
        complete: false,
    });
    let mut sink = |f: &GpuFrame<'_>| images.borrow_mut().process(f);
    let mut before = *assembler.stats();
    let mut exposure = Duration::ZERO;

    let mut slots = [0u64; POLL_BATCH];
    let mut armed = false;
    let mut pace = Pace::new(assembler.ring().slots());
    let mut poll_until_stopped = || -> Result<()> {
        while !stop.load(Relaxed) {
            let n = assembler.ring_mut().poll(&mut slots)?;
            let now = Instant::now();
            let in_use = assembler.ring().in_use();
            pace.polled(n, in_use, now, &mut images.borrow_mut().stats);
            for &k in &slots[..n] {
                let header = *assembler.ring().header(k);
                if !header.is_valid() {
                    assembler.on_completion(k); // which counts it as bad
                    continue;
                }
                let frame = header.frame_number;
                match membership.packet(frame, now) {
                    Verdict::Straggler => assembler.discard(k),
                    Verdict::Current => assembler.on_completion(k),
                    Verdict::NewRun => {
                        end_run(
                            &mut assembler,
                            &mut membership,
                            &images,
                            &mut before,
                            &ended,
                        )?;
                        let run = membership.join(frame, now);
                        exposure = Duration::from_nanos(header.exposure_length as u64 * 100);
                        let mut images = images.borrow_mut();
                        images.calibrator.start(&run, &header)?;
                        images.run = Some(run.clone());
                        images.complete = false;
                        images.stats = StreamStats {
                            fewest_spare: buffers,
                            ..Default::default()
                        };
                        progress.images.store(0, Relaxed);
                        started(&run);
                        assembler.on_completion(k);
                    }
                }
            }
            assembler.process(&mut sink)?;
            let collected = images.borrow_mut().collect()?;
            pace.worked = n > 0 || collected > 0;
            if !pace.worked && membership.run().is_none() {
                images.borrow_mut().calibrator.idle()?;
            }
            if membership.timed_out(now, exposure, images.borrow().complete) {
                end_run(
                    &mut assembler,
                    &mut membership,
                    &images,
                    &mut before,
                    &ended,
                )?;
            }
            if !sleep || pace.worked {
                continue;
            }
            if !armed {
                // Then look once more, for packets that got in before this
                assembler.ring_mut().arm()?;
                armed = true;
                continue;
            }
            let timeout = if assembler.in_flight() > 0 {
                WAIT_FOR_GPU
            } else if membership.run().is_some() {
                WAIT_IN_RUN
            } else {
                WAIT_IDLE
            };
            let start = Instant::now();
            armed = !assembler.ring_mut().wait(timeout)?;
            pace.slept = start.elapsed();
        }
        end_run(
            &mut assembler,
            &mut membership,
            &images,
            &mut before,
            &ended,
        )?;
        Ok(())
    };
    let result = poll_until_stopped();
    // Even after an error, the GPU may still be writing to our buffers
    stream.synchronize().map_err(err)?;
    result
}

/// Finish our part in the run, if we are in one. Waits for the GPU.
fn end_run(
    assembler: &mut GpuAssembler<RdmaRing>,
    membership: &mut Membership,
    images: &RefCell<Images<'_>>,
    before: &mut rxring::AssemblerStats,
    ended: &impl Fn(&Arc<Run>, StreamStats, Module),
) -> io::Result<()> {
    if membership.run().is_none() {
        return Ok(());
    }
    let start = Instant::now();
    assembler.end_acquisition(&mut |f| images.borrow_mut().process(f))?;
    let mut images = images.borrow_mut();
    // The assembler waited for its own events, which come after ours
    images.collect()?;
    debug_assert!(images.pending.is_empty());
    images.complete = false;
    let module = images.calibrator.end()?;

    let run = images.run.take().expect("in a run");
    let now = *assembler.stats();
    let stats = StreamStats {
        bad_packets: now.bad_packets - before.bad_packets,
        late_packets: now.late_packets - before.late_packets,
        duplicate_packets: now.duplicate_packets - before.duplicate_packets,
        ending: start.elapsed(),
        ..images.stats
    };
    *before = now;
    images
        .output
        .send(Output::EndRun(run.clone()))
        .map_err(|_| io::Error::other("the output thread has stopped"))?;
    membership.leave(Instant::now());
    ended(&run, stats, module);
    Ok(())
}
