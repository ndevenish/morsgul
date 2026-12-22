//! Receive one stream: a thread that polls the NIC and starts the GPU work

use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, Sender};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use morgul_gpu::Bitshuffle;
use rxring::header::{FRAME_BYTES, PACKETS_PER_FRAME};
use rxring::{PacketRing, SlsDetectorHeader};
use rxverbs::cuda::cudarc::driver::{
    CudaContext, CudaEvent, CudaSlice, CudaStream, DevicePtr, result,
};
use rxverbs::cuda::err;
use rxverbs::{GpuAssembler, GpuFrame, POLL_BATCH, RdmaConfig, RdmaRing};

use super::output::{HostImage, Output};
use super::run::{Membership, Run, Verdict};

/// Progress in the current run, for display
#[derive(Debug, Default)]
pub struct Progress {
    pub images: AtomicU64,
}

/// How one stream did in one run
#[derive(Debug, Clone, Copy, Default)]
pub struct StreamStats {
    /// Images received, complete or not
    pub images: u64,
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
}

/// Everything that lives on the GPU for one stream. Creating it loads CUDA
/// modules, so every stream must do that before any of them starts receiving.
pub struct StreamGpu {
    stream: Arc<CudaStream>,
    bitshuffle: Bitshuffle,
    /// Where images are bitshuffled. One will do, as `stream` runs things in order.
    shuffled: u64,
    _shuffled_memory: CudaSlice<u8>,
    assembler: GpuAssembler<RdmaRing>,
}

impl StreamGpu {
    pub fn new(ctx: &Arc<CudaContext>, ring: &RdmaConfig) -> Result<Self> {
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
    image: HostImage,
}

/// The half of a stream that deals with whole images
struct Images<'a> {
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
        let run = self.run.as_ref().expect("images only arrive during a run");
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

        self.spare.extend(self.returned.try_iter());
        self.stats.fewest_spare = self.stats.fewest_spare.min(self.spare.len());
        let Some(mut image) = self.spare.pop() else {
            self.stats.images_dropped += 1;
            return Ok(());
        };
        // SAFETY: both are FRAME_BYTES, and stay valid until the stream gets there:
        // `f.data` by the assembler's rules, `shuffled` as nothing else uses it
        unsafe {
            self.bitshuffle.launch(f.stream, f.data, self.shuffled)?;
        }
        // SAFETY: `image` is kept in `pending` until the copy has finished
        unsafe {
            result::memcpy_dtoh_async(image.bytes_mut(), self.shuffled, f.stream.cu_stream())
        }
        .map_err(err)?;
        self.pending.push_back(Pending {
            done: f.stream.record_event(None).map_err(err)?,
            run: run.clone(),
            index,
            header: *f.header,
            image,
        });
        Ok(())
    }

    /// Pass on what the GPU has finished. Never waits.
    fn collect(&mut self) -> io::Result<()> {
        while let Some(oldest) = self.pending.front() {
            if !oldest.done.try_is_complete().map_err(err)? {
                break;
            }
            let p = self.pending.pop_front().expect("just seen");
            let sent = self.output.send(Output::Image {
                run: p.run,
                index: p.index,
                header: p.header,
                image: p.image,
            });
            sent.map_err(|_| io::Error::other("the output thread has stopped"))?;
        }
        Ok(())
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
    stop: &AtomicBool,
    started: impl Fn(&Arc<Run>),
    ended: impl Fn(&Arc<Run>, StreamStats),
) -> Result<()> {
    let StreamGpu {
        stream,
        bitshuffle,
        shuffled,
        _shuffled_memory,
        mut assembler,
    } = gpu;
    let buffers = spare.len();
    let images = RefCell::new(Images {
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
    let mut poll_until_stopped = || -> Result<()> {
        while !stop.load(Relaxed) {
            let n = assembler.ring_mut().poll(&mut slots)?;
            let now = Instant::now();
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
            images.borrow_mut().collect()?;
            if membership.timed_out(now, exposure, images.borrow().complete) {
                end_run(
                    &mut assembler,
                    &mut membership,
                    &images,
                    &mut before,
                    &ended,
                )?;
            }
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
    ended: &impl Fn(&Arc<Run>, StreamStats),
) -> io::Result<()> {
    if membership.run().is_none() {
        return Ok(());
    }
    assembler.end_acquisition(&mut |f| images.borrow_mut().process(f))?;
    let mut images = images.borrow_mut();
    // The assembler waited for its own events, which come after ours
    images.collect()?;
    debug_assert!(images.pending.is_empty());
    images.complete = false;

    let run = images.run.take().expect("in a run");
    let now = *assembler.stats();
    let stats = StreamStats {
        bad_packets: now.bad_packets - before.bad_packets,
        late_packets: now.late_packets - before.late_packets,
        duplicate_packets: now.duplicate_packets - before.duplicate_packets,
        ..images.stats
    };
    *before = now;
    images
        .output
        .send(Output::EndRun(run.clone()))
        .map_err(|_| io::Error::other("the output thread has stopped"))?;
    membership.leave(Instant::now());
    ended(&run, stats);
    Ok(())
}
