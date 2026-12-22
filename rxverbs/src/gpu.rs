//! Frame assembly when the pixels are in GPU memory.
//!
//! The CPU decides from the headers where each frame is ([`FrameTracker`]), and
//! the GPU does any copying. A frame whose packets landed in order is used where
//! it is. Anything else (packets missing, reordered or duplicated, or a frame
//! that crosses the end of the ring) is first gathered into a scratch buffer in
//! GPU memory, with missing packets as zeroes.
//!
//! GPU work is asynchronous, so a frame's slots stay in use until the GPU has
//! finished everything the sink launched for that frame. The one scratch buffer
//! needs no such care: everything runs on one CUDA stream, in order, so the next
//! gather cannot start until the last frame gathered has been used.

use std::collections::VecDeque;
use std::io;
use std::sync::Arc;

use cudarc::driver::{
    CudaEvent, CudaFunction, CudaSlice, CudaStream, DevicePtr, DeviceRepr, LaunchConfig,
    PushKernelArg,
};
use cudarc::nvrtc::Ptx;
use rxring::header::{FRAME_BYTES, PACKETS_PER_FRAME, PAYLOAD_BYTES};
use rxring::{AssemblerStats, FrameTracker, PacketRing, SlsDetectorHeader, TrackedFrame};

use crate::cuda::{EventPool, err};

const GATHER_PTX: &str = include_str!(concat!(env!("OUT_DIR"), "/gather.ptx"));

/// A receive ring whose payloads the GPU can read
pub trait DeviceRing: PacketRing {
    fn slots(&self) -> usize;
    /// Device address of the first payload slot. The others follow it, every
    /// PAYLOAD_BYTES.
    fn payload_base(&self) -> u64;
}

/// Kernel argument: the ring slot of each packet, or MISSING
#[repr(C)]
struct SlotTable([u32; PACKETS_PER_FRAME]);
// SAFETY: plain data, laid out like the struct in gather.cu
unsafe impl DeviceRepr for SlotTable {}
const MISSING: u32 = u32::MAX;

/// A frame for the sink to launch GPU work on
pub struct GpuFrame<'a> {
    /// Header of the first packet to arrive (only `packet_number` is particular
    /// to that packet)
    pub header: &'a SlsDetectorHeader,
    /// Bit p set if packet p arrived
    pub packet_mask: u64,
    /// True if the data is where the NIC put it, with no copy having been made
    pub in_place: bool,
    /// Device address of the FRAME_BYTES of pixels. Missing packets are zeroes.
    ///
    /// Only for work launched on `stream` before the sink returns: the memory is
    /// reused once the stream gets past that point.
    pub data: u64,
    /// Any gathering is queued on this stream, so work using `data` must be too
    pub stream: &'a Arc<CudaStream>,
}

/// A frame the GPU may still be reading
struct InFlight {
    done: CudaEvent,
    frame: TrackedFrame,
}

/// Assembles frames from one ring, on one CUDA stream.
///
/// Report every packet with [`on_completion`](Self::on_completion), and call
/// [`process`](Self::process) often, whether or not packets are arriving: it is
/// what gives slots back to the ring.
pub struct GpuAssembler<R: DeviceRing> {
    tracker: FrameTracker,
    stream: Arc<CudaStream>,
    gather: CudaFunction,
    /// Where frames are gathered: FRAME_BYTES
    scratch: u64,
    _scratch_memory: CudaSlice<u8>,
    in_flight: VecDeque<InFlight>,
    events: EventPool,
    ring: R,
}

impl<R: DeviceRing> GpuAssembler<R> {
    /// Loads a CUDA module, which waits for all GPU work in the process and holds
    /// up other threads' CUDA calls. So create every assembler before receiving
    /// starts on any of them.
    pub fn new(ring: R, stream: Arc<CudaStream>) -> io::Result<Self> {
        assert!(ring.slots() < MISSING as usize);
        if GATHER_PTX.is_empty() {
            return Err(io::Error::other(
                "built without nvcc, so the gather kernel is not available",
            ));
        }
        let gather = stream
            .context()
            .load_module(Ptx::from_src(GATHER_PTX))
            .and_then(|m| m.load_function("gather"))
            .map_err(err)?;
        // SAFETY: gathering a frame writes all of it, before anything reads it
        let scratch_memory = unsafe { stream.alloc::<u8>(FRAME_BYTES) }.map_err(err)?;
        let scratch = scratch_memory.device_ptr(&stream).0;
        Ok(GpuAssembler {
            tracker: FrameTracker::new(),
            events: EventPool::new(&stream),
            stream,
            gather,
            scratch,
            _scratch_memory: scratch_memory,
            in_flight: VecDeque::new(),
            ring,
        })
    }

    pub fn ring(&self) -> &R {
        &self.ring
    }
    pub fn ring_mut(&mut self) -> &mut R {
        &mut self.ring
    }
    pub fn stats(&self) -> &AssemblerStats {
        self.tracker.stats()
    }
    /// Frames the GPU has not finished with
    pub fn in_flight(&self) -> usize {
        self.in_flight.len()
    }

    /// A packet has landed in slot `k`. Must be called in arrival order.
    pub fn on_completion(&mut self, k: u64) {
        self.tracker.packet(k, self.ring.header(k));
    }

    /// The packet in slot `k` is not wanted. Use in place of `on_completion`.
    pub fn discard(&mut self, k: u64) {
        self.tracker.discard(k);
    }

    /// Pass finished frames to `sink`, and give back the slots of frames the GPU
    /// has finished with. Never waits for the GPU.
    ///
    /// Fails if the sink does, or if any earlier GPU work failed.
    pub fn process(
        &mut self,
        sink: &mut impl FnMut(&GpuFrame<'_>) -> io::Result<()>,
    ) -> io::Result<()> {
        self.collect()?;
        while let Some(frame) = self.tracker.pop() {
            self.launch(frame, sink)?;
        }
        self.ring.release(self.tracker.releasable());
        Ok(())
    }

    /// End of an acquisition: pass on everything still pending, wait for the GPU
    /// to finish, and accept any frame number next. See
    /// [`FrameTracker::end_acquisition`] for when this is safe.
    pub fn end_acquisition(
        &mut self,
        sink: &mut impl FnMut(&GpuFrame<'_>) -> io::Result<()>,
    ) -> io::Result<()> {
        self.tracker.end_acquisition();
        self.process(sink)?;
        while !self.in_flight.is_empty() {
            std::hint::spin_loop();
            self.process(sink)?;
        }
        Ok(())
    }

    /// The ring position of a frame that can be used without copying
    fn in_place_slot(&self, frame: &TrackedFrame) -> Option<u64> {
        let slots = self.ring.slots() as u64;
        frame
            .in_order
            .map(|k| k % slots)
            .filter(|s| s + PACKETS_PER_FRAME as u64 <= slots)
    }

    fn launch(
        &mut self,
        frame: TrackedFrame,
        sink: &mut impl FnMut(&GpuFrame<'_>) -> io::Result<()>,
    ) -> io::Result<()> {
        let in_place = self.in_place_slot(&frame);
        let (data, bytes_copied) = match in_place {
            Some(slot) => (self.ring.payload_base() + slot * PAYLOAD_BYTES as u64, 0),
            None => {
                self.launch_gather(&frame)?;
                let bytes = frame.packets_received() as u64 * PAYLOAD_BYTES as u64;
                (self.scratch, bytes)
            }
        };
        self.tracker
            .count_placement(&frame, in_place.is_some(), bytes_copied);

        let result = sink(&GpuFrame {
            header: &frame.header,
            packet_mask: frame.packet_mask,
            in_place: in_place.is_some(),
            data,
            stream: &self.stream,
        });
        // Even if the sink failed, it may have launched something first
        let done = self.events.record()?;
        self.in_flight.push_back(InFlight { done, frame });
        result
    }

    fn launch_gather(&self, frame: &TrackedFrame) -> io::Result<()> {
        let slots = self.ring.slots() as u64;
        let table = SlotTable(std::array::from_fn(|p| {
            frame.slot(p).map_or(MISSING, |k| (k % slots) as u32)
        }));
        let ring = self.ring.payload_base();
        let mut b = self.stream.launch_builder(&self.gather);
        b.arg(&ring).arg(&table).arg(&self.scratch);
        // SAFETY: the arguments match the kernel's. It writes FRAME_BYTES of
        // scratch, and reads slots that stay in use until it has finished.
        unsafe {
            b.launch(LaunchConfig {
                grid_dim: (PACKETS_PER_FRAME as u32, 1, 1),
                block_dim: ((PAYLOAD_BYTES / size_of::<u64>()) as u32, 1, 1),
                shared_mem_bytes: 0,
            })
        }
        .map_err(err)?;
        Ok(())
    }

    /// Take back what the GPU has finished with
    fn collect(&mut self) -> io::Result<()> {
        // One stream, so frames finish in the order they were launched
        while let Some(oldest) = self.in_flight.front() {
            if !oldest.done.try_is_complete().map_err(err)? {
                break;
            }
            let finished = self.in_flight.pop_front().expect("just seen");
            self.events.give_back(finished.done);
            self.tracker.release(finished.frame);
        }
        Ok(())
    }
}

impl<R: DeviceRing> Drop for GpuAssembler<R> {
    /// The ring's memory must not go away while the GPU is reading it
    fn drop(&mut self) {
        if let Err(e) = self.stream.synchronize() {
            eprintln!("warning: GPU work on received frames failed: {e}");
        }
    }
}
