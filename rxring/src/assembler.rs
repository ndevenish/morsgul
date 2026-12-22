//! Frame assembly on top of pre-posted receive slots.
//!
//! Packets land in posted slots in arrival order, wherever they belong. A frame
//! is *in place* when its 64 packets landed in 64 consecutive slots, in packet
//! order: the frame then already exists as a contiguous 512 KiB buffer and no
//! byte needs to be copied. The frame need not start at a fixed place in the
//! ring, so a lost packet only affects its own frame.
//!
//! Anything else (missing, reordered or duplicated packets, or a run that
//! crosses the end of a non-mirrored ring) is repaired by copying the packets
//! that did arrive into a scratch frame, with missing packets left as zeroes.
//!
//! Frames are delivered in ascending frame-number order.
//!
//! # Frame lifetimes
//!
//! A delivered [`Frame`] borrows the ring, so the compiler stops it from being
//! used once the sink returns and its slots may be reposted. A consumer that
//! needs the data for longer (e.g. an asynchronous GPU copy) calls
//! [`Frame::hold`]. The slots of a held in-place frame are not reposted, and a
//! held repaired frame keeps its scratch buffer, until the [`HeldFrame`] is
//! handed back with [`Assembler::release_held`].
//!
//! This is the main behavioural difference from the C++ `rxproto::Assembler`,
//! which reposts a frame's slots as soon as its callback returns.

use crate::header::{FRAME_BYTES, PACKETS_PER_FRAME, PAYLOAD_BYTES};
use crate::landing::SlotSource;
use crate::tracker::{FrameTracker, TrackedFrame};

pub use crate::tracker::{AssemblerStats, LOOKBACK};

enum FrameData<'a> {
    /// In place. The frame is taken by [`Frame::hold`].
    Ring(&'a [u8], Option<TrackedFrame>),
    /// Copied into a scratch buffer. None once [`Frame::hold`] has taken it.
    Scratch(Option<Box<[u8]>>),
}

/// A frame handed to the sink. Valid only inside the sink call, unless held.
pub struct Frame<'a> {
    pub frame_number: u64,
    /// Bit p set if packet p arrived
    pub packet_mask: u64,
    pub packets_received: u32,
    /// True if the data is in the landing ring, with no copy having been made
    pub in_place: bool,
    data: FrameData<'a>,
    held: bool,
    assembler_id: u64,
}

impl Frame<'_> {
    /// The FRAME_BYTES of pixel data. Missing packets read as zeroes.
    ///
    /// # Panics
    /// If the frame has been held; use [`Assembler::held_data`] then.
    pub fn data(&self) -> &[u8] {
        match &self.data {
            FrameData::Ring(d, _) => d,
            FrameData::Scratch(Some(b)) => b,
            FrameData::Scratch(None) => panic!("frame data has moved into a HeldFrame"),
        }
    }

    /// Keep this frame's data valid beyond the sink call, until the returned
    /// [`HeldFrame`] is passed to [`Assembler::release_held`].
    ///
    /// While any in-place frame is held, the ring cannot reuse its slots or any
    /// later ones, so hold frames briefly: a ring that fills up drops packets.
    ///
    /// # Panics
    /// If the frame has already been held.
    pub fn hold(&mut self) -> HeldFrame {
        assert!(!self.held, "frame already held");
        self.held = true;
        let storage = match &mut self.data {
            FrameData::Ring(d, frame) => HeldStorage::Ring {
                frame: frame.take().expect("not held before"),
                ptr: d.as_ptr(),
            },
            FrameData::Scratch(b) => HeldStorage::Scratch(b.take().expect("scratch present")),
        };
        HeldFrame {
            frame_number: self.frame_number,
            packet_mask: self.packet_mask,
            in_place: self.in_place,
            storage,
            assembler_id: self.assembler_id,
            released: false,
        }
    }
}

enum HeldStorage {
    Ring { frame: TrackedFrame, ptr: *const u8 },
    Scratch(Box<[u8]>),
}

/// A frame whose data stays valid until returned via
/// [`Assembler::release_held`]. Dropping it without doing so panics, because
/// it would hold ring slots forever.
#[must_use = "a HeldFrame must be returned with Assembler::release_held"]
pub struct HeldFrame {
    pub frame_number: u64,
    pub packet_mask: u64,
    pub in_place: bool,
    storage: HeldStorage,
    assembler_id: u64,
    released: bool,
}

impl HeldFrame {
    /// Raw pointer to FRAME_BYTES of frame data, e.g. for an asynchronous
    /// device copy. Valid until this frame is released.
    pub fn as_ptr(&self) -> *const u8 {
        match &self.storage {
            HeldStorage::Ring { ptr, .. } => *ptr,
            HeldStorage::Scratch(b) => b.as_ptr(),
        }
    }
}

impl Drop for HeldFrame {
    fn drop(&mut self) {
        if !self.released && !std::thread::panicking() {
            panic!(
                "HeldFrame {} dropped without Assembler::release_held",
                self.frame_number
            );
        }
    }
}

pub struct Assembler<S: SlotSource> {
    ring: S,
    tracker: FrameTracker,
    scratch_pool: Vec<Box<[u8]>>,
}

impl<S: SlotSource> Assembler<S> {
    pub fn new(ring: S) -> Self {
        Assembler {
            ring,
            tracker: FrameTracker::new(),
            scratch_pool: Vec::new(),
        }
    }

    pub fn ring(&self) -> &S {
        &self.ring
    }
    /// Access to the ring, e.g. for the software model to land packets
    pub fn ring_mut(&mut self) -> &mut S {
        &mut self.ring
    }
    pub fn stats(&self) -> &AssemblerStats {
        self.tracker.stats()
    }

    /// A packet has landed in slot `k`. Must be called in arrival order.
    /// Completed frames are passed to `sink`.
    pub fn on_completion(&mut self, k: u64, sink: &mut impl FnMut(&mut Frame<'_>)) {
        self.tracker.packet(k, self.ring.header(k));
        self.deliver_ready(sink);
    }

    /// Deliver everything still pending
    pub fn flush(&mut self, sink: &mut impl FnMut(&mut Frame<'_>)) {
        self.tracker.flush();
        self.deliver_ready(sink);
    }

    /// Deliver everything still pending, and accept any frame number next. See
    /// [`FrameTracker::end_acquisition`] for when this is safe.
    pub fn end_acquisition(&mut self, sink: &mut impl FnMut(&mut Frame<'_>)) {
        self.tracker.end_acquisition();
        self.deliver_ready(sink);
    }

    /// Return a held frame, allowing its slots or scratch buffer to be reused
    ///
    /// # Panics
    /// If `held` came from a different assembler.
    pub fn release_held(&mut self, mut held: HeldFrame) {
        assert_eq!(
            held.assembler_id,
            self.tracker.id(),
            "HeldFrame from another assembler"
        );
        held.released = true;
        match std::mem::replace(&mut held.storage, HeldStorage::Scratch(Box::new([]))) {
            HeldStorage::Ring { frame, .. } => self.tracker.release(frame),
            HeldStorage::Scratch(b) => self.scratch_pool.push(b),
        }
        self.ring.release(self.tracker.releasable());
    }

    /// The data of a held frame, borrowed from this assembler
    ///
    /// # Panics
    /// If `held` came from a different assembler.
    pub fn held_data<'a>(&'a self, held: &'a HeldFrame) -> &'a [u8] {
        assert_eq!(
            held.assembler_id,
            self.tracker.id(),
            "HeldFrame from another assembler"
        );
        match &held.storage {
            // SAFETY: `held` owns the TrackedFrame for the slots behind `ptr`,
            // so the ring has not been allowed to reuse them, and the ring lives
            // as long as the `&self` borrow.
            HeldStorage::Ring { ptr, .. } => unsafe {
                std::slice::from_raw_parts(*ptr, FRAME_BYTES)
            },
            HeldStorage::Scratch(b) => b,
        }
    }

    fn deliver_ready(&mut self, sink: &mut impl FnMut(&mut Frame<'_>)) {
        while let Some(frame) = self.tracker.pop() {
            self.deliver(frame, sink);
        }
        self.ring.release(self.tracker.releasable());
    }

    fn deliver(&mut self, tracked: TrackedFrame, sink: &mut impl FnMut(&mut Frame<'_>)) {
        let in_ring = tracked
            .in_order
            .and_then(|first| self.ring.contiguous(first, PACKETS_PER_FRAME));
        let in_place = in_ring.is_some();
        let bytes_copied = if in_place {
            0
        } else {
            tracked.packets_received() as u64 * PAYLOAD_BYTES as u64
        };
        self.tracker
            .count_placement(&tracked, in_place, bytes_copied);

        let mut f = Frame {
            frame_number: tracked.frame_number(),
            packet_mask: tracked.packet_mask,
            packets_received: tracked.packets_received(),
            in_place,
            held: false,
            assembler_id: self.tracker.id(),
            data: match in_ring {
                Some(data) => FrameData::Ring(data, Some(tracked)),
                None => {
                    let mut buf = self
                        .scratch_pool
                        .pop()
                        .unwrap_or_else(|| vec![0u8; FRAME_BYTES].into_boxed_slice());
                    for (p, out) in buf
                        .as_chunks_mut::<PAYLOAD_BYTES>()
                        .0
                        .iter_mut()
                        .enumerate()
                    {
                        match tracked.slot(p) {
                            Some(k) => out.copy_from_slice(self.ring.payload(k)),
                            None => out.fill(0),
                        }
                    }
                    // Copied out, so its slots are free already
                    self.tracker.release(tracked);
                    FrameData::Scratch(Some(buf))
                }
            },
        };
        sink(&mut f);
        // Unless the sink held the frame, we are finished with it
        match f.data {
            FrameData::Ring(_, Some(tracked)) => self.tracker.release(tracked),
            FrameData::Scratch(Some(buf)) => self.scratch_pool.push(buf),
            _ => {}
        }
    }
}
