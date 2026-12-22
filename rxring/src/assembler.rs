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

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::header::{FRAME_BYTES, PACKETS_PER_FRAME, PAYLOAD_BYTES};
use crate::landing::SlotSource;

/// How many frames beyond an incomplete frame must start before it is given
/// up on and delivered incomplete.
pub const LOOKBACK: u64 = 2;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AssemblerStats {
    pub packets_seen: u64,
    pub bad_packets: u64,
    pub late_packets: u64,
    pub duplicate_packets: u64,
    /// Delivered complete frames, with no copy
    pub frames_in_place: u64,
    /// Delivered complete frames that needed a copy
    pub frames_repaired: u64,
    /// Delivered frames with at least one packet missing
    pub frames_incomplete: u64,
    /// Frame numbers for which not a single packet arrived
    pub frames_lost: u64,
    /// Packets missing from delivered frames
    pub packets_dropped: u64,
    pub bytes_copied: u64,
}

#[derive(Clone)]
struct FrameState {
    first_slot: u64,
    /// Slot where packet 0 would be if the frame is laid out in order
    base_slot: i64,
    mask: u64,
    count: u32,
    clean: bool,
    slot_of: [u64; PACKETS_PER_FRAME],
}

impl FrameState {
    fn new(k: u64, p: u32) -> Self {
        FrameState {
            first_slot: k,
            base_slot: k as i64 - p as i64,
            mask: 0,
            count: 0,
            clean: true,
            slot_of: [0; PACKETS_PER_FRAME],
        }
    }
}

/// Unique per assembler, so a HeldFrame can't be returned to the wrong one
static NEXT_ASSEMBLER_ID: AtomicU64 = AtomicU64::new(1);

/// In-place frames currently held, by the first slot they occupy
#[derive(Default)]
struct Holds(BTreeMap<u64, u32>);

impl Holds {
    fn add(&mut self, slot: u64) {
        *self.0.entry(slot).or_insert(0) += 1;
    }
    fn remove(&mut self, slot: u64) {
        let n = self
            .0
            .get_mut(&slot)
            .expect("releasing a slot that is not held");
        *n -= 1;
        if *n == 0 {
            self.0.remove(&slot);
        }
    }
    fn oldest(&self) -> Option<u64> {
        self.0.keys().next().copied()
    }
}

enum FrameData<'a> {
    /// In place: (data, first slot)
    Ring(&'a [u8], u64),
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
    holds: &'a mut Holds,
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
            FrameData::Ring(d, slot) => {
                self.holds.add(*slot);
                HeldStorage::Ring {
                    first_slot: *slot,
                    ptr: d.as_ptr(),
                }
            }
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
    Ring { first_slot: u64, ptr: *const u8 },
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
    id: u64,
    stats: AssemblerStats,
    active: BTreeMap<u64, FrameState>,
    next_expected: Option<u64>,
    newest: u64,
    processed: u64,
    holds: Holds,
    scratch_pool: Vec<Box<[u8]>>,
}

impl<S: SlotSource> Assembler<S> {
    pub fn new(ring: S) -> Self {
        Assembler {
            ring,
            id: NEXT_ASSEMBLER_ID.fetch_add(1, Ordering::Relaxed),
            stats: AssemblerStats::default(),
            active: BTreeMap::new(),
            next_expected: None,
            newest: 0,
            processed: 0,
            holds: Holds::default(),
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
        &self.stats
    }

    /// A packet has landed in slot `k`. Must be called in arrival order.
    /// Completed frames are passed to `sink`.
    pub fn on_completion(&mut self, k: u64, sink: &mut impl FnMut(&mut Frame<'_>)) {
        self.processed = k + 1;
        self.stats.packets_seen += 1;
        let h = *self.ring.header(k);

        if !h.is_valid() {
            self.stats.bad_packets += 1;
            self.release_slots();
            return;
        }
        let frame = h.frame_number;
        let p = h.packet_number;

        let next_expected = *self.next_expected.get_or_insert_with(|| {
            self.newest = frame;
            frame
        });
        if frame < next_expected {
            self.stats.late_packets += 1;
            self.release_slots();
            return;
        }
        self.newest = self.newest.max(frame);

        let st = self
            .active
            .entry(frame)
            .or_insert_with(|| FrameState::new(k, p));
        let bit = 1u64 << p;
        if st.mask & bit != 0 {
            // Keep the first copy. The extra packet used up a slot, so the
            // frame is no longer laid out contiguously.
            self.stats.duplicate_packets += 1;
            st.clean = false;
            self.release_slots();
            return;
        }
        if k as i64 != st.base_slot + p as i64 {
            st.clean = false;
        }
        st.mask |= bit;
        st.slot_of[p as usize] = k;
        st.count += 1;

        self.drain(false, sink);
        self.release_slots();
    }

    /// End of acquisition: deliver everything still pending
    pub fn flush(&mut self, sink: &mut impl FnMut(&mut Frame<'_>)) {
        self.drain(true, sink);
        self.release_slots();
    }

    /// Return a held frame, allowing its slots or scratch buffer to be reused
    ///
    /// # Panics
    /// If `held` came from a different assembler.
    pub fn release_held(&mut self, mut held: HeldFrame) {
        assert_eq!(
            held.assembler_id, self.id,
            "HeldFrame from another assembler"
        );
        held.released = true;
        match std::mem::replace(&mut held.storage, HeldStorage::Scratch(Box::new([]))) {
            HeldStorage::Ring { first_slot, .. } => self.holds.remove(first_slot),
            HeldStorage::Scratch(b) => self.scratch_pool.push(b),
        }
        self.release_slots();
    }

    /// The data of a held frame, borrowed from this assembler
    ///
    /// # Panics
    /// If `held` came from a different assembler.
    pub fn held_data<'a>(&'a self, held: &'a HeldFrame) -> &'a [u8] {
        assert_eq!(
            held.assembler_id, self.id,
            "HeldFrame from another assembler"
        );
        match &held.storage {
            // SAFETY: the slots behind `ptr` are recorded in `self.holds`, so
            // the ring has not been allowed to reuse them, and the ring lives
            // as long as the `&self` borrow.
            HeldStorage::Ring { ptr, .. } => unsafe {
                std::slice::from_raw_parts(*ptr, FRAME_BYTES)
            },
            HeldStorage::Scratch(b) => b,
        }
    }

    fn drain(&mut self, force: bool, sink: &mut impl FnMut(&mut Frame<'_>)) {
        while let Some((&frame, st)) = self.active.first_key_value() {
            let want = self.next_expected.expect("set by the first packet");
            if frame == want {
                let complete = st.count as usize == PACKETS_PER_FRAME;
                let expired = force || self.newest >= want + LOOKBACK;
                if !complete && !expired {
                    break;
                }
                let (_, st) = self.active.pop_first().unwrap();
                self.deliver(want, &st, sink);
            } else {
                // Nothing has arrived for `want`. Wait in case it is merely late.
                if !force && self.newest < want + LOOKBACK {
                    break;
                }
                self.stats.frames_lost += 1;
                self.next_expected = Some(want + 1);
            }
        }
    }

    fn deliver(&mut self, frame: u64, st: &FrameState, sink: &mut impl FnMut(&mut Frame<'_>)) {
        let Self {
            ring,
            id,
            stats,
            holds,
            scratch_pool,
            next_expected,
            ..
        } = self;
        let complete = st.count as usize == PACKETS_PER_FRAME;

        let in_ring = if complete && st.clean && st.base_slot >= 0 {
            let base = st.base_slot as u64;
            ring.contiguous(base, PACKETS_PER_FRAME).map(|d| (d, base))
        } else {
            None
        };
        let in_place = in_ring.is_some();
        let data = match in_ring {
            Some((d, base)) => FrameData::Ring(d, base),
            None => {
                let mut buf = scratch_pool
                    .pop()
                    .unwrap_or_else(|| vec![0u8; FRAME_BYTES].into_boxed_slice());
                buf.fill(0);
                for p in 0..PACKETS_PER_FRAME {
                    if st.mask & (1u64 << p) != 0 {
                        buf[p * PAYLOAD_BYTES..(p + 1) * PAYLOAD_BYTES]
                            .copy_from_slice(ring.payload(st.slot_of[p]));
                        stats.bytes_copied += PAYLOAD_BYTES as u64;
                    }
                }
                FrameData::Scratch(Some(buf))
            }
        };

        if !complete {
            stats.frames_incomplete += 1;
            stats.packets_dropped += (PACKETS_PER_FRAME as u32 - st.count) as u64;
        } else if in_place {
            stats.frames_in_place += 1;
        } else {
            stats.frames_repaired += 1;
        }
        *next_expected = Some(frame + 1);

        let mut f = Frame {
            frame_number: frame,
            packet_mask: st.mask,
            packets_received: st.count,
            in_place,
            data,
            holds,
            held: false,
            assembler_id: *id,
        };
        sink(&mut f);
        if let FrameData::Scratch(Some(buf)) = f.data {
            scratch_pool.push(buf);
        }
    }

    fn release_slots(&mut self) {
        let mut upto = self.processed;
        if let Some(st) = self.active.values().map(|s| s.first_slot).min() {
            upto = upto.min(st);
        }
        if let Some(h) = self.holds.oldest() {
            upto = upto.min(h);
        }
        self.ring.release(upto);
    }
}
