//! Works out, from packet headers alone, which slots each frame landed in.
//!
//! This is the bookkeeping half of frame assembly. It never touches pixels, so
//! it does not matter where they are: [`crate::Assembler`] uses it for payloads
//! in host memory, and `rxverbs::GpuAssembler` for payloads in GPU memory.
//!
//! Frames come out in ascending frame-number order, each as a [`TrackedFrame`]
//! listing its slots. Those slots stay in use until the frame is given back with
//! [`FrameTracker::release`]; [`FrameTracker::releasable`] says how much of the
//! ring may be reposted.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::header::{PACKETS_PER_FRAME, SlsDetectorHeader};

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
    header: SlsDetectorHeader,
    first_slot: u64,
    /// Slot where packet 0 would be if the frame is laid out in order
    base_slot: i64,
    mask: u64,
    count: u32,
    clean: bool,
    slot_of: Box<[u64; PACKETS_PER_FRAME]>,
}

impl FrameState {
    fn new(k: u64, header: &SlsDetectorHeader) -> Self {
        FrameState {
            header: *header,
            first_slot: k,
            base_slot: k as i64 - header.packet_number as i64,
            mask: 0,
            count: 0,
            clean: true,
            slot_of: Box::new([0; PACKETS_PER_FRAME]),
        }
    }
}

/// Unique per tracker, so a frame can't be returned to the wrong one
static NEXT_TRACKER_ID: AtomicU64 = AtomicU64::new(1);

/// A frame that is finished with, and where its packets are.
///
/// Give it back with [`FrameTracker::release`] once its slots are no longer
/// being read. If it is dropped instead, the ring will fill up and stop.
#[must_use = "its slots stay in use until FrameTracker::release"]
pub struct TrackedFrame {
    /// Header of the first packet of this frame to arrive. Only its
    /// `packet_number` is particular to that packet.
    pub header: SlsDetectorHeader,
    /// Bit p set if packet p arrived
    pub packet_mask: u64,
    /// If all the packets arrived, in order, in consecutive slots: the first
    /// slot. (They may still cross the end of the ring.)
    pub in_order: Option<u64>,
    slot_of: Box<[u64; PACKETS_PER_FRAME]>,
    first_slot: u64,
    tracker_id: u64,
}

impl TrackedFrame {
    pub fn frame_number(&self) -> u64 {
        self.header.frame_number
    }
    pub fn packets_received(&self) -> u32 {
        self.packet_mask.count_ones()
    }
    pub fn is_complete(&self) -> bool {
        self.packet_mask == u64::MAX
    }
    /// The absolute index of the slot holding packet `p`, if it arrived
    pub fn slot(&self, p: usize) -> Option<u64> {
        (self.packet_mask & (1 << p) != 0).then(|| self.slot_of[p])
    }
}

pub struct FrameTracker {
    id: u64,
    stats: AssemblerStats,
    active: BTreeMap<u64, FrameState>,
    next_expected: Option<u64>,
    newest: u64,
    processed: u64,
    /// Finished frames nobody has asked for yet
    ready: VecDeque<TrackedFrame>,
    /// First slot of every frame that is ready or has been handed out
    in_use: BTreeSet<u64>,
}

impl Default for FrameTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameTracker {
    pub fn new() -> Self {
        FrameTracker {
            id: NEXT_TRACKER_ID.fetch_add(1, Ordering::Relaxed),
            stats: AssemblerStats::default(),
            active: BTreeMap::new(),
            next_expected: None,
            newest: 0,
            processed: 0,
            ready: VecDeque::new(),
            in_use: BTreeSet::new(),
        }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub fn stats(&self) -> &AssemblerStats {
        &self.stats
    }

    /// A packet with this header has landed in slot `k`. Must be called for
    /// every slot, in arrival order.
    pub fn packet(&mut self, k: u64, header: &SlsDetectorHeader) {
        self.processed = k + 1;
        self.stats.packets_seen += 1;
        if !header.is_valid() {
            self.stats.bad_packets += 1;
            return;
        }
        let frame = header.frame_number;
        let p = header.packet_number;

        let next_expected = *self.next_expected.get_or_insert_with(|| {
            self.newest = frame;
            frame
        });
        if frame < next_expected {
            self.stats.late_packets += 1;
            return;
        }
        self.newest = self.newest.max(frame);

        let st = self
            .active
            .entry(frame)
            .or_insert_with(|| FrameState::new(k, header));
        let bit = 1u64 << p;
        if st.mask & bit != 0 {
            // Keep the first copy. The extra packet used up a slot, so the
            // frame is no longer laid out contiguously.
            self.stats.duplicate_packets += 1;
            st.clean = false;
            return;
        }
        if k as i64 != st.base_slot + p as i64 {
            st.clean = false;
        }
        st.mask |= bit;
        st.slot_of[p as usize] = k;
        st.count += 1;

        self.advance(false);
    }

    /// The packet in slot `k` is not wanted: count it as late, and leave it out of
    /// any frame. Use in place of [`packet`](Self::packet).
    pub fn discard(&mut self, k: u64) {
        self.processed = k + 1;
        self.stats.packets_seen += 1;
        self.stats.late_packets += 1;
    }

    /// Finish every frame still waiting for packets
    pub fn flush(&mut self) {
        self.advance(true);
    }

    /// End of an acquisition: [`flush`](Self::flush), then accept whatever frame
    /// number comes next, even if the detector has started counting again.
    ///
    /// Call this only once packets have stopped arriving, or every packet of the
    /// acquisition has arrived. A straggler would be taken for the start of the
    /// next acquisition.
    pub fn end_acquisition(&mut self) {
        self.flush();
        self.next_expected = None;
    }

    /// Take the next finished frame
    pub fn pop(&mut self) -> Option<TrackedFrame> {
        self.ready.pop_front()
    }

    /// The slots of `frame` are no longer being read
    ///
    /// # Panics
    /// If `frame` came from a different tracker.
    pub fn release(&mut self, frame: TrackedFrame) {
        assert_eq!(frame.tracker_id, self.id, "frame from another tracker");
        self.in_use.remove(&frame.first_slot);
    }

    /// Every slot with an absolute index below this may be reposted
    pub fn releasable(&self) -> u64 {
        // A frame's first slot is its oldest, because slots are used in order
        let active = self.active.values().map(|s| s.first_slot).min();
        let in_use = self.in_use.first().copied();
        [active, in_use]
            .into_iter()
            .flatten()
            .fold(self.processed, u64::min)
    }

    /// Count how a frame reached its consumer: used where it landed, or after
    /// copying `bytes_copied`. Called by whatever does the copying.
    pub fn count_placement(&mut self, frame: &TrackedFrame, in_place: bool, bytes_copied: u64) {
        if frame.is_complete() {
            if in_place {
                self.stats.frames_in_place += 1;
            } else {
                self.stats.frames_repaired += 1;
            }
        }
        self.stats.bytes_copied += bytes_copied;
    }

    fn advance(&mut self, force: bool) {
        while let Some((&frame, st)) = self.active.first_key_value() {
            let want = self.next_expected.expect("set by the first packet");
            if frame == want {
                let complete = st.count as usize == PACKETS_PER_FRAME;
                let expired = force || self.newest.saturating_sub(want) >= LOOKBACK;
                if !complete && !expired {
                    break;
                }
                let (_, st) = self.active.pop_first().unwrap();
                self.finish(st);
            } else {
                // Nothing has arrived for `want`, or perhaps for many frames
                // after it. Give up on those old enough, and wait in case the
                // rest are merely late.
                let give_up_before = if force {
                    frame
                } else {
                    frame.min(self.newest.saturating_sub(LOOKBACK - 1))
                };
                if give_up_before <= want {
                    break;
                }
                self.stats.frames_lost += give_up_before - want;
                self.next_expected = Some(give_up_before);
            }
        }
    }

    fn finish(&mut self, st: FrameState) {
        let complete = st.count as usize == PACKETS_PER_FRAME;
        if !complete {
            self.stats.frames_incomplete += 1;
            self.stats.packets_dropped += (PACKETS_PER_FRAME as u32 - st.count) as u64;
        }
        self.next_expected = Some(st.header.frame_number + 1);
        self.in_use.insert(st.first_slot);
        self.ready.push_back(TrackedFrame {
            header: st.header,
            packet_mask: st.mask,
            in_order: (complete && st.clean).then_some(st.first_slot),
            slot_of: st.slot_of,
            first_slot: st.first_slot,
            tracker_id: self.id,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pattern::make_header;

    /// Send whole, in-order frames starting at slot `k`; returns the next slot
    fn send(t: &mut FrameTracker, mut k: u64, frames: impl Iterator<Item = u64>) -> u64 {
        for f in frames {
            for p in 0..PACKETS_PER_FRAME as u32 {
                t.packet(k, &make_header(f, p));
                k += 1;
            }
        }
        k
    }

    fn take_all(t: &mut FrameTracker) -> Vec<u64> {
        let mut out = Vec::new();
        while let Some(f) = t.pop() {
            out.push(f.frame_number());
            t.release(f);
        }
        out
    }

    #[test]
    fn slots_stay_in_use_until_released_in_any_order() {
        let mut t = FrameTracker::new();
        send(&mut t, 0, 10..13);
        // Not even asked for yet, but still in use
        assert_eq!(t.releasable(), 0);
        let (a, b, c) = (t.pop().unwrap(), t.pop().unwrap(), t.pop().unwrap());
        assert_eq!(b.in_order, Some(64));
        assert_eq!(b.slot(5), Some(69));
        t.release(b);
        assert_eq!(t.releasable(), 0);
        t.release(a);
        assert_eq!(t.releasable(), 128);
        t.release(c);
        assert_eq!(t.releasable(), 192);
    }

    #[test]
    fn carries_the_header_through() {
        let mut t = FrameTracker::new();
        for p in 0..PACKETS_PER_FRAME as u32 {
            let mut h = make_header(7, p);
            h.daq_info = 1 << 12;
            h.row = 3;
            t.packet(p as u64, &h);
        }
        let f = t.pop().unwrap();
        assert_eq!((f.header.daq_info, f.header.row), (1 << 12, 3));
        t.release(f);
    }

    #[test]
    fn a_discarded_packet_joins_no_frame_and_frees_its_slot() {
        let mut t = FrameTracker::new();
        t.discard(0);
        assert_eq!(t.releasable(), 1);
        for p in 0..PACKETS_PER_FRAME as u32 {
            t.packet(1 + p as u64, &make_header(7, p));
        }
        let frame = t.pop().unwrap();
        assert_eq!((frame.frame_number(), frame.in_order), (7, Some(1)));
        assert_eq!(t.stats().late_packets, 1);
        t.release(frame);
        assert_eq!(t.releasable(), 1 + PACKETS_PER_FRAME as u64);
    }

    #[test]
    fn frame_counter_may_restart_between_acquisitions() {
        let mut t = FrameTracker::new();
        let k = send(&mut t, 0, 500..505);
        t.end_acquisition();
        assert_eq!(take_all(&mut t), [500, 501, 502, 503, 504]);
        let k = send(&mut t, k, 1..4);
        t.end_acquisition();
        assert_eq!(take_all(&mut t), [1, 2, 3]);
        assert_eq!(t.stats().late_packets, 0);
        assert_eq!(t.stats().frames_lost, 0);
        assert_eq!(t.releasable(), k);
    }

    #[test]
    fn ending_delivers_an_incomplete_last_frame() {
        let mut t = FrameTracker::new();
        t.packet(0, &make_header(9, 0));
        assert!(t.pop().is_none());
        t.end_acquisition();
        let f = t.pop().unwrap();
        assert_eq!((f.packet_mask, f.in_order), (1, None));
        assert_eq!((f.slot(0), f.slot(1)), (Some(0), None));
        t.release(f);
    }

    #[test]
    fn a_huge_jump_is_counted_not_walked() {
        let mut t = FrameTracker::new();
        let k = send(&mut t, 0, 10..11);
        let far = 1u64 << 60;
        let k = send(&mut t, k, far..far + 3);
        t.flush();
        assert_eq!(take_all(&mut t), [10, far, far + 1, far + 2]);
        assert_eq!(t.stats().frames_lost, far - 11);
        assert_eq!(t.releasable(), k);
    }
}
