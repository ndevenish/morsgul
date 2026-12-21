//! Deterministic streams of packet arrivals, optionally with loss and
//! reordering, plus the ground truth a correct receiver must report.
//!
//! Identical to `rxproto/src/scenario.cpp` for the same configuration, so the
//! C++ `tx_probe` and this crate's model agree on what was sent.

use std::collections::BTreeMap;

use crate::header::PACKETS_PER_FRAME;
use crate::pattern::Rng;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Fault {
    #[default]
    None,
    /// Header has the wrong version; a receiver must reject the packet
    BadVersion,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Arrival {
    pub frame: u64,
    pub packet: u32,
    pub fault: Fault,
}

#[derive(Debug, Clone)]
pub struct ScenarioConfig {
    pub first_frame: u64,
    pub frames: usize,
    pub seed: u64,
    /// Chance that any given packet is lost
    pub drop_prob: f64,
    /// Chance that a packet swaps places with the one after it
    pub swap_prob: f64,
}

impl Default for ScenarioConfig {
    fn default() -> Self {
        ScenarioConfig {
            first_frame: 1000,
            frames: 100,
            seed: 1,
            drop_prob: 0.0,
            swap_prob: 0.0,
        }
    }
}

/// Packets for `frames` consecutive frames, in order, with no faults
pub fn perfect_stream(first_frame: u64, frames: usize) -> Vec<Arrival> {
    (0..frames as u64)
        .flat_map(|f| {
            (0..PACKETS_PER_FRAME as u32).map(move |p| Arrival {
                frame: first_frame + f,
                packet: p,
                fault: Fault::None,
            })
        })
        .collect()
}

/// A stream with loss and reordering applied according to `cfg`
pub fn generate(cfg: &ScenarioConfig) -> Vec<Arrival> {
    let mut rng = Rng::new(cfg.seed);
    let mut kept: Vec<Arrival> = perfect_stream(cfg.first_frame, cfg.frames)
        .into_iter()
        .filter(|_| rng.uniform() >= cfg.drop_prob)
        .collect();
    // Adjacent swaps only: a packet is never displaced by more than one place
    let mut i = 0;
    while i + 1 < kept.len() {
        if rng.uniform() < cfg.swap_prob {
            kept.swap(i, i + 1);
            i += 1;
        }
        i += 1;
    }
    kept
}

/// Ground truth: for each frame, a bitmask of the packets that arrive and are
/// valid (faulty packets are excluded).
pub fn expected_masks(arrivals: &[Arrival]) -> BTreeMap<u64, u64> {
    let mut masks = BTreeMap::new();
    for a in arrivals.iter().filter(|a| a.fault == Fault::None) {
        *masks.entry(a.frame).or_insert(0) |= 1u64 << a.packet;
    }
    masks
}
