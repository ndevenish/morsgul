//! Is a pedestal run any good?
//!
//! With F images to a loop and L loops, image i has its gain forced if
//! `i % F == F - 1`: to G1 if `i < F * L`, and to G2 after that.

use crate::{GAIN_MODES, PIXELS};

/// A pixel is good in a gain mode if this much of the images counted for it
const ENOUGH_IMAGES: f32 = 0.8;
/// A half module is good if this much of its pixels are, in every gain mode. One
/// dead chip out of four is fine.
const ENOUGH_PIXELS: f32 = 0.5;

/// The gain mode that image `index` should be in
pub fn expected_mode(index: u64, frames: u32, loops: u32) -> u8 {
    let (f, l) = (frames.max(1) as u64, loops as u64);
    match (index % f == f - 1, index < f * l) {
        (false, _) => 0,
        (true, true) => 1,
        (true, false) => 2,
    }
}

/// The gain mode that a packet header says the image was forced to, from bits 12
/// and 13 of `daq_info`. 0 if it was not. None if the bits make no sense.
pub fn forced_mode(daq_info: u32) -> Option<u8> {
    match daq_info >> 12 & 3 {
        0b00 => Some(0),
        0b01 => Some(1),
        0b11 => Some(2),
        _ => None,
    }
}

/// Compares the headers of one stream with the pattern of a pedestal run
#[derive(Debug, Clone, Default)]
pub struct HeaderCheck {
    /// Images for each gain mode, by index in the run
    pub images: [u32; GAIN_MODES],
    /// Images that the header says were forced
    pub forced: u32,
    /// Images whose header does not match, and the first of them
    pub mismatched: u32,
    pub first_mismatch: Option<u64>,
}

impl HeaderCheck {
    pub fn image(&mut self, index: u64, daq_info: u32, frames: u32, loops: u32) {
        let expected = expected_mode(index, frames, loops);
        let header = forced_mode(daq_info);
        self.images[expected as usize] += 1;
        self.forced += (header != Some(0)) as u32;
        if header != Some(expected) {
            self.mismatched += 1;
            self.first_mismatch.get_or_insert(index);
        }
    }
}

/// What one stream made of a pedestal run
#[derive(Debug, Clone)]
pub struct Verdict {
    /// Why the pedestals should not be used
    pub failure: Option<String>,
    /// Things to know about, that do not stop them being used
    pub warnings: Vec<String>,
    /// No header said that the gain was forced, so they could not be checked
    pub no_header_flags: bool,
}

/// Judge one stream. `n` is how many images counted for each pixel, by gain mode.
pub fn judge(headers: &HeaderCheck, n: &[u32]) -> Verdict {
    assert_eq!(n.len(), GAIN_MODES * PIXELS);
    let no_header_flags = headers.forced == 0;
    let mut warnings = Vec::new();
    let mut failure = None;
    if !no_header_flags && headers.mismatched > 0 {
        failure = Some(format!(
            "the headers of {} images do not match the pedestal settings, starting with image {}",
            headers.mismatched,
            headers.first_mismatch.unwrap_or(0)
        ));
    }
    for (mode, n) in n.as_chunks::<PIXELS>().0.iter().enumerate() {
        let images = headers.images[mode];
        if images == 0 {
            failure.get_or_insert(format!("no images for gain {mode}"));
            continue;
        }
        let enough = (images as f32 * ENOUGH_IMAGES).max(1.0);
        let good = n.iter().filter(|n| **n as f32 >= enough).count();
        let good = good as f32 / PIXELS as f32;
        if good < ENOUGH_PIXELS {
            failure.get_or_insert(format!(
                "only {:.0}% of pixels were in gain {mode} when they should have been",
                good * 100.0
            ));
        } else if good < 0.99 {
            warnings.push(format!(
                "{:.1}% of pixels have no good pedestal for gain {mode}",
                (1.0 - good) * 100.0
            ));
        }
    }
    Verdict {
        failure,
        warnings,
        no_header_flags,
    }
}

/// Is a run good enough to use the pedestals of the streams that passed? Not if it
/// went wrong for most of the detector, as then the settings are probably wrong.
pub fn run_is_good(passed: usize, streams: usize) -> bool {
    passed * 2 > streams
}

#[cfg(test)]
mod tests {
    use super::*;

    const FLAGS: [u32; 3] = [0, 0b01 << 12, 0b11 << 12];

    /// Headers and pixel counts from a detector doing (f, l), if we expect (ef, el).
    /// `lost` images never arrive.
    fn run(f: u32, l: u32, ef: u32, el: u32, flags: bool, lost: &[u64]) -> Verdict {
        let mut check = HeaderCheck::default();
        let mut counted = [0u32; 3];
        for i in (0..2 * (f * l) as u64).filter(|i| !lost.contains(i)) {
            let mode = expected_mode(i, f, l);
            let info = if flags { FLAGS[mode as usize] } else { 0 };
            check.image(i, info, ef, el);
            counted[mode as usize] += (mode == expected_mode(i, ef, el)) as u32;
        }
        let n: Vec<u32> = counted.iter().flat_map(|c| vec![*c; PIXELS]).collect();
        judge(&check, &n)
    }

    #[test]
    fn a_good_run_passes_with_or_without_flags() {
        let v = run(20, 50, 20, 50, true, &[]);
        assert!(v.failure.is_none() && v.warnings.is_empty() && !v.no_header_flags);
        let v = run(20, 50, 20, 50, false, &[]);
        assert!(v.failure.is_none() && v.no_header_flags);
        // With F = 1 every image is forced, so there is nothing for G0
        assert!(run(1, 50, 1, 50, true, &[]).failure.is_some());
    }

    #[test]
    fn losing_images_is_fine() {
        // The first, and one forced in each half
        assert!(run(20, 50, 20, 50, true, &[0, 19, 1999]).failure.is_none());
    }

    #[test]
    fn wrong_settings_fail_with_or_without_flags() {
        for flags in [true, false] {
            for (f, l) in [(25, 40), (19, 50), (20, 25), (20, 100)] {
                let v = run(20, 50, f, l, flags, &[]);
                assert!(v.failure.is_some(), "F={f} L={l} flags={flags}");
            }
        }
    }

    #[test]
    fn a_dead_chip_is_a_warning_and_a_dead_module_fails() {
        let mut check = HeaderCheck::default();
        for i in 0..200 {
            check.image(i, FLAGS[expected_mode(i, 10, 10) as usize], 10, 10);
        }
        let counts = |dead: usize| -> Vec<u32> {
            (0..GAIN_MODES * PIXELS)
                .map(|i| {
                    if i % 1024 < dead {
                        0
                    } else {
                        check.images[i / PIXELS]
                    }
                })
                .collect()
        };
        let v = judge(&check, &counts(256));
        assert!(v.failure.is_none() && v.warnings.len() == 3, "{v:?}");
        assert!(judge(&check, &counts(1024)).failure.is_some());
    }

    #[test]
    fn a_few_bad_modules_do_not_spoil_the_run() {
        assert!(run_is_good(36, 36) && run_is_good(34, 36) && run_is_good(19, 36));
        assert!(!run_is_good(18, 36) && !run_is_good(0, 36));
    }
}
