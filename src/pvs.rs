//! The EPICS PVs we use. This is the only place that knows their names.

use std::fmt;

use clap::Args;

/// Prefix of the PVs that describe a run
pub const DEFAULT_META_PREFIX: &str = "BL24I-JUNGFRAU-META:FD:";
/// Prefix of the PVs that `morgul-live` serves
pub const DEFAULT_STATUS_PREFIX: &str = "BL24I-JUNGFRAU:LIVE:";
/// Wavelength of the beam, in Angstrom
pub const DEFAULT_WAVELENGTH: &str = "BL24I-MO-DCM-01:WAVELENGTH.RBV";
/// Prefix of the PVs that `morgul-writer` serves
pub const DEFAULT_WRITER_PREFIX: &str = "BL24I-JUNGFRAU:FD:";

/// Command line options for where to find the run's PVs
#[derive(Args, Debug, Clone)]
pub struct MetaPvOptions {
    /// Prefix of the PVs that describe a run
    #[arg(long, env = "MORGUL_META_PREFIX", default_value = DEFAULT_META_PREFIX)]
    pub meta_prefix: String,
    /// PV with the wavelength of the beam, in Angstrom
    #[arg(long, env = "MORGUL_WAVELENGTH_PV", default_value = DEFAULT_WAVELENGTH)]
    pub wavelength_pv: String,
}

impl MetaPvOptions {
    /// The full name of a PV
    pub fn name(&self, pv: MetaPv) -> String {
        format!("{}{pv}", self.meta_prefix)
    }
}

/// The PVs that describe a run
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaPv {
    FilePath,
    FileName,
    /// Number of images to expect
    NumCapture,
    NumCaptured,
    Subfolder,
    Ready,
    /// What to do with the images: see [`RunMode`]
    RunMode,
    /// Pedestal runs: images per loop, the last of which has its gain forced
    PedestalFrames,
    /// Pedestal runs: loops for each forced gain
    PedestalLoops,
}

impl fmt::Display for MetaPv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            MetaPv::FilePath => "FilePath",
            MetaPv::FileName => "FileName",
            MetaPv::NumCapture => "NumCapture",
            MetaPv::NumCaptured => "NumCaptured",
            MetaPv::Subfolder => "Subfolder",
            MetaPv::Ready => "Ready",
            MetaPv::RunMode => "RunMode",
            MetaPv::PedestalFrames => "PedestalFrames",
            MetaPv::PedestalLoops => "PedestalLoops",
        })
    }
}

/// The PVs that say how the live receiver is doing
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusPv {
    /// 0: the last run was fine, 1: there were warnings, 2: there were errors
    State,
    /// What was wrong, or that nothing was
    Message,
    /// Half modules that sent nothing in the last run
    ModulesSilent,
    /// Half modules whose pedestals are missing, or older than the last pedestal run
    PedestalsBad,
}

impl fmt::Display for StatusPv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// Value of the `RunMode` PV
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum RunMode {
    /// Correct the images
    Normal = 0,
    /// Pass the images on uncorrected
    Raw = 1,
    /// Pass the images on uncorrected, and make pedestals from them
    Pedestal = 2,
}

impl TryFrom<i32> for RunMode {
    type Error = String;
    fn try_from(value: i32) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(RunMode::Normal),
            1 => Ok(RunMode::Raw),
            2 => Ok(RunMode::Pedestal),
            _ => Err(format!(
                "unknown run mode {value}: expected 0 (normal), 1 (raw) or 2 (pedestal)"
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        let default = MetaPvOptions {
            meta_prefix: DEFAULT_META_PREFIX.into(),
            wavelength_pv: DEFAULT_WAVELENGTH.into(),
        };
        assert_eq!(
            default.name(MetaPv::RunMode),
            "BL24I-JUNGFRAU-META:FD:RunMode"
        );
        let test = MetaPvOptions {
            meta_prefix: "TEST:".into(),
            wavelength_pv: DEFAULT_WAVELENGTH.into(),
        };
        assert_eq!(test.name(MetaPv::PedestalLoops), "TEST:PedestalLoops");
    }

    #[test]
    fn run_modes() {
        for mode in [RunMode::Normal, RunMode::Raw, RunMode::Pedestal] {
            assert_eq!(RunMode::try_from(mode as i32), Ok(mode));
        }
        assert!(RunMode::try_from(3).is_err());
        assert!(RunMode::try_from(-1).is_err());
    }
}
