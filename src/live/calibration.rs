//! Gain maps and pedestals for every half module, shared by all the streams.
//!
//! This is the copy in host memory. Each stream keeps what it needs on the GPU.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, ensure};
use hdf5::types::VarLenUnicode;
use morgul_gpu::{GAIN_MODES, PIXELS, gains};
use tracing::error;

/// Energy (keV) times wavelength (Angstrom)
const ENERGY_WAVELENGTH: f64 = 12.39841984055037;

pub fn energy_kev(wavelength: f64) -> Option<f64> {
    (wavelength > 0.0 && wavelength.is_finite()).then(|| ENERGY_WAVELENGTH / wavelength)
}

/// What to call a half module in messages, e.g. "M625 half 0"
pub fn name(layout: &[&[&str]], half_module: usize) -> String {
    let rows = layout.len() * 2;
    let (row, column) = (half_module % rows, half_module / rows);
    match layout[row / 2].get(column) {
        Some(module) => format!("{module} half {}", row % 2),
        None => format!("unknown half module {half_module}"),
    }
}

/// Pedestals of one half module: a map for each gain mode
#[derive(Debug, Clone)]
pub struct Pedestals {
    pub values: Arc<Vec<f32>>,
    /// The last pedestal run replaced those of other modules, but not these
    pub outdated: bool,
}

/// Gain maps of the whole detector. A module whose map cannot be read has None.
pub struct Gains(Vec<Option<Arc<Vec<f64>>>>);

impl Gains {
    /// `layout` is the names of the modules, by row and then column
    pub fn load(directory: &Path, layout: &[&[&str]]) -> Self {
        let columns = layout.first().map_or(0, |row| row.len());
        let mut maps = Vec::new();
        // Half modules are numbered down each column in turn
        for column in 0..columns {
            for row in layout {
                for half in 0..2 {
                    maps.push(match gains::load(directory, row[column], half) {
                        Ok(map) => Some(Arc::new(map)),
                        Err(e) => {
                            error!("No gain map for module {}: {e}", row[column]);
                            None
                        }
                    });
                }
            }
        }
        Gains(maps)
    }

    pub fn get(&self, half_module: usize) -> Option<Arc<Vec<f64>>> {
        self.0.get(half_module).cloned().flatten()
    }
}

/// Pedestals for one exposure time, by half module
type Set = BTreeMap<usize, Pedestals>;

/// The pedestals we have
pub struct PedestalLibrary {
    /// By exposure time, in ns
    sets: Mutex<BTreeMap<u64, Set>>,
    /// Goes up whenever `sets` changes
    version: AtomicU64,
    /// A pedestal run has started, and `register` has not been decided on yet
    pending: AtomicBool,
    /// Where they are kept for the next time we start
    file: Option<PathBuf>,
}

impl PedestalLibrary {
    pub fn new(file: Option<PathBuf>) -> Self {
        let mut sets = BTreeMap::new();
        if let Some(file) = file.as_ref().filter(|f| f.exists()) {
            match load(file) {
                Ok((exposure, set)) => {
                    sets.insert(exposure, set);
                }
                Err(e) => error!("Cannot read pedestals from {}: {e:#}", file.display()),
            }
        }
        PedestalLibrary {
            sets: Mutex::new(sets),
            version: AtomicU64::new(1),
            pending: AtomicBool::new(false),
            file,
        }
    }

    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    pub fn set_pending(&self, pending: bool) {
        self.pending.store(pending, Ordering::Release);
    }
    pub fn is_pending(&self) -> bool {
        self.pending.load(Ordering::Acquire)
    }

    pub fn get(&self, exposure_ns: u64, half_module: usize) -> Option<Pedestals> {
        let sets = self.sets.lock().unwrap();
        sets.get(&exposure_ns)?.get(&half_module).cloned()
    }

    /// (exposure time in ns, half modules, how many of those are outdated)
    pub fn summary(&self) -> Vec<(u64, usize, usize)> {
        let sets = self.sets.lock().unwrap();
        sets.iter()
            .map(|(e, s)| (*e, s.len(), s.values().filter(|p| p.outdated).count()))
            .collect()
    }

    /// Use these from now on. Any others for the same exposure time are kept, but
    /// marked as outdated.
    pub fn register(&self, exposure_ns: u64, new: BTreeMap<usize, Vec<f32>>) -> Result<()> {
        let set = {
            let mut sets = self.sets.lock().unwrap();
            let set = sets.entry(exposure_ns).or_default();
            for p in set.values_mut() {
                p.outdated = true;
            }
            for (half_module, values) in new {
                assert_eq!(values.len(), GAIN_MODES * PIXELS);
                let values = Arc::new(values);
                let outdated = false;
                set.insert(half_module, Pedestals { values, outdated });
            }
            set.clone()
        };
        self.version.fetch_add(1, Ordering::Release);
        match &self.file {
            Some(file) => save(file, exposure_ns, &set)
                .with_context(|| format!("cannot save pedestals to {}", file.display())),
            None => Ok(()),
        }
    }
}

/// In the format of C++ morgul, plus an "outdated" attribute. Only holds one
/// exposure time.
fn save(path: &Path, exposure_ns: u64, set: &Set) -> Result<()> {
    // Written beside it first, so that there is always one good file
    let partial = path.with_extension("partial");
    let file = hdf5::File::create(&partial)?;
    let scalar = file.new_dataset::<f32>().shape(()).create("exptime")?;
    scalar.write_scalar(&(exposure_ns as f32 * 1e-9))?;
    let mode: VarLenUnicode = "half".parse().expect("valid");
    let scalar = file
        .new_dataset::<VarLenUnicode>()
        .shape(())
        .create("module_mode")?;
    scalar.write_scalar(&mode)?;
    for (half_module, p) in set {
        let group = file.create_group(&format!("hmi_{half_module:02}"))?;
        group
            .new_attr::<u8>()
            .create("outdated")?
            .write_scalar(&(p.outdated as u8))?;
        for (mode, values) in p.values.as_chunks::<PIXELS>().0.iter().enumerate() {
            group
                .new_dataset::<f32>()
                .shape((256, 1024))
                .create(format!("pedestal_{mode}").as_str())?
                .write_raw(values)?;
        }
    }
    file.close()?;
    std::fs::rename(&partial, path)?;
    Ok(())
}

fn load(path: &Path) -> Result<(u64, Set)> {
    let file = hdf5::File::open(path)?;
    let exposure = file.dataset("exptime")?.read_scalar::<f32>()? as f64;
    // Exposure times are multiples of 100 ns, and f32 does not hold them exactly
    let exposure_ns = (exposure * 1e7).round() as u64 * 100;
    let mut set = Set::new();
    for name in file.member_names()? {
        let Some(half_module) = name.strip_prefix("hmi_").and_then(|n| n.parse().ok()) else {
            continue;
        };
        let group = file.group(&name)?;
        let mut values = Vec::with_capacity(GAIN_MODES * PIXELS);
        for mode in 0..GAIN_MODES {
            values.extend(
                group
                    .dataset(&format!("pedestal_{mode}"))?
                    .read_raw::<f32>()?,
            );
        }
        ensure!(
            values.len() == GAIN_MODES * PIXELS,
            "{name} is the wrong size"
        );
        // Files from C++ morgul do not have this
        let outdated = match group.attr("outdated") {
            Ok(a) => a.read_scalar::<u8>()? != 0,
            Err(_) => false,
        };
        let values = Arc::new(values);
        set.insert(half_module, Pedestals { values, outdated });
    }
    Ok((exposure_ns, set))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn maps(value: f32) -> Vec<f32> {
        (0..GAIN_MODES * PIXELS)
            .map(|i| value + (i / PIXELS) as f32)
            .collect()
    }

    #[test]
    fn a_missing_module_keeps_its_old_pedestals_over_a_restart() {
        let file = std::env::temp_dir().join(format!("morgul-test-{}.h5", std::process::id()));
        let library = PedestalLibrary::new(Some(file.clone()));
        // An exposure time that f32 cannot hold exactly
        let exposure = 1_234_567_800;
        let all = BTreeMap::from([(0, maps(1.0)), (1, maps(2.0))]);
        library.register(exposure, all).unwrap();
        let version = library.version();
        library
            .register(exposure, BTreeMap::from([(1, maps(3.0))]))
            .unwrap();
        assert!(library.version() > version);

        let check = |library: &PedestalLibrary, exposure| {
            let (a, b) = (library.get(exposure, 0), library.get(exposure, 1));
            let (a, b) = (a.unwrap(), b.unwrap());
            assert!(*a.values == maps(1.0) && a.outdated);
            assert!(*b.values == maps(3.0) && !b.outdated);
            assert!(library.get(exposure, 2).is_none());
            assert!(library.get(1000, 0).is_none());
        };
        check(&library, exposure);
        let again = PedestalLibrary::new(Some(file.clone()));
        // The nearest exposure time the file can describe
        let (kept, 2, 1) = again.summary()[0] else {
            panic!("{:?}", again.summary());
        };
        assert!(kept.abs_diff(exposure) <= 100, "{kept}");
        check(&again, kept);
        std::fs::remove_file(file).unwrap();
    }
}
