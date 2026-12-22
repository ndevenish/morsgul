//! The kernels that correct images and make pedestals

use std::io;
use std::sync::Arc;

use rxverbs::cuda::cudarc::driver::{
    CudaFunction, CudaSlice, CudaStream, DevicePtr, DeviceRepr, LaunchConfig, PushKernelArg,
};
use rxverbs::cuda::cudarc::nvrtc::Ptx;
use rxverbs::cuda::err;

use crate::{GAIN_MODES, PIXELS};

const JUNGFRAU_PTX: &str = include_str!(concat!(env!("OUT_DIR"), "/jungfrau.ptx"));

/// One array per gain mode, one after another, on the GPU
pub struct Calibration<T> {
    memory: CudaSlice<T>,
    stream: Arc<CudaStream>,
}

impl<T: DeviceRepr> Calibration<T> {
    /// Waits for the copy to finish
    pub fn upload(stream: &Arc<CudaStream>, values: &[T]) -> io::Result<Self> {
        assert_eq!(values.len(), GAIN_MODES * PIXELS);
        let memory = stream.clone_htod(values).map_err(err)?;
        stream.synchronize().map_err(err)?;
        Ok(Calibration {
            memory,
            stream: stream.clone(),
        })
    }

    fn address(&self) -> u64 {
        self.memory.device_ptr(&self.stream).0
    }
}

/// Pedestal data being collected, on the GPU
pub struct PedestalSums {
    n: CudaSlice<u32>,
    sum: CudaSlice<u32>,
    stream: Arc<CudaStream>,
}

impl PedestalSums {
    pub fn new(stream: &Arc<CudaStream>) -> io::Result<Self> {
        let zeroes = || stream.alloc_zeros(GAIN_MODES * PIXELS).map_err(err);
        Ok(PedestalSums {
            n: zeroes()?,
            sum: zeroes()?,
            stream: stream.clone(),
        })
    }

    /// Queue a reset, ready for the next run
    pub fn clear(&mut self) -> io::Result<()> {
        self.stream.memset_zeros(&mut self.n).map_err(err)?;
        self.stream.memset_zeros(&mut self.sum).map_err(err)
    }
}

/// The kernels, for use on one stream
pub struct Correction {
    correct: CudaFunction,
    accumulate: CudaFunction,
    finalize: CudaFunction,
    stream: Arc<CudaStream>,
}

impl Correction {
    /// Loads a CUDA module, so do this before receiving starts on any stream. See
    /// [`rxverbs::GpuAssembler::new`].
    pub fn new(stream: &Arc<CudaStream>) -> io::Result<Self> {
        if JUNGFRAU_PTX.is_empty() {
            return Err(io::Error::other(
                "built without nvcc, so the correction kernels are not available",
            ));
        }
        let module = stream
            .context()
            .load_module(Ptx::from_src(JUNGFRAU_PTX))
            .map_err(err)?;
        let load = |name| module.load_function(name).map_err(err);
        Ok(Correction {
            correct: load("correct")?,
            accumulate: load("accumulate")?,
            finalize: load("finalize")?,
            stream: stream.clone(),
        })
    }

    /// Queue the correction of an image, into photons
    ///
    /// # Safety
    /// `raw` and `out` must be device addresses of whole images that do not overlap,
    /// and with the calibrations must stay valid until the stream has got past here.
    pub unsafe fn correct(
        &self,
        gains: &Calibration<f64>,
        pedestals: &Calibration<f32>,
        raw: u64,
        out: u64,
        energy_kev: f32,
    ) -> io::Result<()> {
        let (gains, pedestals) = (gains.address(), pedestals.address());
        let mut b = self.stream.launch_builder(&self.correct);
        b.arg(&gains).arg(&pedestals).arg(&raw).arg(&out);
        b.arg(&energy_kev);
        // SAFETY: the arguments match the kernel's, and the caller vouches for them
        unsafe { b.launch(rows(256)) }.map_err(err)?;
        Ok(())
    }

    /// Queue the addition of an image to `sums`. Only counts pixels that are in
    /// `expected_mode`.
    ///
    /// # Safety
    /// As for [`correct`](Self::correct).
    pub unsafe fn accumulate(
        &self,
        raw: u64,
        sums: &mut PedestalSums,
        expected_mode: u8,
    ) -> io::Result<()> {
        assert!((expected_mode as usize) < GAIN_MODES);
        let mode = expected_mode as i32;
        let mut b = self.stream.launch_builder(&self.accumulate);
        b.arg(&raw).arg(&mut sums.n).arg(&mut sums.sum).arg(&mode);
        // SAFETY: as above
        unsafe { b.launch(rows(256)) }.map_err(err)?;
        Ok(())
    }

    /// The pedestals, and how many images went into each. Waits for the GPU.
    pub fn finalize(&self, sums: &PedestalSums) -> io::Result<(Vec<f32>, Vec<u32>)> {
        // SAFETY: the kernel writes all of it
        let mut out = unsafe { self.stream.alloc::<f32>(GAIN_MODES * PIXELS) }.map_err(err)?;
        let mut b = self.stream.launch_builder(&self.finalize);
        b.arg(&sums.n).arg(&sums.sum).arg(&mut out);
        // SAFETY: the arguments match the kernel's
        unsafe { b.launch(rows(256 * GAIN_MODES as u32)) }.map_err(err)?;
        let pedestals = self.stream.clone_dtoh(&out).map_err(err)?;
        let n = self.stream.clone_dtoh(&sums.n).map_err(err)?;
        self.stream.synchronize().map_err(err)?;
        Ok((pedestals, n))
    }
}

/// One block of threads for each row of an image
fn rows(n: u32) -> LaunchConfig {
    LaunchConfig {
        grid_dim: (n, 1, 1),
        block_dim: (1024, 1, 1),
        shared_mem_bytes: 0,
    }
}
