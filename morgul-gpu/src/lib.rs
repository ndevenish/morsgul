//! What happens to an image between the receive ring and the network: GPU
//! kernels, then compression on the CPU.

mod compress;
mod correct;
mod decompress;
pub mod gains;
pub mod pedestals;

use std::io;
use std::sync::Arc;

use rxring::header::FRAME_BYTES;
use rxverbs::cuda::cudarc::driver::{CudaFunction, CudaStream, LaunchConfig, PushKernelArg};
use rxverbs::cuda::cudarc::nvrtc::Ptx;
use rxverbs::cuda::err;

pub use compress::{Compressor, MAX_COMPRESSED_BYTES};
pub use correct::{Calibration, Correction, PedestalSums};
pub use decompress::decompress;

/// Pixels in one image of a half module
pub const PIXELS: usize = FRAME_BYTES / 2;
/// G0, G1 and G2
pub const GAIN_MODES: usize = 3;

/// Images are shuffled and compressed in blocks of this many bytes
pub const BLOCK_BYTES: usize = 8192;

const BITSHUFFLE_PTX: &str = include_str!(concat!(env!("OUT_DIR"), "/bitshuffle.ptx"));

/// The bitshuffle kernel: groups the bits of each block by significance, which
/// is what makes images compress well
pub struct Bitshuffle(CudaFunction);

impl Bitshuffle {
    /// Loads a CUDA module, so do this before receiving starts on any stream. See
    /// [`rxverbs::GpuAssembler::new`].
    pub fn new(stream: &Arc<CudaStream>) -> io::Result<Self> {
        if BITSHUFFLE_PTX.is_empty() {
            return Err(io::Error::other(
                "built without nvcc, so the bitshuffle kernel is not available",
            ));
        }
        stream
            .context()
            .load_module(Ptx::from_src(BITSHUFFLE_PTX))
            .and_then(|m| m.load_function("bitshuffle"))
            .map(Bitshuffle)
            .map_err(err)
    }

    /// Queue the shuffle of one image from `input` to `output`
    ///
    /// # Safety
    /// Both must be device addresses of FRAME_BYTES, aligned to 8 bytes and not
    /// overlapping, that stay valid until `stream` has got past this point.
    pub unsafe fn launch(
        &self,
        stream: &Arc<CudaStream>,
        input: u64,
        output: u64,
    ) -> io::Result<()> {
        let mut b = stream.launch_builder(&self.0);
        b.arg(&input).arg(&output);
        // SAFETY: the arguments match the kernel's, and the caller vouches for them
        unsafe {
            b.launch(LaunchConfig {
                grid_dim: ((FRAME_BYTES / BLOCK_BYTES) as u32, 1, 1),
                block_dim: (1024, 1, 1),
                shared_mem_bytes: 0,
            })
        }
        .map_err(err)?;
        Ok(())
    }
}
