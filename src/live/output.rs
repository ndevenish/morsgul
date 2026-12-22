//! Compress finished images and send them on, one thread per stream.
//!
//! The messages are the same as from C++ morgul: a JSON header, then the image as
//! an HDF5 bitshuffle/LZ4 chunk.

use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use morgul_gpu::Compressor;
use rxring::SlsDetectorHeader;
use rxring::header::FRAME_BYTES;
use rxverbs::cuda::cudarc::driver::{CudaContext, PinnedHostSlice};
use rxverbs::cuda::err;
use serde::Serialize;
use tracing::warn;

use super::run::Run;

/// Host memory for one image, that the GPU can write to
pub struct HostImage {
    ptr: *mut u8,
    _memory: PinnedHostSlice<u8>,
}
// SAFETY: it owns the memory, which has no ties to a thread
unsafe impl Send for HostImage {}

impl HostImage {
    pub fn new(ctx: &Arc<CudaContext>) -> std::io::Result<Self> {
        // Flags 0: ordinary cached memory. cudarc's default is write-combined,
        // which is very slow to read.
        // SAFETY: u8 has no invalid values, and it is zeroed below
        let mut memory =
            unsafe { ctx.alloc_pinned_with_flags::<u8>(FRAME_BYTES, 0) }.map_err(err)?;
        let ptr = memory.as_mut_ptr().map_err(err)?;
        // SAFETY: just allocated, with this size
        unsafe { ptr.write_bytes(0, FRAME_BYTES) };
        Ok(HostImage {
            ptr,
            _memory: memory,
        })
    }

    /// Only once the GPU has finished writing to it
    pub fn bytes(&self) -> &[u8] {
        // SAFETY: FRAME_BYTES long and initialised
        unsafe { std::slice::from_raw_parts(self.ptr, FRAME_BYTES) }
    }

    /// For the GPU to copy an image into
    pub fn bytes_mut(&mut self) -> &mut [u8] {
        // SAFETY: as above, and we are borrowed mutably
        unsafe { std::slice::from_raw_parts_mut(self.ptr, FRAME_BYTES) }
    }
}

/// What the receive thread sends to the output thread
pub enum Output {
    Image {
        run: Arc<Run>,
        /// Index in the run
        index: u64,
        header: SlsDetectorHeader,
        corrected: bool,
        /// Already bitshuffled
        image: HostImage,
    },
    /// There are no more images from this run
    EndRun(Arc<Run>),
}

/// What an output thread did for one run
#[derive(Debug, Clone, Copy, Default)]
pub struct OutputStats {
    pub images_sent: u64,
    /// Images not sent because nothing was taking them
    pub images_unsent: u64,
    pub bytes_sent: u64,
    pub compressing: Duration,
    pub sending: Duration,
}

/// Fields in alphabetical order, like the C++ version's
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ImageHeader {
    acquisition: u32,
    bitmode: u8,
    column: u16,
    /// Not in the C++ version, which drops images that it should correct but cannot
    corrected: bool,
    detshape: (u16, u16),
    exp_length: u32,
    frame_index: u64,
    row: u16,
    shape: (u16, u16),
}

#[derive(Debug, Clone)]
pub struct OutputConfig {
    pub port: u16,
    /// Images to queue for a slow or missing writer
    pub queue: i32,
    /// How long to wait for a full queue before giving up on the run
    pub send_timeout: Duration,
    /// Shape of the detector in half modules, as (columns, rows)
    pub detector_shape: (u16, u16),
}

/// Runs until `images` is closed. `done` is called at the end of each run.
pub fn run(
    cfg: &OutputConfig,
    images: Receiver<Output>,
    spare: Sender<HostImage>,
    mut done: impl FnMut(&Arc<Run>, OutputStats),
) -> Result<()> {
    let socket = zmq::Context::new().socket(zmq::PUSH)?;
    socket.set_sndhwm(cfg.queue)?;
    socket.set_sndbuf(128 * 1024 * 1024)?;
    socket.set_sndtimeo(cfg.send_timeout.as_millis() as i32)?;
    // Do not hold up our exit for a writer that is not there
    socket.set_linger(1000)?;
    let address = format!("tcp://0.0.0.0:{}", cfg.port);
    socket
        .bind(&address)
        .with_context(|| format!("cannot send images on {address}"))?;

    let mut compressor = Compressor::new();
    let mut stats = OutputStats::default();
    // Turned off for the rest of the run if sending fails
    let mut sending = true;
    for message in images {
        let (run, index, header, corrected, image) = match message {
            Output::Image {
                run,
                index,
                header,
                corrected,
                image,
            } => (run, index, header, corrected, image),
            Output::EndRun(run) => {
                done(&run, std::mem::take(&mut stats));
                sending = true;
                continue;
            }
        };
        if !sending {
            stats.images_unsent += 1;
            let _ = spare.send(image);
            continue;
        }
        let start = Instant::now();
        let compressed = compressor.compress(image.bytes())?;
        // The receive thread may have stopped, in which case nobody wants it back
        let _ = spare.send(image);
        let compressed_at = Instant::now();

        let header = serde_json::to_vec(&ImageHeader {
            acquisition: run.id,
            bitmode: 16,
            column: header.column,
            corrected,
            detshape: cfg.detector_shape,
            exp_length: header.exposure_length,
            frame_index: index,
            row: header.row,
            shape: (1024, 256),
        })?;
        match socket.send_multipart([&header[..], compressed], 0) {
            Ok(()) => {
                stats.images_sent += 1;
                stats.bytes_sent += compressed.len() as u64;
            }
            Err(zmq::Error::EAGAIN) => {
                warn!(
                    "{}: nothing is taking images. Not sending any more of run {}, from image {index}",
                    cfg.port, run.id
                );
                stats.images_unsent += 1;
                sending = false;
            }
            Err(e) => return Err(e).with_context(|| format!("sending on {address}")),
        }
        stats.compressing += compressed_at - start;
        stats.sending += compressed_at.elapsed();
    }
    Ok(())
}
