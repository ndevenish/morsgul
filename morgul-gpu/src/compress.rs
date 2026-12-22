//! LZ4 compression, in the layout of the HDF5 bitshuffle filter, so that the
//! writer can put the result in a file as it is (a "direct chunk write").

use std::io;

use rxring::header::FRAME_BYTES;

use crate::BLOCK_BYTES;

const BLOCKS: usize = FRAME_BYTES / BLOCK_BYTES;
/// Uncompressed size (u64) and block size (u32), both big-endian
const HEADER_BYTES: usize = 12;
/// `LZ4_compressBound` of a block
const MAX_BLOCK: usize = BLOCK_BYTES + BLOCK_BYTES / 255 + 16;
/// The most one compressed image can take
pub const MAX_COMPRESSED_BYTES: usize = HEADER_BYTES + BLOCKS * (4 + MAX_BLOCK);

/// Compresses images that have already been bitshuffled
pub struct Compressor {
    out: Vec<u8>,
}

impl Default for Compressor {
    fn default() -> Self {
        Self::new()
    }
}

impl Compressor {
    pub fn new() -> Self {
        Compressor {
            out: vec![0; MAX_COMPRESSED_BYTES],
        }
    }

    /// Compress one image of FRAME_BYTES. The result is valid until the next call.
    ///
    /// # Panics
    /// If `shuffled` is not FRAME_BYTES long.
    pub fn compress(&mut self, shuffled: &[u8]) -> io::Result<&[u8]> {
        assert_eq!(shuffled.len(), FRAME_BYTES);
        self.out[..8].copy_from_slice(&(FRAME_BYTES as u64).to_be_bytes());
        self.out[8..HEADER_BYTES].copy_from_slice(&(BLOCK_BYTES as u32).to_be_bytes());
        let mut at = HEADER_BYTES;
        for block in shuffled.as_chunks::<BLOCK_BYTES>().0 {
            let dst = &mut self.out[at + 4..at + 4 + MAX_BLOCK];
            // SAFETY: the pointers and lengths are those of the two slices
            let n = unsafe {
                lz4_sys::LZ4_compress_default(
                    block.as_ptr().cast(),
                    dst.as_mut_ptr().cast(),
                    BLOCK_BYTES as i32,
                    MAX_BLOCK as i32,
                )
            };
            if n <= 0 {
                return Err(io::Error::other("LZ4 compression failed"));
            }
            self.out[at..at + 4].copy_from_slice(&(n as u32).to_be_bytes());
            at += 4 + n as usize;
        }
        Ok(&self.out[..at])
    }
}
