//! The reverse of what we do to images, for checking them. Not fast.

use std::io;

use rxring::header::FRAME_BYTES;

use crate::BLOCK_BYTES;

/// Pixels from an HDF5 bitshuffle/LZ4 chunk
pub fn decompress(chunk: &[u8]) -> io::Result<Vec<u16>> {
    let bad = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
    let (header, mut rest) = chunk.split_at_checked(12).ok_or_else(|| bad("no header"))?;
    if header[..8] != (FRAME_BYTES as u64).to_be_bytes()
        || header[8..] != (BLOCK_BYTES as u32).to_be_bytes()
    {
        return Err(bad("unexpected image or block size"));
    }
    let mut image = vec![0u16; FRAME_BYTES / 2];
    let mut shuffled = [0u8; BLOCK_BYTES];
    for block in image.as_chunks_mut::<{ BLOCK_BYTES / 2 }>().0 {
        let (size, data) = rest
            .split_first_chunk::<4>()
            .ok_or_else(|| bad("chunk too short"))?;
        let (data, after) = data
            .split_at_checked(u32::from_be_bytes(*size) as usize)
            .ok_or_else(|| bad("chunk too short"))?;
        rest = after;
        // SAFETY: the pointers and lengths are those of the two slices
        let n = unsafe {
            lz4_sys::LZ4_decompress_safe(
                data.as_ptr().cast(),
                shuffled.as_mut_ptr().cast(),
                data.len() as i32,
                BLOCK_BYTES as i32,
            )
        };
        if n != BLOCK_BYTES as i32 {
            return Err(bad("bad LZ4 data"));
        }
        // Bit b of every pixel is together, in plane b
        for (b, plane) in shuffled
            .as_chunks::<{ BLOCK_BYTES / 16 }>()
            .0
            .iter()
            .enumerate()
        {
            for (pixels, bits) in block.as_chunks_mut::<8>().0.iter_mut().zip(plane) {
                for (n, pixel) in pixels.iter_mut().enumerate() {
                    *pixel |= ((bits >> n & 1) as u16) << b;
                }
            }
        }
    }
    if !rest.is_empty() {
        return Err(bad("chunk too long"));
    }
    Ok(image)
}
