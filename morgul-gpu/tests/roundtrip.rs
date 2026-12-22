//! Shuffle on the GPU and compress on the CPU, then undo both with separate code

use morgul_gpu::{BLOCK_BYTES, Bitshuffle, Compressor, MAX_COMPRESSED_BYTES, decompress};
use rxring::header::FRAME_BYTES;
use rxverbs::cuda::cudarc::driver::{CudaContext, DevicePtr, DevicePtrMut};

/// The definition: bit b of pixel n goes to bit n of the block's b'th bit plane
fn bitshuffle(image: &[u16]) -> Vec<u8> {
    let mut out = vec![0u8; image.len() * 2];
    for (block, out) in image
        .as_chunks::<{ BLOCK_BYTES / 2 }>()
        .0
        .iter()
        .zip(out.as_chunks_mut::<BLOCK_BYTES>().0)
    {
        for (n, pixel) in block.iter().enumerate() {
            for b in 0..16 {
                out[b * BLOCK_BYTES / 16 + n / 8] |= ((pixel >> b & 1) as u8) << (n % 8);
            }
        }
    }
    out
}

/// A noisy pedestal with some bright spots, all zeroes, and incompressible noise
fn images() -> Vec<Vec<u16>> {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut random = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let n = FRAME_BYTES / 2;
    vec![
        (0..n)
            .map(|_| {
                let r = random();
                if r % 1000 == 0 {
                    (r >> 32) as u16
                } else {
                    2900 + (r >> 40) as u16 % 60
                }
            })
            .collect(),
        vec![0; n],
        (0..n).map(|_| random() as u16).collect(),
    ]
}

#[test]
fn compresses_to_the_filter_layout() {
    let mut c = Compressor::new();
    for image in images() {
        let shuffled = bitshuffle(&image);
        let compressed = c.compress(&shuffled).unwrap();
        assert!(compressed.len() <= MAX_COMPRESSED_BYTES);
        assert!(decompress(compressed).unwrap() == image);
        assert!(decompress(&compressed[..compressed.len() - 1]).is_err());
    }
}

#[test]
fn gpu_shuffle_matches_the_definition() {
    let Ok(ctx) = CudaContext::new(0) else {
        eprintln!("skipping: no CUDA device");
        return;
    };
    let stream = ctx.new_stream().unwrap();
    let kernel = Bitshuffle::new(&stream).unwrap();
    for image in images() {
        let input = stream.clone_htod(&image).unwrap();
        let mut output = stream.alloc_zeros::<u8>(FRAME_BYTES).unwrap();
        let (i, o) = (
            input.device_ptr(&stream).0,
            output.device_ptr_mut(&stream).0,
        );
        unsafe { kernel.launch(&stream, i, o) }.unwrap();
        assert!(stream.clone_dtoh(&output).unwrap() == bitshuffle(&image));
    }
}
