//! The kernels against the same sums done on the CPU

use morgul_gpu::{Calibration, Correction, GAIN_MODES, PIXELS, PedestalSums};
use rxverbs::cuda::cudarc::driver::{CudaContext, DevicePtr, DevicePtrMut};

fn random(seed: u64) -> impl FnMut() -> u64 {
    let mut x = seed;
    move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    }
}

fn mode(pixel: u16) -> usize {
    [0, 1, 2, 2][(pixel >> 14) as usize]
}

#[test]
fn correction() {
    let Ok(ctx) = CudaContext::new(0) else {
        eprintln!("skipping: no CUDA device");
        return;
    };
    let stream = ctx.new_stream().unwrap();
    let kernels = Correction::new(&stream).unwrap();
    let mut r = random(1);
    let n = GAIN_MODES * PIXELS;
    let typical = [41.0, -1.45, -0.107];
    let gains: Vec<f64> = (0..n)
        .map(|i| typical[i / PIXELS] * (0.9 + (r() % 1000) as f64 / 5000.0))
        .collect();
    // High enough above some pixels, and far enough below others, to need rounding
    // but not to go negative, for which the C++ conversion is not defined
    let pedestals: Vec<f32> = (0..n)
        .map(|i| if i < PIXELS { 0.5 } else { 16383.0 } + (r() % 100) as f32 / 1000.0)
        .collect();
    let raw: Vec<u16> = (0..PIXELS).map(|_| r() as u16).collect();
    let energy = 12.4f32;

    let g = Calibration::upload(&stream, &gains).unwrap();
    let p = Calibration::upload(&stream, &pedestals).unwrap();
    let input = stream.clone_htod(&raw).unwrap();
    let mut output = stream.alloc_zeros::<u16>(PIXELS).unwrap();
    let (i, o) = (
        input.device_ptr(&stream).0,
        output.device_ptr_mut(&stream).0,
    );
    unsafe { kernels.correct(&g, &p, i, o, energy) }.unwrap();
    let got = stream.clone_dtoh(&output).unwrap();
    for (index, pixel) in raw.iter().enumerate() {
        let at = mode(*pixel) * PIXELS + index;
        let above = (pixel & 0x3fff) as f32 - pedestals[at];
        let photons = (above as f64 / (gains[at] * energy as f64)) as f32;
        let (x, y) = (index % 1024, index / 1024);
        let want = photons.round_ties_even().max(0.0) as u16;
        assert_eq!(got[(255 - y) * 1024 + x], want, "pixel {x},{y}");
    }
}

#[test]
fn pedestals() {
    let Ok(ctx) = CudaContext::new(0) else {
        eprintln!("skipping: no CUDA device");
        return;
    };
    let stream = ctx.new_stream().unwrap();
    let kernels = Correction::new(&stream).unwrap();
    let mut sums = PedestalSums::new(&stream).unwrap();
    let mut r = random(2);
    for _run in 0..2 {
        let mut n = vec![0u32; GAIN_MODES * PIXELS];
        let mut total = vec![0u32; GAIN_MODES * PIXELS];
        for image in 0..12 {
            let expected = image % 3;
            // Mostly in the expected mode, some not, some with no data
            let raw: Vec<u16> = (0..PIXELS)
                .map(|_| match r() % 8 {
                    0 => 0,
                    1 => r() as u16,
                    _ => ([0, 1, 3][expected] << 14) | (r() as u16 & 0x3fff),
                })
                .collect();
            for (i, pixel) in raw.iter().enumerate() {
                if *pixel != 0 && mode(*pixel) == expected {
                    n[expected * PIXELS + i] += 1;
                    total[expected * PIXELS + i] += (pixel & 0x3fff) as u32;
                }
            }
            let input = stream.clone_htod(&raw).unwrap();
            let address = input.device_ptr(&stream).0;
            unsafe { kernels.accumulate(address, &mut sums, expected as u8) }.unwrap();
            stream.synchronize().unwrap();
        }
        let (pedestals, counts) = kernels.finalize(&sums).unwrap();
        assert!(counts == n);
        for i in 0..n.len() {
            let want = total[i] as f32 / n[i] as f32;
            assert!(
                pedestals[i] == want || (n[i] == 0 && pedestals[i].is_nan()),
                "{i}: {} not {want}",
                pedestals[i]
            );
        }
        // The next run must start from nothing
        sums.clear().unwrap();
    }
}

#[test]
fn real_gain_maps_load() {
    let directory = std::path::Path::new("/scratch/nickd/GAINS");
    if !directory.exists() {
        eprintln!("skipping: no gain maps here");
        return;
    }
    for module in morgul_gpu::gains::JF9M.iter().flat_map(|row| row.iter()) {
        for half in 0..2 {
            let gains = morgul_gpu::gains::load(directory, module, half).unwrap();
            // Typical gains for each mode, and the right way round
            for (mode, typical) in [41.0, -1.45, -0.107].into_iter().enumerate() {
                let mut g = gains[mode * PIXELS..][..PIXELS].to_vec();
                g.sort_by(f64::total_cmp);
                let median = g[PIXELS / 2];
                assert!(
                    (median / typical - 1.0).abs() < 0.3,
                    "{module} G{mode}: {median}"
                );
            }
        }
    }
}
