//! Creating and dropping a GPU-memory `RdmaRing` repeatedly returns its GPU memory.
//!
//! The ring owns its payload buffer in a cudarc `CudaSlice`, freed on drop after the
//! memory regions are deregistered. A leak (or a failed registration cleanup) would
//! show here as free GPU memory shrinking.
//!
//! Needs a GPU, an RDMA NIC and CAP_NET_RAW (run as root). Skipped otherwise. The
//! interface comes from `RXVERBS_TEST_NETDEV` (default `ens3f0np0`).

use cudarc::driver::CudaContext;
use rxverbs::{RdmaConfig, RdmaRing};

fn cfg(slots: usize) -> RdmaConfig {
    RdmaConfig {
        netdev: std::env::var("RXVERBS_TEST_NETDEV").unwrap_or_else(|_| "ens3f0np0".into()),
        slots,
        mirrored: false,
        payload_cuda: true,
        ..Default::default()
    }
}

#[test]
fn dropping_a_cuda_ring_returns_gpu_memory() {
    let Ok(ctx) = CudaContext::new(0) else {
        eprintln!("skipping: no CUDA device");
        return;
    };
    // 16384 slots x 8 KiB = 128 MiB per ring
    let slots = 16384;
    let first = match RdmaRing::new(&cfg(slots)) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("skipping: cannot create a ring ({e}); needs root and an RDMA NIC");
            return;
        }
    };
    assert!(first.payload_device_ptr(0) != 0);
    drop(first);

    ctx.synchronize().unwrap();
    let free = || ctx.mem_get_info().unwrap().0 as f64 / (1u64 << 30) as f64;
    let before = free();
    for i in 0..40 {
        let ring = RdmaRing::new(&cfg(slots)).unwrap_or_else(|e| panic!("ring {i}: {e}"));
        drop(ring);
    }
    ctx.synchronize().unwrap();
    ctx.check_err().unwrap();
    let after = free();
    // 40 leaked rings would be 5 GiB; allow slack for other GPU users
    assert!(
        before - after < 1.0,
        "free GPU memory fell from {before:.2} to {after:.2} GiB over 40 ring create/drop cycles"
    );
}
