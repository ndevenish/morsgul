//! Guards an assumption we do not control: wrapping `cuMemAlloc` memory in a cudarc
//! `CudaSlice` (via `upgrade_device_ptr`) makes its `Drop` call `cuMemFreeAsync` on
//! memory that did not come from `cuMemAllocAsync`. NVIDIA's CUDA programming guide
//! says the runtime equivalent is allowed (`cudaMalloc` memory may be freed with
//! `cudaFreeAsync`; the free takes effect at the next stream synchronization), but the
//! driver API reference for `cuMemFreeAsync` does not say so, and we rely on it working
//! on the driver we tested (580, CUDA 13.0). If a driver or cudarc update breaks it,
//! these tests fail rather than a program silently leaking or poisoning cudarc's error
//! state.
//!
//! `RdmaRing` does not rely on this (it uses `malloc_sync`/`free_sync` directly). Needs
//! a GPU; skipped when there is no CUDA device.

use cudarc::driver::{CudaContext, sys};
use std::sync::Arc;

fn ctx() -> Option<Arc<CudaContext>> {
    match CudaContext::new(0) {
        Ok(c) => Some(c),
        Err(e) => {
            eprintln!("skipping: no CUDA device ({e:?})");
            None
        }
    }
}

fn free_gib(ctx: &Arc<CudaContext>) -> f64 {
    ctx.mem_get_info().unwrap().0 as f64 / (1u64 << 30) as f64
}

fn cu_mem_alloc(len: usize) -> sys::CUdeviceptr {
    let mut p = 0;
    unsafe { sys::cuMemAlloc_v2(&mut p, len) }.result().unwrap();
    p
}

/// Dropping a wrapped `cuMemAlloc` slice must not record an error that a later,
/// unrelated cudarc call would report (the failure mode of cudarc issue #484).
#[test]
fn dropping_wrapped_cumemalloc_leaves_no_error() {
    let Some(ctx) = ctx() else { return };
    let stream = ctx.default_stream();
    eprintln!("has_async_alloc = {}", ctx.has_async_alloc());

    let slices: Vec<_> = (0..6)
        .map(|_| unsafe { stream.upgrade_device_ptr::<u8>(cu_mem_alloc(16 << 20), 16 << 20) })
        .collect();
    drop(slices);
    ctx.synchronize().unwrap();
    ctx.check_err().expect("Drop recorded an error");

    // and the next safe call still works
    stream.alloc_zeros::<u8>(1024).unwrap();
    ctx.synchronize().unwrap();
    ctx.check_err().expect("error surfaced on a later call");
}

/// The memory is really released: repeated 1 GiB allocate/drop cycles end with the
/// same free memory they started with.
#[test]
fn dropping_wrapped_cumemalloc_frees_memory() {
    let Some(ctx) = ctx() else { return };
    let stream = ctx.default_stream();
    const GIB: usize = 1 << 30;

    ctx.synchronize().unwrap();
    let before = free_gib(&ctx);
    for _ in 0..40 {
        let s = unsafe { stream.upgrade_device_ptr::<u8>(cu_mem_alloc(GIB), GIB) };
        drop(s);
        stream.synchronize().unwrap();
    }
    ctx.synchronize().unwrap();
    ctx.check_err().unwrap();
    let after = free_gib(&ctx);
    // 40 leaked GiB would be unmissable; allow slack for other GPU users
    assert!(
        before - after < 2.0,
        "free memory fell from {before:.2} to {after:.2} GiB: wrapped cuMemAlloc memory leaked on drop"
    );
}

/// Dropping while work is still queued on the stream must not fault or error.
#[test]
fn dropping_wrapped_cumemalloc_with_queued_work() {
    let Some(ctx) = ctx() else { return };
    let stream = ctx.default_stream();
    let len = 256 << 20;
    let p = cu_mem_alloc(len);
    let s = unsafe { stream.upgrade_device_ptr::<u8>(p, len) };
    unsafe { cudarc::driver::result::memset_d8_async(p, 7, len, stream.cu_stream()) }.unwrap();
    drop(s);
    stream.synchronize().unwrap();
    ctx.check_err().unwrap();
}
