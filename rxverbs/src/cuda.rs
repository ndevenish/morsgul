//! CUDA access through the `cudarc` crate (libcuda is dlopened at run time, so
//! there is no build-time CUDA dependency). This module only adds the two driver
//! calls `cudarc` has no safe wrapper for, and error conversion.

pub use cudarc;
use cudarc::driver::sys;
use std::io;

pub fn err(e: cudarc::driver::DriverError) -> io::Error {
    io::Error::other(format!("CUDA: {e}"))
}

/// dma-buf file descriptor for a device allocation, for `ibv_reg_dmabuf_mr`.
/// The caller owns (and must close) the fd.
pub fn dmabuf_fd(ptr: u64, len: usize) -> io::Result<i32> {
    let mut fd: i32 = -1;
    // SAFETY: the driver writes one int to `fd`
    let r = unsafe {
        sys::cuMemGetHandleForAddressRange(
            (&mut fd as *mut i32).cast(),
            ptr,
            len,
            sys::CUmemRangeHandleType::CU_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD,
            0,
        )
    };
    if r == sys::CUresult::CUDA_SUCCESS {
        Ok(fd)
    } else {
        Err(io::Error::other(format!(
            "cuMemGetHandleForAddressRange: {r:?}"
        )))
    }
}

/// Does the driver consider `ptr` device memory (CU_MEMORYTYPE_DEVICE)?
pub fn is_device_memory(ptr: u64) -> bool {
    let mut t: u32 = 0;
    // SAFETY: the driver writes one unsigned int for this attribute
    let r = unsafe {
        sys::cuPointerGetAttribute(
            (&mut t as *mut u32).cast(),
            sys::CUpointer_attribute::CU_POINTER_ATTRIBUTE_MEMORY_TYPE,
            ptr,
        )
    };
    r == sys::CUresult::CUDA_SUCCESS && t == sys::CUmemorytype::CU_MEMORYTYPE_DEVICE as u32
}
