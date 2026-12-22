//! CUDA access through the `cudarc` crate (libcuda is dlopened at run time, so
//! there is no build-time CUDA dependency). This module only adds the two driver
//! calls `cudarc` has no safe wrapper for, and error conversion.

pub use cudarc;
use cudarc::driver::{CudaEvent, CudaStream, sys};
use std::io;
use std::sync::Arc;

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

/// Events for marking places in one stream, used over and over.
///
/// Creating or destroying an event takes a lock in the CUDA driver, which is far
/// slower than launching a kernel when many streams do it for every image.
pub struct EventPool {
    stream: Arc<CudaStream>,
    spare: Vec<CudaEvent>,
}

impl EventPool {
    pub fn new(stream: &Arc<CudaStream>) -> Self {
        EventPool {
            stream: stream.clone(),
            spare: Vec::new(),
        }
    }

    /// An event for all the work launched on the stream so far. Only makes a new one
    /// if none have been given back.
    pub fn record(&mut self) -> io::Result<CudaEvent> {
        let event = match self.spare.pop() {
            Some(event) => event,
            None => self.stream.context().new_event(None).map_err(err)?,
        };
        event.record(&self.stream).map_err(err)?;
        Ok(event)
    }

    /// Give back an event that nobody is waiting for any more
    pub fn give_back(&mut self, event: CudaEvent) {
        self.spare.push(event);
    }
}
