//! Minimal CUDA driver API access through dlopen("libcuda.so.1"): no build-time
//! CUDA dependency. Only what the GPU-resident receive ring and gpu-bench need.
//! Uses the device's primary context, made current per thread by `set_current`.

use std::ffi::{CStr, c_int, c_void};
use std::io;
use std::sync::OnceLock;

type Res = c_int;

macro_rules! driver {
    ($($field:ident = $sym:literal ($($arg:ty),*);)*) => {
        struct Fns { $($field: unsafe extern "C" fn($($arg),*) -> Res,)* }
        impl Fns {
            unsafe fn load(h: *mut c_void) -> io::Result<Fns> {
                Ok(Fns { $($field: {
                    let p = unsafe { libc::dlsym(h, concat!($sym, "\0").as_ptr().cast()) };
                    if p.is_null() { return Err(io::Error::other(concat!("libcuda: missing ", $sym))); }
                    unsafe { std::mem::transmute::<*mut c_void, unsafe extern "C" fn($($arg),*) -> Res>(p) }
                },)* })
            }
        }
    };
}

driver! {
    init = "cuInit"(u32);
    device_get = "cuDeviceGet"(*mut c_int, c_int);
    ctx_retain = "cuDevicePrimaryCtxRetain"(*mut *mut c_void, c_int);
    ctx_set = "cuCtxSetCurrent"(*mut c_void);
    err_str = "cuGetErrorString"(c_int, *mut *const std::ffi::c_char);
    mem_alloc = "cuMemAlloc_v2"(*mut u64, usize);
    mem_free = "cuMemFree_v2"(u64);
    dmabuf = "cuMemGetHandleForAddressRange"(*mut c_int, u64, usize, c_int, u64);
    memset8 = "cuMemsetD8_v2"(u64, u8, usize);
    htod = "cuMemcpyHtoD_v2"(u64, *const c_void, usize);
    dtoh = "cuMemcpyDtoH_v2"(*mut c_void, u64, usize);
    htod_async = "cuMemcpyHtoDAsync_v2"(u64, *const c_void, usize, *mut c_void);
    ptr_attr = "cuPointerGetAttribute"(*mut c_void, c_int, u64);
    ctx_sync = "cuCtxSynchronize"();
    stream_create = "cuStreamCreate"(*mut *mut c_void, u32);
    stream_sync = "cuStreamSynchronize"(*mut c_void);
    stream_wait = "cuStreamWaitEvent"(*mut c_void, *mut c_void, u32);
    event_create = "cuEventCreate"(*mut *mut c_void, u32);
    event_record = "cuEventRecord"(*mut c_void, *mut c_void);
    module_load = "cuModuleLoadData"(*mut *mut c_void, *const c_void);
    module_func = "cuModuleGetFunction"(*mut *mut c_void, *mut c_void, *const std::ffi::c_char);
    launch = "cuLaunchKernel"(*mut c_void, u32, u32, u32, u32, u32, u32, u32, *mut c_void, *mut *mut c_void, *mut *mut c_void);
}

pub struct Cuda {
    f: Fns,
    ctx: usize,
}

/// A CUDA stream or event or kernel handle
#[derive(Clone, Copy)]
pub struct Handle(*mut c_void);
// SAFETY: driver handles may be used from any thread that has the context current
unsafe impl Send for Handle {}
unsafe impl Sync for Handle {}
impl Handle {
    pub const NULL: Handle = Handle(std::ptr::null_mut());
}

static CUDA: OnceLock<Result<Cuda, String>> = OnceLock::new();

/// Initialise CUDA (once) and return the driver
pub fn cuda() -> io::Result<&'static Cuda> {
    CUDA.get_or_init(|| unsafe {
        let h = libc::dlopen(c"libcuda.so.1".as_ptr(), libc::RTLD_NOW);
        if h.is_null() {
            return Err("cannot load libcuda.so.1".to_string());
        }
        let f = Fns::load(h).map_err(|e| e.to_string())?;
        let chk = |what: &str, r: Res| if r == 0 { Ok(()) } else { Err(format!("{what}: CUresult {r}")) };
        chk("cuInit", (f.init)(0))?;
        let mut dev = 0;
        chk("cuDeviceGet", (f.device_get)(&mut dev, 0))?;
        let mut ctx = std::ptr::null_mut();
        chk("cuDevicePrimaryCtxRetain", (f.ctx_retain)(&mut ctx, dev))?;
        Ok(Cuda { f, ctx: ctx as usize })
    })
    .as_ref()
    .map_err(|e| io::Error::other(e.clone()))
}

impl Cuda {
    fn chk(&self, what: &str, r: Res) -> io::Result<()> {
        if r == 0 {
            return Ok(());
        }
        let mut p: *const std::ffi::c_char = std::ptr::null();
        unsafe { (self.f.err_str)(r, &mut p) };
        let s = if p.is_null() { String::new() } else { unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned() };
        Err(io::Error::other(format!("{what}: {s} (CUresult {r})")))
    }

    /// Make the primary context current on this thread (call on every thread
    /// that uses CUDA)
    pub fn set_current(&self) -> io::Result<()> {
        self.chk("cuCtxSetCurrent", unsafe { (self.f.ctx_set)(self.ctx as *mut c_void) })
    }
    pub fn alloc(&self, bytes: usize) -> io::Result<u64> {
        let mut p = 0;
        self.chk("cuMemAlloc", unsafe { (self.f.mem_alloc)(&mut p, bytes) })?;
        Ok(p)
    }
    pub fn free(&self, p: u64) {
        unsafe { (self.f.mem_free)(p) };
    }
    /// dma-buf file descriptor for a device allocation, for `ibv_reg_dmabuf_mr`
    pub fn dmabuf_fd(&self, ptr: u64, len: usize) -> io::Result<i32> {
        let mut fd = -1;
        // CU_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD = 1
        self.chk("cuMemGetHandleForAddressRange", unsafe { (self.f.dmabuf)(&mut fd, ptr, len, 1, 0) })?;
        Ok(fd)
    }
    pub fn memset8(&self, ptr: u64, v: u8, len: usize) -> io::Result<()> {
        self.chk("cuMemsetD8", unsafe { (self.f.memset8)(ptr, v, len) })
    }
    pub fn htod(&self, dst: u64, src: &[u8]) -> io::Result<()> {
        self.chk("cuMemcpyHtoD", unsafe { (self.f.htod)(dst, src.as_ptr().cast(), src.len()) })
    }
    pub fn dtoh(&self, dst: &mut [u8], src: u64) -> io::Result<()> {
        self.chk("cuMemcpyDtoH", unsafe { (self.f.dtoh)(dst.as_mut_ptr().cast(), src, dst.len()) })
    }
    /// # Safety
    /// `src` must stay valid until the stream has run the copy
    pub unsafe fn htod_async(&self, dst: u64, src: *const u8, len: usize, s: Handle) -> io::Result<()> {
        self.chk("cuMemcpyHtoDAsync", unsafe { (self.f.htod_async)(dst, src.cast(), len, s.0) })
    }
    /// Is `ptr` device memory (CU_MEMORYTYPE_DEVICE) as far as the driver knows?
    pub fn is_device_memory(&self, ptr: u64) -> bool {
        let mut t: c_int = 0;
        // CU_POINTER_ATTRIBUTE_MEMORY_TYPE = 2, CU_MEMORYTYPE_DEVICE = 2
        let r = unsafe { (self.f.ptr_attr)((&mut t as *mut c_int).cast(), 2, ptr) };
        r == 0 && t == 2
    }
    pub fn sync(&self) -> io::Result<()> {
        self.chk("cuCtxSynchronize", unsafe { (self.f.ctx_sync)() })
    }
    pub fn stream(&self) -> io::Result<Handle> {
        let mut s = std::ptr::null_mut();
        self.chk("cuStreamCreate", unsafe { (self.f.stream_create)(&mut s, 1) })?; // non-blocking
        Ok(Handle(s))
    }
    pub fn stream_sync(&self, s: Handle) -> io::Result<()> {
        self.chk("cuStreamSynchronize", unsafe { (self.f.stream_sync)(s.0) })
    }
    pub fn stream_wait(&self, s: Handle, e: Handle) -> io::Result<()> {
        self.chk("cuStreamWaitEvent", unsafe { (self.f.stream_wait)(s.0, e.0, 0) })
    }
    pub fn event(&self) -> io::Result<Handle> {
        let mut e = std::ptr::null_mut();
        self.chk("cuEventCreate", unsafe { (self.f.event_create)(&mut e, 2) })?; // disable timing
        Ok(Handle(e))
    }
    pub fn event_record(&self, e: Handle, s: Handle) -> io::Result<()> {
        self.chk("cuEventRecord", unsafe { (self.f.event_record)(e.0, s.0) })
    }
    /// Load PTX text and look up a kernel
    pub fn kernel(&self, ptx: &str, name: &CStr) -> io::Result<Handle> {
        let src = std::ffi::CString::new(ptx).map_err(io::Error::other)?;
        let mut m = std::ptr::null_mut();
        self.chk("cuModuleLoadData", unsafe { (self.f.module_load)(&mut m, src.as_ptr().cast()) })?;
        let mut k = std::ptr::null_mut();
        self.chk("cuModuleGetFunction", unsafe { (self.f.module_func)(&mut k, m, name.as_ptr()) })?;
        Ok(Handle(k))
    }
    /// Launch `k` on stream `s`. `args` are pointers to each argument value.
    ///
    /// # Safety
    /// `args` must match the kernel's parameter list
    pub unsafe fn launch(&self, k: Handle, grid: (u32, u32), block: u32, s: Handle, args: &mut [*mut c_void]) -> io::Result<()> {
        self.chk("cuLaunchKernel", unsafe {
            (self.f.launch)(k.0, grid.0, grid.1, 1, block, 1, 1, 0, s.0, args.as_mut_ptr(), std::ptr::null_mut())
        })
    }
}
