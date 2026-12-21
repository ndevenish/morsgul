//! Can the NIC register (and so DMA into) GPU-resident memory on this host?
//! Tries each way of getting a buffer into HBM and calls ibv_reg_mr (or
//! ibv_reg_dmabuf_mr) on it. Registration only: no packets are received.
//!
//!   cargo run --release --example gpureg -- [netdev] [MiB]
//!
//! CUDA is reached through dlopen("libcuda.so.1"), so there is no build-time
//! CUDA dependency. Cases:
//!   host          anonymous mmap (baseline, should always work)
//!   numa-hbm      mmap + mbind to the GPU's NUMA node, ibv_reg_mr
//!   cuda-reg      cuMemAlloc, ibv_reg_mr          (needs nvidia_peermem)
//!   cuda-dmabuf   cuMemAlloc, ibv_reg_dmabuf_mr   (open driver, no peermem)
//!   cuda-vmm-dmabuf  cuMemCreate/cuMemMap allocation, ibv_reg_dmabuf_mr
use rxverbs::sys::*;
use std::ffi::{c_int, c_void, CStr};

type CuResult = c_int;
struct Cuda {
    alloc: unsafe extern "C" fn(*mut u64, usize) -> CuResult,
    free: unsafe extern "C" fn(u64) -> CuResult,
    dmabuf: unsafe extern "C" fn(*mut c_int, u64, usize, c_int, u64) -> CuResult,
    memset: unsafe extern "C" fn(u64, u8, usize) -> CuResult,
    sync: unsafe extern "C" fn() -> CuResult,
    // VMM
    gran: unsafe extern "C" fn(*mut usize, *const CuAllocProp, c_int) -> CuResult,
    create: unsafe extern "C" fn(*mut u64, usize, *const CuAllocProp, u64) -> CuResult,
    addr_reserve: unsafe extern "C" fn(*mut u64, usize, usize, u64, u64) -> CuResult,
    map: unsafe extern "C" fn(u64, usize, usize, u64, u64) -> CuResult,
    set_access: unsafe extern "C" fn(u64, usize, *const CuAccessDesc, usize) -> CuResult,
}
#[repr(C)]
struct CuAllocProp { // CUmemAllocationProp
    type_: c_int, req_handle_type: c_int, loc_type: c_int, loc_id: c_int,
    win32: *mut c_void, compression_type: u8, gpu_direct_rdma: u8, usage: u16, reserved: [u8; 4],
}
#[repr(C)]
struct CuAccessDesc { loc_type: c_int, loc_id: c_int, flags: c_int }

unsafe fn sym<T: Copy>(h: *mut c_void, name: &CStr) -> T {
    let p = unsafe { libc::dlsym(h, name.as_ptr()) };
    assert!(!p.is_null(), "missing {name:?}");
    unsafe { std::mem::transmute_copy(&p) }
}

fn ok(what: &str, r: CuResult) -> Result<(), String> {
    if r == 0 { Ok(()) } else { Err(format!("{what}: CUresult {r}")) }
}

fn report(case: &str, r: Result<String, String>) {
    match r {
        Ok(s) => println!("{case:<16} OK    {s}"),
        Err(e) => println!("{case:<16} FAIL  {e}"),
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let netdev = args.next().unwrap_or("ens3f0np0".into());
    let mib: usize = args.next().map(|s| s.parse().unwrap()).unwrap_or(64);
    let len = mib << 20;
    let dir = format!("/sys/class/net/{netdev}/device/infiniband");
    let ibdev = std::fs::read_dir(&dir).unwrap_or_else(|e| panic!("{dir}: {e}"))
        .next().expect("no RDMA device").unwrap().file_name().into_string().unwrap();
    let access = ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0 as i32;

    unsafe {
        let mut n = 0;
        let list = ibv_get_device_list(&mut n);
        let devs = std::slice::from_raw_parts(list, n as usize);
        let dev = *devs.iter().find(|&&d| CStr::from_ptr(ibv_get_device_name(d)).to_str().unwrap() == ibdev).unwrap();
        let ctx = ibv_open_device(dev);
        assert!(!ctx.is_null());
        let pd = ibv_alloc_pd(ctx);
        assert!(!pd.is_null());
        println!("device {ibdev} ({netdev}), {mib} MiB buffers");
        let mr_err = |w: &str| format!("{w}: {}", std::io::Error::last_os_error());

        // host baseline
        let rw = libc::PROT_READ | libc::PROT_WRITE;
        let mmap = |len| libc::mmap(std::ptr::null_mut(), len, rw,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE, -1, 0);
        let p = mmap(len);
        let mr = ibv_reg_mr(pd, p, len, access);
        report("host", if mr.is_null() { Err(mr_err("ibv_reg_mr")) } else {
            let s = format!("lkey {:#x}", (*mr).lkey); ibv_dereg_mr(mr); Ok(s) });

        // mbind to the GPU's NUMA node (first CPU-less node with memory)
        let node = (1..9).find(|n| {
            std::fs::read_to_string(format!("/sys/devices/system/node/node{n}/meminfo"))
                .map(|s| !s.contains("MemTotal:               0 kB") && !s.contains("MemTotal:         0 kB")).unwrap_or(false)
                && std::fs::read_to_string(format!("/sys/devices/system/node/node{n}/cpulist")).map(|s| s.trim().is_empty()).unwrap_or(false)
        });
        report("numa-hbm", (|| {
            let node = node.ok_or("no CPU-less NUMA node with memory")?;
            let p = libc::mmap(std::ptr::null_mut(), len, rw, libc::MAP_PRIVATE | libc::MAP_ANONYMOUS, -1, 0);
            let mask: u64 = 1 << node;
            if libc::syscall(libc::SYS_mbind, p, len, 2 /*MPOL_BIND*/, &mask as *const u64, 64usize, 0) != 0 {
                return Err(mr_err("mbind"));
            }
            std::ptr::write_bytes(p as *mut u8, 1, len); // fault pages in
            let mut st = vec![-1i32; len / 4096];
            let pages: Vec<*mut c_void> = (0..len / 4096).map(|i| (p as *mut u8).add(i * 4096).cast()).collect();
            libc::syscall(libc::SYS_move_pages, 0, pages.len(), pages.as_ptr(), std::ptr::null::<c_int>(), st.as_mut_ptr(), 0);
            let on = st.iter().filter(|&&s| s == node as i32).count();
            let mr = ibv_reg_mr(pd, p, len, access);
            if mr.is_null() { return Err(mr_err("ibv_reg_mr")); }
            let s = format!("node {node}: {on}/{} pages resident; lkey {:#x}", st.len(), (*mr).lkey);
            ibv_dereg_mr(mr); Ok(s)
        })());

        // CUDA
        let h = libc::dlopen(c"libcuda.so.1".as_ptr(), libc::RTLD_NOW);
        if h.is_null() { println!("no libcuda.so.1; skipping CUDA cases"); return; }
        let init: unsafe extern "C" fn(u32) -> CuResult = sym(h, c"cuInit");
        let dev_get: unsafe extern "C" fn(*mut c_int, c_int) -> CuResult = sym(h, c"cuDeviceGet");
        let ctx_retain: unsafe extern "C" fn(*mut *mut c_void, c_int) -> CuResult = sym(h, c"cuDevicePrimaryCtxRetain");
        let ctx_set: unsafe extern "C" fn(*mut c_void) -> CuResult = sym(h, c"cuCtxSetCurrent");
        let cu = Cuda {
            alloc: sym(h, c"cuMemAlloc_v2"), free: sym(h, c"cuMemFree_v2"),
            dmabuf: sym(h, c"cuMemGetHandleForAddressRange"),
            memset: sym(h, c"cuMemsetD8_v2"), sync: sym(h, c"cuCtxSynchronize"),
            gran: sym(h, c"cuMemGetAllocationGranularity"), create: sym(h, c"cuMemCreate"),
            addr_reserve: sym(h, c"cuMemAddressReserve"), map: sym(h, c"cuMemMap"),
            set_access: sym(h, c"cuMemSetAccess"),
        };
        ok("cuInit", init(0)).unwrap();
        let mut d = 0; ok("cuDeviceGet", dev_get(&mut d, 0)).unwrap();
        let mut c = std::ptr::null_mut(); ok("ctx", ctx_retain(&mut c, d)).unwrap();
        ok("setctx", ctx_set(c)).unwrap();

        let dmabuf_reg = |ptr: u64, len: usize| -> Result<String, String> {
            let mut fd = -1;
            // CU_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD = 1
            ok("cuMemGetHandleForAddressRange", (cu.dmabuf)(&mut fd, ptr, len, 1, 0))?;
            let mr = ibv_reg_dmabuf_mr(pd, 0, len, ptr, fd, access);
            let r = if mr.is_null() { Err(mr_err("ibv_reg_dmabuf_mr")) } else {
                let s = format!("fd {fd}, lkey {:#x}", (*mr).lkey); ibv_dereg_mr(mr); Ok(s) };
            libc::close(fd);
            r
        };

        report("cuda-reg", (|| {
            let mut p = 0u64; ok("cuMemAlloc", (cu.alloc)(&mut p, len))?;
            ok("memset", (cu.memset)(p, 0, len))?; ok("sync", (cu.sync)())?;
            let mr = ibv_reg_mr(pd, p as *mut c_void, len, access);
            let r = if mr.is_null() { Err(mr_err("ibv_reg_mr (is nvidia_peermem loaded?)")) } else {
                let s = format!("devptr {p:#x}, lkey {:#x}", (*mr).lkey); ibv_dereg_mr(mr); Ok(s) };
            (cu.free)(p); r
        })());

        report("cuda-dmabuf", (|| {
            let mut p = 0u64; ok("cuMemAlloc", (cu.alloc)(&mut p, len))?;
            let r = dmabuf_reg(p, len);
            (cu.free)(p); r
        })());

        report("cuda-vmm-dmabuf", (|| {
            let prop = CuAllocProp { type_: 1 /*PINNED*/, req_handle_type: 1 /*POSIX_FD*/, loc_type: 1 /*DEVICE*/,
                loc_id: d, win32: std::ptr::null_mut(), compression_type: 0, gpu_direct_rdma: 1, usage: 0, reserved: [0; 4] };
            let mut g = 0; ok("granularity", (cu.gran)(&mut g, &prop, 0))?;
            let sz = len.div_ceil(g) * g;
            let mut hdl = 0u64; ok("cuMemCreate", (cu.create)(&mut hdl, sz, &prop, 0))?;
            let mut va = 0u64; ok("reserve", (cu.addr_reserve)(&mut va, sz, 0, 0, 0))?;
            ok("cuMemMap", (cu.map)(va, sz, 0, hdl, 0))?;
            let acc = CuAccessDesc { loc_type: 1, loc_id: d, flags: 3 };
            ok("set_access", (cu.set_access)(va, sz, &acc, 1))?;
            dmabuf_reg(va, sz)
        })());
    }
}
