//! Can the NIC register (and so DMA into) GPU-resident memory on this host?
//! Tries each way of getting a buffer into HBM and calls ibv_reg_mr (or
//! ibv_reg_dmabuf_mr) on it. Registration only: no packets are received.
//!
//!   cargo run --release --example gpureg -- [netdev] [MiB]
//!
//! CUDA goes through the `cudarc` crate (libcuda is dlopened). Cases:
//!   host          anonymous mmap (baseline, should always work)
//!   numa-hbm      mmap + mbind to the GPU's NUMA node, ibv_reg_mr
//!   cuda-reg      cuMemAlloc, ibv_reg_mr          (needs nvidia_peermem)
//!   cuda-pool-dmabuf   cudarc CudaSlice (cuMemAllocAsync), ibv_reg_dmabuf_mr, 4 held at once
//!   cuda-sync-dmabuf   cuMemAlloc, ibv_reg_dmabuf_mr   (open driver, no peermem)
//!   cuda-vmm-dmabuf  cuMemCreate/cuMemMap allocation, ibv_reg_dmabuf_mr
use rxverbs::cuda::cudarc::driver::{CudaContext, DevicePtr, result as cu_result, sys};
use rxverbs::cuda::{dmabuf_fd, err};
use rxverbs::sys::*;
use std::ffi::{CStr, c_int, c_void};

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
    let ibdev = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{dir}: {e}"))
        .next()
        .expect("no RDMA device")
        .unwrap()
        .file_name()
        .into_string()
        .unwrap();
    let access = ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0 as i32;

    unsafe {
        let mut n = 0;
        let list = ibv_get_device_list(&mut n);
        let devs = std::slice::from_raw_parts(list, n as usize);
        let dev = *devs
            .iter()
            .find(|&&d| CStr::from_ptr(ibv_get_device_name(d)).to_str().unwrap() == ibdev)
            .unwrap();
        let ctx = ibv_open_device(dev);
        assert!(!ctx.is_null());
        let pd = ibv_alloc_pd(ctx);
        assert!(!pd.is_null());
        println!("device {ibdev} ({netdev}), {mib} MiB buffers");
        let mr_err = |w: &str| format!("{w}: {}", std::io::Error::last_os_error());

        // host baseline
        let rw = libc::PROT_READ | libc::PROT_WRITE;
        let mmap = |len| {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                rw,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
                -1,
                0,
            )
        };
        let p = mmap(len);
        let mr = ibv_reg_mr(pd, p, len, access);
        report(
            "host",
            if mr.is_null() {
                Err(mr_err("ibv_reg_mr"))
            } else {
                let s = format!("lkey {:#x}", (*mr).lkey);
                ibv_dereg_mr(mr);
                Ok(s)
            },
        );

        // mbind to the GPU's NUMA node (first CPU-less node with memory)
        let node = (1..9).find(|n| {
            std::fs::read_to_string(format!("/sys/devices/system/node/node{n}/meminfo"))
                .map(|s| {
                    !s.contains("MemTotal:               0 kB")
                        && !s.contains("MemTotal:         0 kB")
                })
                .unwrap_or(false)
                && std::fs::read_to_string(format!("/sys/devices/system/node/node{n}/cpulist"))
                    .map(|s| s.trim().is_empty())
                    .unwrap_or(false)
        });
        report(
            "numa-hbm",
            (|| {
                let node = node.ok_or("no CPU-less NUMA node with memory")?;
                let p = libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    rw,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                );
                let mask: u64 = 1 << node;
                if libc::syscall(
                    libc::SYS_mbind,
                    p,
                    len,
                    2, /*MPOL_BIND*/
                    &mask as *const u64,
                    64usize,
                    0,
                ) != 0
                {
                    return Err(mr_err("mbind"));
                }
                std::ptr::write_bytes(p as *mut u8, 1, len); // fault pages in
                let mut st = vec![-1i32; len / 4096];
                let pages: Vec<*mut c_void> = (0..len / 4096)
                    .map(|i| (p as *mut u8).add(i * 4096).cast())
                    .collect();
                libc::syscall(
                    libc::SYS_move_pages,
                    0,
                    pages.len(),
                    pages.as_ptr(),
                    std::ptr::null::<c_int>(),
                    st.as_mut_ptr(),
                    0,
                );
                let on = st.iter().filter(|&&s| s == node).count();
                let mr = ibv_reg_mr(pd, p, len, access);
                if mr.is_null() {
                    return Err(mr_err("ibv_reg_mr"));
                }
                let s = format!(
                    "node {node}: {on}/{} pages resident; lkey {:#x}",
                    st.len(),
                    (*mr).lkey
                );
                ibv_dereg_mr(mr);
                Ok(s)
            })(),
        );

        // CUDA
        let cctx = match CudaContext::new(0) {
            Ok(c) => c,
            Err(e) => {
                println!("CUDA unavailable ({e}); skipping CUDA cases");
                return;
            }
        };
        let stream = cctx.default_stream();

        let dmabuf_reg = |ptr: u64, len: usize| -> Result<String, String> {
            let fd = dmabuf_fd(ptr, len).map_err(|e| e.to_string())?;
            let mr = ibv_reg_dmabuf_mr(pd, 0, len, ptr, fd, access);
            let r = if mr.is_null() {
                Err(mr_err("ibv_reg_dmabuf_mr"))
            } else {
                let s = format!("fd {fd}, lkey {:#x}", (*mr).lkey);
                ibv_dereg_mr(mr);
                Ok(s)
            };
            libc::close(fd);
            r
        };

        report(
            "cuda-reg",
            (|| {
                let buf = stream
                    .alloc_zeros::<u8>(len)
                    .map_err(|e| err(e).to_string())?;
                let (p, g) = buf.device_ptr(&stream);
                let mr = ibv_reg_mr(pd, p as *mut c_void, len, access);
                drop(g);
                if mr.is_null() {
                    Err(mr_err("ibv_reg_mr (is nvidia_peermem loaded?)"))
                } else {
                    let s = format!("devptr {p:#x}, lkey {:#x}", (*mr).lkey);
                    ibv_dereg_mr(mr);
                    Ok(s)
                }
            })(),
        );

        report(
            "cuda-pool-dmabuf",
            (|| {
                // cudarc's safe `CudaSlice` uses cuMemAllocAsync (stream-ordered pool).
                // The CUDA docs only list cuMemAlloc and cuMemAddressReserve+cuMemMap as
                // dma-buf sources, and in practice only some pool allocations export:
                // try several allocations held at once.
                let mut keep = Vec::new();
                let mut results = Vec::new();
                for _ in 0..4 {
                    let buf = stream
                        .alloc_zeros::<u8>(len)
                        .map_err(|e| err(e).to_string())?;
                    let (p, g) = buf.device_ptr(&stream);
                    results.push(if dmabuf_reg(p, len).is_ok() {
                        "OK"
                    } else {
                        "FAIL"
                    });
                    drop(g);
                    keep.push(buf);
                }
                let line = format!("4 allocations held at once: {}", results.join(" "));
                if results.contains(&"FAIL") {
                    Err(line)
                } else {
                    Ok(line)
                }
            })(),
        );

        report(
            "cuda-sync-dmabuf",
            (|| {
                // plain cuMemAlloc
                let p = cu_result::malloc_sync(len).map_err(|e| err(e).to_string())?;
                let r = dmabuf_reg(p, len);
                cu_result::free_sync(p).map_err(|e| err(e).to_string())?;
                r
            })(),
        );

        report(
            "cuda-vmm-dmabuf",
            (|| {
                let ck = |what: &str, r: sys::CUresult| {
                    if r == sys::CUresult::CUDA_SUCCESS {
                        Ok(())
                    } else {
                        Err(format!("{what}: {r:?}"))
                    }
                };
                let mut prop: sys::CUmemAllocationProp = std::mem::zeroed();
                prop.type_ = sys::CUmemAllocationType::CU_MEM_ALLOCATION_TYPE_PINNED;
                prop.requestedHandleTypes =
                    sys::CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR;
                prop.location.type_ = sys::CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE;
                prop.location.id = 0;
                prop.allocFlags.gpuDirectRDMACapable = 1;
                let mut g = 0usize;
                ck(
                    "granularity",
                    sys::cuMemGetAllocationGranularity(
                        &mut g,
                        &prop,
                        sys::CUmemAllocationGranularity_flags::CU_MEM_ALLOC_GRANULARITY_MINIMUM,
                    ),
                )?;
                let sz = len.div_ceil(g) * g;
                let mut hdl = 0u64;
                ck("cuMemCreate", sys::cuMemCreate(&mut hdl, sz, &prop, 0))?;
                let mut va = 0u64;
                ck("reserve", sys::cuMemAddressReserve(&mut va, sz, 0, 0, 0))?;
                ck("cuMemMap", sys::cuMemMap(va, sz, 0, hdl, 0))?;
                let mut acc: sys::CUmemAccessDesc = std::mem::zeroed();
                acc.location.type_ = sys::CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE;
                acc.location.id = 0;
                acc.flags = sys::CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
                ck("set_access", sys::cuMemSetAccess(va, sz, &acc, 1))?;
                dmabuf_reg(va, sz)
            })(),
        );
    }
}
