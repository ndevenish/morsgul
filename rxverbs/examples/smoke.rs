//! Open the RDMA device behind a netdev, allocate a PD and CQ, register a
//! buffer and query the port. Needs no root (raw QPs do, and are not created).
//!
//!   cargo run --example smoke -- ens3f0np0
use rxverbs::sys::*;
use std::ffi::CStr;

fn main() {
    let netdev = std::env::args().nth(1).unwrap_or("ens3f0np0".into());
    let dir = format!("/sys/class/net/{netdev}/device/infiniband");
    let ibdev = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{dir}: {e}"))
        .next()
        .expect("no RDMA device")
        .unwrap()
        .file_name()
        .into_string()
        .unwrap();
    unsafe {
        let mut n = 0;
        let list = ibv_get_device_list(&mut n);
        assert!(!list.is_null(), "ibv_get_device_list failed");
        let devs = std::slice::from_raw_parts(list, n as usize);
        let dev = *devs
            .iter()
            .find(|&&d| CStr::from_ptr(ibv_get_device_name(d)).to_str().unwrap() == ibdev)
            .expect("device not listed");
        let ctx = ibv_open_device(dev);
        ibv_free_device_list(list);
        assert!(!ctx.is_null(), "ibv_open_device");
        let mut pattr: ibv_port_attr = std::mem::zeroed();
        assert_eq!(ibv_query_port(ctx, 1, &mut pattr), 0);
        let pd = ibv_alloc_pd(ctx);
        assert!(!pd.is_null(), "ibv_alloc_pd");
        let cq = ibv_create_cq(ctx, 4096, std::ptr::null_mut(), std::ptr::null_mut(), 0);
        assert!(!cq.is_null(), "ibv_create_cq");
        let mut buf = vec![0u8; 64 << 20];
        let mr = ibv_reg_mr(
            pd,
            buf.as_mut_ptr().cast(),
            buf.len(),
            ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0 as i32,
        );
        assert!(
            !mr.is_null(),
            "ibv_reg_mr: {}",
            std::io::Error::last_os_error()
        );
        let mut wc: [ibv_wc; 4] = std::mem::zeroed();
        let polled = ibv_poll_cq(cq, 4, wc.as_mut_ptr());
        println!(
            "{netdev} -> {ibdev}: port state {} link_layer {} active_mtu {}; pd/cq ok; \
                  registered {} MiB (lkey {:#x}); poll_cq on empty CQ -> {polled}",
            pattr.state,
            pattr.link_layer,
            pattr.active_mtu,
            buf.len() >> 20,
            (*mr).lkey
        );
        ibv_dereg_mr(mr);
        ibv_destroy_cq(cq);
        ibv_dealloc_pd(pd);
        ibv_close_device(ctx);
    }
}
