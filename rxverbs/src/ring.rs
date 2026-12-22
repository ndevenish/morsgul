//! A receive ring backed by an rdma-core raw-packet queue pair.
//!
//! Port of `rxproto/src/rdma_ring.cpp`. Every packet is split by the NIC into
//! two buffers:
//!   * a small header buffer (Ethernet + IP + UDP + SLS header), and
//!   * a PAYLOAD_BYTES payload buffer: one slot of a big ring.
//!
//! Receive work requests are posted in slot order, and the NIC consumes them
//! strictly in order, so the k-th packet to arrive lands in slot k. With
//! `mirrored` the payload ring is mapped twice back to back, so a run of slots
//! that crosses the end of the ring is still contiguous in memory.
//!
//! Background for the verbs calls (each is also commented where it is used):
//! a *work request* (WR) posted to a queue pair's receive queue says "put the
//! next packet here"; when the NIC has done so it writes a *work completion*
//! (WC) to the completion queue (CQ), which we poll. Man pages: `man ibv_<name>`.

use std::ffi::CStr;
use std::io;
use std::ptr::{self, null_mut};

use crate::cuda::cudarc::driver::{CudaContext, CudaSlice, result as cu_result};
use rdma_mummy_sys::*;
use rxring::header::{
    ETH_IP_UDP_BYTES, PACKETS_PER_FRAME, PAYLOAD_BYTES, SPLIT_OFFSET, SlsDetectorHeader,
    WIRE_PACKET_BYTES,
};
use rxring::{PacketRing, SlotSource};

/// Bytes between consecutive header buffers. The first scatter entry starts 6
/// bytes in, so the 48-byte SLS header (at +42 within the packet) lands
/// 16-byte aligned and can be borrowed as a `&SlsDetectorHeader`.
const HEADER_STRIDE: usize = 128;
const HEADER_SGE_OFFSET: usize = 6;
const SLS_HEADER_OFFSET: usize = HEADER_SGE_OFFSET + ETH_IP_UDP_BYTES;
const _: () = assert!(SLS_HEADER_OFFSET.is_multiple_of(16));
const _: () = assert!(HEADER_SGE_OFFSET + SPLIT_OFFSET <= HEADER_STRIDE);

/// Work requests posted per `ibv_post_recv` call
const POST_BATCH: usize = 32;
/// Completions collected per `ibv_poll_cq` call
pub const POLL_BATCH: usize = 64;

#[derive(Debug, Clone)]
pub struct RdmaConfig {
    /// Network interface to receive on, e.g. "ens3f0np0"
    pub netdev: String,
    /// UDP destination port to steer to this ring
    pub udp_port: u16,
    /// Number of posted slots. Multiple of 8 (so the ring is page-aligned).
    pub slots: usize,
    pub mirrored: bool,
    /// Bind the payload ring's pages to this NUMA node before registering.
    /// Headers always stay in ordinary host memory. NOTE: on the GH200 this does
    /// not put the ring in HBM: registering pins the pages, which migrates them
    /// off the HBM node. Use `payload_cuda` for a ring in GPU memory.
    pub payload_node: Option<u32>,
    /// Allocate the payload ring with `cuMemAlloc` (GPU memory) and register it
    /// with the NIC as a dma-buf, so packets land directly in HBM. Implies
    /// `mirrored = false`. The CPU cannot read the payload: use
    /// `payload_device_ptr` and read it on the GPU (or `cuMemcpyDtoH`); the
    /// `SlotSource` payload accessors panic. Headers stay in host memory.
    pub payload_cuda: bool,
    /// Allow sleeping until packets arrive, with `arm` and `wait`. The NIC then
    /// interrupts the CPU, but only for a ring that is armed.
    pub can_sleep: bool,
}

/// With `can_sleep`: interrupt after this many packets, or this many microseconds if
/// fewer arrive
const WAKE_PACKETS: u16 = 64;
const WAKE_MICROSECONDS: u16 = 100;

impl Default for RdmaConfig {
    fn default() -> Self {
        RdmaConfig {
            netdev: String::new(),
            udp_port: 40000,
            slots: 2048,
            mirrored: true,
            payload_node: None,
            payload_cuda: false,
            can_sleep: false,
        }
    }
}

/// An error with what we were doing, and the OS error behind it
fn os_err(what: impl std::fmt::Display) -> io::Error {
    let e = io::Error::last_os_error();
    io::Error::new(e.kind(), format!("{what}: {e}"))
}

/// Error from a verbs call that returns its errno rather than setting it
fn rc_err(what: impl std::fmt::Display, rc: i32) -> io::Error {
    let e = io::Error::from_raw_os_error(rc);
    io::Error::new(e.kind(), format!("{what}: {e}"))
}

/// The RDMA device (e.g. mlx5_0) behind a network interface
fn ibdev_for_netdev(netdev: &str) -> io::Result<String> {
    let path = format!("/sys/class/net/{netdev}/device/infiniband");
    std::fs::read_dir(&path)
        .map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("no RDMA device for {netdev} ({path}): {e}"),
            )
        })?
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .find(|n| !n.starts_with('.'))
        .ok_or_else(|| io::Error::other(format!("no RDMA device listed under {path}")))
}

fn mac_of(netdev: &str) -> io::Result<[u8; 6]> {
    let s = std::fs::read_to_string(format!("/sys/class/net/{netdev}/address"))?;
    let bytes: Vec<u8> = s
        .trim()
        .split(':')
        .map(|b| u8::from_str_radix(b, 16))
        .collect::<Result<_, _>>()
        .map_err(|_| io::Error::other(format!("cannot parse MAC address of {netdev}: {s:?}")))?;
    bytes
        .try_into()
        .map_err(|_| io::Error::other(format!("MAC address of {netdev} is not 6 bytes: {s:?}")))
}

/// Flow rule: Ethernet destination MAC, any IPv4, UDP destination port.
///
/// `ibv_create_flow` takes an `ibv_flow_attr` immediately followed by its
/// specs in the same buffer. Every member here has size a multiple of 4 and
/// alignment 4, so `repr(C)` lays them out back to back, exactly like the
/// C++ `__attribute__((packed))` struct.
#[repr(C)]
struct FlowRule {
    attr: ibv_flow_attr,
    eth: ibv_flow_spec_eth,
    ipv4: ibv_flow_spec_ipv4,
    udp: ibv_flow_spec_tcp_udp,
}
const _: () = assert!(
    size_of::<FlowRule>()
        == size_of::<ibv_flow_attr>()
            + size_of::<ibv_flow_spec_eth>()
            + size_of::<ibv_flow_spec_ipv4>()
            + size_of::<ibv_flow_spec_tcp_udp>()
);

/// Receive ring on one UDP port. Not `Send`: create it on the thread that
/// polls it.
pub struct RdmaRing {
    slots: usize,
    mirrored: bool,
    payload_node: Option<u32>,
    payload_cuda: bool,
    device_name: String,

    ctx: *mut ibv_context,
    pd: *mut ibv_pd,
    /// With `can_sleep`: where the NIC's interrupts are reported
    channel: *mut ibv_comp_channel,
    cq: *mut ibv_cq,
    qp: *mut ibv_qp,
    flow: *mut ibv_flow,
    payload_mr: *mut ibv_mr,
    header_mr: *mut ibv_mr,

    /// With `payload_cuda`: owns the GPU allocation at `payload_base` (and keeps its
    /// context alive). Declared so it is dropped after `Drop::drop` has deregistered
    /// the memory regions that use it.
    cuda_buf: Option<CudaSlice<u8>>,
    payload_base: *mut u8,
    payload_map_len: usize,
    payload_fd: i32,
    header_base: *mut u8,
    header_map_len: usize,

    posted: u64,
    polled: u64,
    released: u64,
    wrong_size: u64,
    /// A repost failure in `release`, reported by the next `poll`
    deferred_error: Option<io::Error>,
}

impl RdmaRing {
    /// Needs root or CAP_NET_RAW (for the raw-packet queue pair).
    pub fn new(cfg: &RdmaConfig) -> io::Result<Self> {
        if !cfg.slots.is_multiple_of(8) || cfg.slots < PACKETS_PER_FRAME {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "slots must be a multiple of 8 and at least 64",
            ));
        }
        // Built up field by field: if any step fails, dropping `r` releases
        // whatever was created so far.
        let mut r = RdmaRing {
            slots: cfg.slots,
            mirrored: cfg.mirrored && !cfg.payload_cuda,
            payload_node: cfg.payload_node,
            payload_cuda: cfg.payload_cuda,
            device_name: ibdev_for_netdev(&cfg.netdev)?,
            ctx: null_mut(),
            pd: null_mut(),
            cq: null_mut(),
            qp: null_mut(),
            flow: null_mut(),
            channel: null_mut(),
            payload_mr: null_mut(),
            header_mr: null_mut(),
            cuda_buf: None,
            payload_base: null_mut(),
            payload_map_len: 0,
            payload_fd: -1,
            header_base: null_mut(),
            header_map_len: 0,
            posted: 0,
            polled: 0,
            released: 0,
            wrong_size: 0,
            deferred_error: None,
        };
        let mac = mac_of(&cfg.netdev)?;
        unsafe {
            r.open_device(cfg)?;
            r.map_memory()?;
            r.create_queue_pair()?;
            r.create_flow(&mac, cfg.udp_port)?;
        }
        Ok(r)
    }

    /// Device context, protection domain and completion queue
    unsafe fn open_device(&mut self, cfg: &RdmaConfig) -> io::Result<()> {
        unsafe {
            // ibv_get_device_list: every RDMA device on the host
            let mut num = 0;
            let list = ibv_get_device_list(&mut num);
            if list.is_null() {
                return Err(os_err("ibv_get_device_list"));
            }
            for &dev in std::slice::from_raw_parts(list, num as usize) {
                // ibv_get_device_name: e.g. "mlx5_0"
                if CStr::from_ptr(ibv_get_device_name(dev)).to_bytes()
                    == self.device_name.as_bytes()
                {
                    // ibv_open_device: a context for issuing verbs to the device
                    self.ctx = ibv_open_device(dev);
                }
            }
            ibv_free_device_list(list);
            if self.ctx.is_null() {
                return Err(os_err(format!("ibv_open_device {}", self.device_name)));
            }
            // ibv_alloc_pd: protection domain, which ties memory registrations
            // to the queue pairs allowed to use them
            self.pd = ibv_alloc_pd(self.ctx);
            if self.pd.is_null() {
                return Err(os_err("ibv_alloc_pd"));
            }
            // ibv_create_cq: completion queue with room for one completion per
            // slot. Only has a completion channel if we want to sleep on it.
            let mut vector = 0;
            if cfg.can_sleep {
                // ibv_create_comp_channel: a file descriptor that becomes readable
                // when an armed completion queue gets a completion
                self.channel = ibv_create_comp_channel(self.ctx);
                if self.channel.is_null() {
                    return Err(os_err("ibv_create_comp_channel"));
                }
                // Each vector is an interrupt, usually sent to its own core
                vector = cfg.udp_port as i32 % (*self.ctx).num_comp_vectors.max(1);
            }
            self.cq = ibv_create_cq(
                self.ctx,
                self.slots as i32,
                null_mut(),
                self.channel,
                vector,
            );
            if self.cq.is_null() {
                return Err(os_err("ibv_create_cq"));
            }
            if cfg.can_sleep {
                // ibv_modify_cq: here, not to interrupt for every packet
                let mut attr = ibv_modify_cq_attr {
                    attr_mask: ibv_cq_attr_mask::IBV_CQ_ATTR_MODERATE.0,
                    moderate: ibv_moderate_cq {
                        cq_count: WAKE_PACKETS,
                        cq_period: WAKE_MICROSECONDS,
                    },
                };
                let rc = ibv_modify_cq(self.cq, &mut attr);
                if rc != 0 {
                    return Err(rc_err("ibv_modify_cq", rc));
                }
            }
        }
        Ok(())
    }

    /// Payload ring (optionally mapped twice) and header ring, registered with
    /// the NIC
    unsafe fn map_memory(&mut self) -> io::Result<()> {
        let ring_bytes = self.slots * PAYLOAD_BYTES;
        let rw = libc::PROT_READ | libc::PROT_WRITE;
        unsafe {
            if self.payload_cuda {
                use crate::cuda::err;
                let ctx = CudaContext::new(0).map_err(err)?;
                ctx.bind_to_thread().map_err(err)?;
                self.payload_map_len = ring_bytes;
                // Plain cuMemAlloc, not `stream.alloc`: that uses the stream-ordered
                // pool (cuMemAllocAsync), which is not a supported dma-buf source.
                // Only pool allocations that start a physical chunk export; the
                // others fail with CUDA_ERROR_INVALID_VALUE (see gpureg,
                // "cuda-pool-dmabuf"). The pointer is wrapped in a `CudaSlice` so it
                // is freed on drop; that frees it with cuMemFreeAsync, which NVIDIA
                // documents for cudaMalloc memory (runtime API) but not explicitly
                // for cuMemAlloc. tests/cudarc_free_semantics.rs guards it.
                let dptr = cu_result::malloc_sync(ring_bytes).map_err(err)?;
                let buf = ctx
                    .default_stream()
                    .upgrade_device_ptr::<u8>(dptr, ring_bytes);
                self.payload_base = dptr as *mut u8;
                self.cuda_buf = Some(buf);
                // Sentinel, so a slot the NIC never wrote cannot match the pattern
                cu_result::memset_d8_sync(dptr, 0xEE, ring_bytes).map_err(err)?;
            } else if self.mirrored {
                // One memfd mapped at two adjacent addresses: slot s and slot
                // s + slots are the same memory.
                self.payload_fd = libc::memfd_create(c"rxproto-ring".as_ptr(), libc::MFD_CLOEXEC);
                if self.payload_fd < 0
                    || libc::ftruncate(self.payload_fd, ring_bytes as libc::off_t) != 0
                {
                    return Err(os_err("memfd ring"));
                }
                self.payload_map_len = 2 * ring_bytes;
                // Reserve the whole range first, so both halves are adjacent
                let base = libc::mmap(
                    ptr::null_mut(),
                    self.payload_map_len,
                    libc::PROT_NONE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                );
                if base == libc::MAP_FAILED {
                    return Err(os_err("mmap reserve"));
                }
                self.payload_base = base.cast();
                for half in 0..2 {
                    let r = libc::mmap(
                        self.payload_base.add(half * ring_bytes).cast(),
                        ring_bytes,
                        rw,
                        libc::MAP_SHARED | libc::MAP_FIXED,
                        self.payload_fd,
                        0,
                    );
                    if r == libc::MAP_FAILED {
                        return Err(os_err("mmap ring alias"));
                    }
                }
            } else {
                self.payload_map_len = ring_bytes;
                let base = libc::mmap(
                    ptr::null_mut(),
                    ring_bytes,
                    rw,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                );
                if base == libc::MAP_FAILED {
                    return Err(os_err("mmap ring"));
                }
                self.payload_base = base.cast();
            }

            // Place the pages, then fault them in so they exist before registration
            if let Some(node) = self.payload_node.filter(|_| !self.payload_cuda) {
                let mask: u64 = 1 << node;
                // mbind(MPOL_BIND): allocate only from `node`
                if libc::syscall(
                    libc::SYS_mbind,
                    self.payload_base,
                    self.payload_map_len,
                    2,
                    &mask as *const u64,
                    64usize,
                    0,
                ) != 0
                {
                    return Err(os_err("mbind payload ring"));
                }
            }
            // MADV_POPULATE_WRITE
            if !self.payload_cuda
                && libc::madvise(self.payload_base.cast(), self.payload_map_len, 23) != 0
            {
                return Err(os_err("populate payload ring"));
            }

            self.header_map_len = self.slots * HEADER_STRIDE;
            let hb = libc::mmap(
                ptr::null_mut(),
                self.header_map_len,
                rw,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
                -1,
                0,
            );
            if hb == libc::MAP_FAILED {
                return Err(os_err("mmap headers"));
            }
            self.header_base = hb.cast();

            // ibv_reg_mr: pin memory and give the NIC a key (lkey) to DMA into
            // it. Registering the mirrored range covers both aliases.
            let access = ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0 as i32;
            self.payload_mr = if self.payload_cuda {
                // ibv_reg_dmabuf_mr: register GPU memory through a dma-buf
                // exported by the CUDA driver (no nvidia_peermem needed). The
                // iova is the device pointer, which is also what the receive
                // work requests use as the buffer address. The MR keeps its
                // own reference to the dma-buf, so the fd can be closed.
                let fd = crate::cuda::dmabuf_fd(self.payload_base as u64, self.payload_map_len)?;
                let mr = ibv_reg_dmabuf_mr(
                    self.pd,
                    0,
                    self.payload_map_len,
                    self.payload_base as u64,
                    fd,
                    access,
                );
                libc::close(fd);
                mr
            } else {
                ibv_reg_mr(
                    self.pd,
                    self.payload_base.cast(),
                    self.payload_map_len,
                    access,
                )
            };
            if self.payload_mr.is_null() {
                return Err(os_err("ibv_reg_mr payload"));
            }
            self.header_mr = ibv_reg_mr(
                self.pd,
                self.header_base.cast(),
                self.header_map_len,
                access,
            );
            if self.header_mr.is_null() {
                return Err(os_err("ibv_reg_mr headers"));
            }
        }
        Ok(())
    }

    /// Raw-packet queue pair (receive only), with every slot posted
    unsafe fn create_queue_pair(&mut self) -> io::Result<()> {
        unsafe {
            // ibv_create_qp: a raw-packet QP receives whole Ethernet frames,
            // headers included. Up to 2 scatter entries per receive: header
            // buffer and payload slot.
            let mut qa = ibv_qp_init_attr {
                qp_type: ibv_qp_type::IBV_QPT_RAW_PACKET,
                send_cq: self.cq,
                recv_cq: self.cq,
                cap: ibv_qp_cap {
                    max_recv_wr: self.slots as u32,
                    max_recv_sge: 2,
                    max_send_wr: 1,
                    max_send_sge: 1,
                    max_inline_data: 0,
                },
                ..std::mem::zeroed()
            };
            self.qp = ibv_create_qp(self.pd, &mut qa);
            if self.qp.is_null() {
                return Err(os_err(
                    "ibv_create_qp (raw packet; need root or CAP_NET_RAW)",
                ));
            }

            // ibv_modify_qp: a new QP is in RESET. INIT binds it to port 1.
            let mut at: ibv_qp_attr = std::mem::zeroed();
            at.qp_state = ibv_qp_state::IBV_QPS_INIT;
            at.port_num = 1;
            let mask = ibv_qp_attr_mask::IBV_QP_STATE | ibv_qp_attr_mask::IBV_QP_PORT;
            let rc = ibv_modify_qp(self.qp, &mut at, mask.0 as i32);
            if rc != 0 {
                return Err(rc_err("QP -> INIT", rc));
            }

            // Receive buffers must be posted before the flow rule can deliver
            // to them
            self.post_until(self.slots as u64)?;

            // RTR (ready to receive), then RTS (ready to send; a raw QP needs
            // it even if it never sends)
            for (state, name) in [
                (ibv_qp_state::IBV_QPS_RTR, "QP -> RTR"),
                (ibv_qp_state::IBV_QPS_RTS, "QP -> RTS"),
            ] {
                let mut at: ibv_qp_attr = std::mem::zeroed();
                at.qp_state = state;
                let rc = ibv_modify_qp(self.qp, &mut at, ibv_qp_attr_mask::IBV_QP_STATE.0 as i32);
                if rc != 0 {
                    return Err(rc_err(name, rc));
                }
            }
        }
        Ok(())
    }

    /// Steer packets for this interface's MAC and `udp_port` to the QP
    unsafe fn create_flow(&mut self, mac: &[u8; 6], udp_port: u16) -> io::Result<()> {
        // SAFETY: plain C structs, for which all-zero is the empty rule
        let mut rule: FlowRule = unsafe { std::mem::zeroed() };
        rule.attr.type_ = ibv_flow_attr_type::IBV_FLOW_ATTR_NORMAL;
        rule.attr.size = size_of::<FlowRule>() as u16;
        rule.attr.priority = 0;
        rule.attr.num_of_specs = 3;
        rule.attr.port = 1;
        rule.eth.type_ = ibv_flow_spec_type::IBV_FLOW_SPEC_ETH;
        rule.eth.size = size_of::<ibv_flow_spec_eth>() as u16;
        rule.eth.val.dst_mac = *mac;
        rule.eth.mask.dst_mac = [0xff; 6];
        // IPv4 with an all-zero mask: any IPv4 packet
        rule.ipv4.type_ = ibv_flow_spec_type::IBV_FLOW_SPEC_IPV4;
        rule.ipv4.size = size_of::<ibv_flow_spec_ipv4>() as u16;
        rule.udp.type_ = ibv_flow_spec_type::IBV_FLOW_SPEC_UDP;
        rule.udp.size = size_of::<ibv_flow_spec_tcp_udp>() as u16;
        rule.udp.val.dst_port = udp_port.to_be();
        rule.udp.mask.dst_port = 0xffff;
        unsafe {
            // ibv_create_flow: from now on, matching packets go to this QP
            // instead of the kernel network stack
            self.flow = ibv_create_flow(self.qp, &mut rule.attr);
        }
        if self.flow.is_null() {
            return Err(os_err("ibv_create_flow"));
        }
        Ok(())
    }

    /// Post receive work requests until `limit` slots (absolute) are posted
    fn post_until(&mut self, limit: u64) -> io::Result<()> {
        let header_lkey = unsafe { (*self.header_mr).lkey };
        let payload_lkey = unsafe { (*self.payload_mr).lkey };
        while self.posted < limit {
            let n = POST_BATCH.min((limit - self.posted) as usize);
            let mut sge = [[ibv_sge {
                addr: 0,
                length: 0,
                lkey: 0,
            }; 2]; POST_BATCH];
            let mut wr = [ibv_recv_wr {
                wr_id: 0,
                next: null_mut(),
                sg_list: null_mut(),
                num_sge: 0,
            }; POST_BATCH];
            for (i, entries) in sge.iter_mut().enumerate().take(n) {
                let s = ((self.posted + i as u64) % self.slots as u64) as usize;
                // Scatter: the first SPLIT_OFFSET bytes of the packet go to
                // the header buffer, the remaining PAYLOAD_BYTES to the slot
                *entries = [
                    ibv_sge {
                        addr: self.header_base as u64
                            + (s * HEADER_STRIDE + HEADER_SGE_OFFSET) as u64,
                        length: SPLIT_OFFSET as u32,
                        lkey: header_lkey,
                    },
                    ibv_sge {
                        addr: self.payload_base as u64 + (s * PAYLOAD_BYTES) as u64,
                        length: PAYLOAD_BYTES as u32,
                        lkey: payload_lkey,
                    },
                ];
            }
            for i in 0..n {
                wr[i].wr_id = self.posted + i as u64;
                wr[i].sg_list = sge[i].as_mut_ptr();
                wr[i].num_sge = 2;
                wr[i].next = if i + 1 < n {
                    &mut wr[i + 1]
                } else {
                    null_mut()
                };
            }
            let mut bad: *mut ibv_recv_wr = null_mut();
            // ibv_post_recv: hand a linked list of WRs to the receive queue;
            // they are consumed in posting order
            let rc = unsafe { ibv_post_recv(self.qp, wr.as_mut_ptr(), &mut bad) };
            if rc != 0 {
                return Err(rc_err("ibv_post_recv", rc));
            }
            self.posted += n as u64;
        }
        Ok(())
    }

    /// Collect up to `out.len()` (at most POLL_BATCH) completions, in arrival
    /// order, writing their absolute slot indices to `out`.
    ///
    /// Errors on a failed completion, a failed repost, or if completions ever
    /// arrive out of posting order (which this design relies on).
    pub fn poll(&mut self, out: &mut [u64]) -> io::Result<usize> {
        if let Some(e) = self.deferred_error.take() {
            return Err(e);
        }
        let mut wc: [ibv_wc; POLL_BATCH] = unsafe { std::mem::zeroed() };
        let max = out.len().min(POLL_BATCH);
        // ibv_poll_cq: take up to `max` completions; never blocks
        let n = unsafe { ibv_poll_cq(self.cq, max as i32, wc.as_mut_ptr()) };
        if n < 0 {
            return Err(io::Error::other("ibv_poll_cq failed"));
        }
        for (i, wc) in wc[..n as usize].iter().enumerate() {
            if wc.status != ibv_wc_status::IBV_WC_SUCCESS {
                // ibv_wc_status_str: readable name for a completion status
                let s = unsafe { CStr::from_ptr(ibv_wc_status_str(wc.status)) };
                return Err(io::Error::other(format!(
                    "completion error: {} (wr_id {})",
                    s.to_string_lossy(),
                    wc.wr_id
                )));
            }
            if wc.wr_id != self.polled {
                return Err(io::Error::other(format!(
                    "completions out of posting order: got slot {}, expected {}",
                    wc.wr_id, self.polled
                )));
            }
            if wc.byte_len as usize != WIRE_PACKET_BYTES {
                // Make the assembler reject it: the header buffer holds a
                // stale or short packet
                self.wrong_size += 1;
                unsafe { (*self.header_ptr(self.polled)).version = 0 };
            }
            out[i] = self.polled;
            self.polled += 1;
        }
        Ok(n as usize)
    }

    pub fn slots(&self) -> usize {
        self.slots
    }
    /// Ask for the next packet to end a `wait`. Packets that are already here do not,
    /// so `poll` again between this and `wait`.
    pub fn arm(&mut self) -> io::Result<()> {
        assert!(!self.channel.is_null(), "not configured with can_sleep");
        // ibv_req_notify_cq: one notification, for the next completion
        match unsafe { ibv_req_notify_cq(self.cq, 0) } {
            0 => Ok(()),
            rc => Err(rc_err("ibv_req_notify_cq", rc)),
        }
    }

    /// Sleep until there are packets, or for `timeout`. True if it was for packets, in
    /// which case it takes another `arm` to be woken again.
    pub fn wait(&mut self, timeout: std::time::Duration) -> io::Result<bool> {
        assert!(!self.channel.is_null(), "not configured with can_sleep");
        let mut fd = libc::pollfd {
            fd: unsafe { (*self.channel).fd },
            events: libc::POLLIN,
            revents: 0,
        };
        let limit = libc::timespec {
            tv_sec: timeout.as_secs() as _,
            tv_nsec: timeout.subsec_nanos() as _,
        };
        match unsafe { libc::ppoll(&mut fd, 1, &limit, ptr::null()) } {
            0 => return Ok(false),
            n if n < 0 => {
                let e = io::Error::last_os_error();
                return match e.kind() {
                    io::ErrorKind::Interrupted => Ok(false),
                    _ => Err(e),
                };
            }
            _ => (),
        }
        let (mut cq, mut context) = (null_mut(), null_mut());
        // ibv_get_cq_event: does not block, as there is something to read. Every event
        // must be acknowledged before the completion queue can be destroyed.
        if unsafe { ibv_get_cq_event(self.channel, &mut cq, &mut context) } != 0 {
            return Err(os_err("ibv_get_cq_event"));
        }
        unsafe { ibv_ack_cq_events(cq, 1) };
        Ok(true)
    }

    /// Slots that hold packets we have polled and not released yet
    pub fn in_use(&self) -> u64 {
        self.polled - self.released
    }
    pub fn polled(&self) -> u64 {
        self.polled
    }
    /// Packets whose size was not exactly WIRE_PACKET_BYTES
    pub fn wrong_size_packets(&self) -> u64 {
        self.wrong_size
    }
    /// Device address of slot `k`'s payload (only with `payload_cuda`; for
    /// other rings it is the ordinary virtual address, which the GPU can also
    /// read on this platform)
    pub fn payload_device_ptr(&self, k: u64) -> u64 {
        self.payload_base as u64 + (k % self.slots as u64) * PAYLOAD_BYTES as u64
    }
    /// Base address of the payload ring (see `payload_device_ptr`)
    pub fn payload_base_ptr(&self) -> u64 {
        self.payload_base as u64
    }
    pub fn device_name(&self) -> &str {
        &self.device_name
    }

    fn header_ptr(&self, k: u64) -> *mut SlsDetectorHeader {
        let s = (k % self.slots as u64) as usize;
        unsafe {
            self.header_base
                .add(s * HEADER_STRIDE + SLS_HEADER_OFFSET)
                .cast()
        }
    }
}

// SAFETY (for PacketRing and SlotSource): the assembler only asks about slots that
// have completed and not yet been released. Those buffers are not posted, so
// the NIC does not write to them while the returned references live.
impl PacketRing for RdmaRing {
    fn header(&self, k: u64) -> &SlsDetectorHeader {
        unsafe { &*self.header_ptr(k) }
    }

    fn release(&mut self, upto: u64) {
        self.released = self.released.max(upto);
        // Repost in batches, not one packet at a time
        let target = self.released + self.slots as u64;
        if target >= self.posted + POST_BATCH as u64
            && self.deferred_error.is_none()
            && let Err(e) = self.post_until(target)
        {
            self.deferred_error = Some(e);
        }
    }
}

impl SlotSource for RdmaRing {
    fn payload(&self, k: u64) -> &[u8] {
        assert!(
            !self.payload_cuda,
            "payload ring is in GPU memory; the CPU cannot read it"
        );
        let s = (k % self.slots as u64) as usize;
        unsafe {
            std::slice::from_raw_parts(self.payload_base.add(s * PAYLOAD_BYTES), PAYLOAD_BYTES)
        }
    }

    fn contiguous(&self, k: u64, n: usize) -> Option<&[u8]> {
        if n > PACKETS_PER_FRAME || self.payload_cuda {
            return None;
        }
        let s = (k % self.slots as u64) as usize;
        (self.mirrored || s + n <= self.slots).then(|| unsafe {
            std::slice::from_raw_parts(self.payload_base.add(s * PAYLOAD_BYTES), n * PAYLOAD_BYTES)
        })
    }
}

impl crate::gpu::DeviceRing for RdmaRing {
    fn slots(&self) -> usize {
        self.slots
    }
    /// Also valid for a ring in host memory, which the GPU can read on this
    /// platform (though much more slowly)
    fn payload_base(&self) -> u64 {
        self.payload_base as u64
    }
}

impl Drop for RdmaRing {
    /// Reverse order of creation; safe on a partly constructed ring
    fn drop(&mut self) {
        unsafe {
            if !self.flow.is_null() {
                ibv_destroy_flow(self.flow);
            }
            if !self.qp.is_null() {
                ibv_destroy_qp(self.qp);
            }
            if !self.cq.is_null() {
                ibv_destroy_cq(self.cq);
            }
            if !self.channel.is_null() {
                ibv_destroy_comp_channel(self.channel);
            }
            if !self.payload_mr.is_null() {
                ibv_dereg_mr(self.payload_mr);
            }
            if !self.header_mr.is_null() {
                ibv_dereg_mr(self.header_mr);
            }
            if !self.pd.is_null() {
                ibv_dealloc_pd(self.pd);
            }
            if !self.ctx.is_null() {
                ibv_close_device(self.ctx);
            }
            // `cuda_buf` is freed when the fields drop, after the regions above are gone
            if !self.payload_cuda && !self.payload_base.is_null() {
                libc::munmap(self.payload_base.cast(), self.payload_map_len);
            }
            if !self.header_base.is_null() {
                libc::munmap(self.header_base.cast(), self.header_map_len);
            }
            if self.payload_fd >= 0 {
                libc::close(self.payload_fd);
            }
        }
    }
}
