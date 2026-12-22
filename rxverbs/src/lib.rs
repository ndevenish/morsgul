//! rdma-core raw-packet receive ring for `rxring`'s assembler.
//!
//! Raw `rdma-mummy-sys` verbs throughout, mirroring `rxproto/src/rdma_ring.cpp`.

pub mod cuda;
pub mod gpu;
pub mod ring;

pub use gpu::{DeviceRing, GpuAssembler, GpuFrame};
pub use rdma_mummy_sys as sys;
pub use ring::{POLL_BATCH, RdmaConfig, RdmaRing};
