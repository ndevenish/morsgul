//! Raw bindings to `<infiniband/verbs.h>`, plus out-of-line wrappers (from
//! `shim.c`) for the static inline functions rxverbs needs.
#![allow(non_camel_case_types, non_snake_case, non_upper_case_globals, dead_code)]
#![allow(clippy::all)]

include!(concat!(env!("OUT_DIR"), "/bindings.rs"));

unsafe extern "C" {
    #[link_name = "rxv_post_recv"]
    pub fn ibv_post_recv(qp: *mut ibv_qp, wr: *mut ibv_recv_wr, bad_wr: *mut *mut ibv_recv_wr) -> i32;
    #[link_name = "rxv_poll_cq"]
    pub fn ibv_poll_cq(cq: *mut ibv_cq, num_entries: i32, wc: *mut ibv_wc) -> i32;
    #[link_name = "rxv_create_flow"]
    pub fn ibv_create_flow(qp: *mut ibv_qp, flow: *mut ibv_flow_attr) -> *mut ibv_flow;
    #[link_name = "rxv_destroy_flow"]
    pub fn ibv_destroy_flow(flow_id: *mut ibv_flow) -> i32;
    #[link_name = "rxv_query_port"]
    pub fn ibv_query_port(context: *mut ibv_context, port_num: u8, port_attr: *mut ibv_port_attr) -> i32;
}
