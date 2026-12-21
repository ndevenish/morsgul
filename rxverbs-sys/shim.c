/* Out-of-line wrappers for the static inline functions in <infiniband/verbs.h>
 * that bindgen cannot link to. Each simply calls the inline function. */
#include <infiniband/verbs.h>

int rxv_post_recv(struct ibv_qp *qp, struct ibv_recv_wr *wr, struct ibv_recv_wr **bad_wr) {
    return ibv_post_recv(qp, wr, bad_wr);
}

int rxv_poll_cq(struct ibv_cq *cq, int num_entries, struct ibv_wc *wc) {
    return ibv_poll_cq(cq, num_entries, wc);
}

struct ibv_flow *rxv_create_flow(struct ibv_qp *qp, struct ibv_flow_attr *flow) {
    return ibv_create_flow(qp, flow);
}

int rxv_destroy_flow(struct ibv_flow *flow_id) {
    return ibv_destroy_flow(flow_id);
}

int rxv_query_port(struct ibv_context *context, uint8_t port_num, struct ibv_port_attr *port_attr) {
    return ibv_query_port(context, port_num, port_attr);
}
