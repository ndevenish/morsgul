// Put the packets of a frame that did not land in order into one contiguous
// buffer. Compiled to PTX by build.rs, launched by src/gpu.rs.
#include <stdint.h>

#define PAYLOAD_BYTES 8192
#define PACKETS_PER_FRAME 64
#define MISSING 0xffffffffu

// Passed by value, so there is no upload that has to be ordered with the launch
struct SlotTable {
    uint32_t slot[PACKETS_PER_FRAME];
};

// Grid: one block per packet. Block: one thread per 64-bit word of a payload.
// Packets that never arrived are written as zeroes.
extern "C" __global__ void gather(const uint64_t *ring, SlotTable table, uint64_t *out) {
    const uint32_t words = PAYLOAD_BYTES / sizeof(uint64_t);
    const uint32_t slot = table.slot[blockIdx.x];
    out[blockIdx.x * words + threadIdx.x] =
        slot == MISSING ? 0 : ring[(uint64_t)slot * words + threadIdx.x];
}
