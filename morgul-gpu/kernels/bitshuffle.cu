// Bitshuffle an image, ready for LZ4. From ../morgul/cuda/kernels.cu, unchanged
// apart from the names. Compiled to PTX by build.rs, launched by src/lib.rs.
#include <stdint.h>

// Pixels in a block, and bytes in a pixel
#define SIZE 4096
#define ELEM 2

// Grid: one block per 8 KiB of image. Block: 1024 threads.
extern "C" __global__ void bitshuffle(const uint8_t *in, uint8_t *out) {
    const int b = blockIdx.x;

    in += b * SIZE * ELEM;
    out += b * SIZE * ELEM;

    __shared__ uint8_t scr0[SIZE * ELEM];
    __shared__ uint8_t scr1[SIZE * ELEM];

    const int tid = threadIdx.x;

    const int i0 = (tid & 0xffe) << 2;
    const int j0 = tid & 0x1;

    for (int k = 0; k < 8; k++) {
        scr0[j0 * SIZE + i0 + k] = in[(i0 + k) * ELEM + j0];
    }

    __syncthreads();

    uint64_t x, t;

    x = ((const uint64_t *)scr0)[tid];

    t = (x ^ (x >> 7)) & 0x00AA00AA00AA00AALL;
    x = x ^ t ^ (t << 7);
    t = (x ^ (x >> 14)) & 0x0000CCCC0000CCCCLL;
    x = x ^ t ^ (t << 14);
    t = (x ^ (x >> 28)) & 0x00000000F0F0F0F0LL;
    x = x ^ t ^ (t << 28);

    for (int k = 0; k < 8; k++) {
        scr1[k * ELEM * SIZE / 8 + tid] = x;
        x = x >> 8;
    }

    __syncthreads();

    const int i2 = (tid & 0xe) >> 1;
    const int j2 = tid & 0x1;
    const int k2 = tid >> 4;
    ((uint64_t *)out)[(j2 * 8 + i2) * SIZE / 64 + k2] =
        ((const uint64_t *)scr1)[(i2 * ELEM + j2) * SIZE / 64 + k2];
}
