// Correction and pedestals. From ../morgul/cuda/kernels.cu: the arithmetic is
// unchanged, but gains and pedestals are one array each, with the three gain modes
// one after another. Compiled to PTX by build.rs, launched by src/correct.rs.
#include <math.h>
#include <stdint.h>

#define WIDTH 1024
#define HEIGHT 256
#define PIXELS (WIDTH * HEIGHT)

// Grid: 256 blocks. Block: 1024 threads, one per pixel of a row.

static __device__ int gain_mode_of(uint16_t pixel) {
    const int mode = pixel >> 14;
    return mode == 3 ? 2 : mode;
}

// The output is upside down compared with the input, as from C++ morgul
extern "C" __global__ void correct(const double *gains, const float *pedestals,
                                   const uint16_t *raw, uint16_t *out, float energy_kev) {
    const int x = threadIdx.x, y = blockIdx.x;
    const int index = y * WIDTH + x;
    const int mode = gain_mode_of(raw[index]);
    const float value = raw[index] & 0x3fff;
    out[(HEIGHT - 1 - y) * WIDTH + x] =
        rintf((value - pedestals[mode * PIXELS + index])
              / (gains[mode * PIXELS + index] * energy_kev));
}

extern "C" __global__ void accumulate(const uint16_t *raw, uint32_t *n, uint32_t *sum,
                                      int expected_mode) {
    const int index = blockIdx.x * WIDTH + threadIdx.x;
    // No data: a lost packet, or the detector has only just been turned on
    if (raw[index] == 0) return;
    if (gain_mode_of(raw[index]) != expected_mode) return;
    n[expected_mode * PIXELS + index] += 1;
    sum[expected_mode * PIXELS + index] += raw[index] & 0x3fff;
}

// Grid: 768 blocks, as this does all three gain modes. NaN where there is no data.
extern "C" __global__ void finalize(const uint32_t *n, const uint32_t *sum, float *pedestals) {
    const int index = blockIdx.x * WIDTH + threadIdx.x;
    const float total = sum[index];
    pedestals[index] = total / static_cast<float>(n[index]);
}
