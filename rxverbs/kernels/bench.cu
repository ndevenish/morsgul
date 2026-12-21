// Kernels for gpu-bench. Compiled to PTX by build.rs and loaded through the
// CUDA driver API.
#include <stdint.h>
#include <array>

#define GOLDEN 0x9E3779B97F4A7C15ull
#define PAYLOAD_BYTES 8192
#define PACKETS_PER_FRAME 64
#define FRAME_BYTES (PAYLOAD_BYTES * PACKETS_PER_FRAME)

__device__ __forceinline__ uint64_t mix64(uint64_t z) {
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

// Same as rxring::pattern::payload_word
__device__ __forceinline__ uint64_t payload_word(uint64_t frame, uint32_t packet, uint64_t i) {
    uint64_t key = mix64(frame + 1) ^ mix64(0x1234567ull + packet);
    return mix64(key + i * GOLDEN);
}

// ---- Copied from ../morgul/cuda/kernels.cu (morgul commit 1d6ce35), the kernel
// DataStreamHandler::process_frame launches for each half module in live mode.
// Body unchanged; only the surrounding types are reduced to what it needs (the
// morgul headers pull in HDF5 etc.), and it is inside extern "C" so it can be
// looked up by name. Launch config in morgul: grid (HM_WIDTH/32, HM_HEIGHT/32),
// block (32, 32), one frame (one half module, 1024 x 256 uint16 = 512 KiB).
constexpr uint32_t HM_WIDTH = 1024;
constexpr uint32_t HM_HEIGHT = 256;
constexpr size_t N_GAIN_MODES = 3;
using GainRawPointers = std::array<double *, N_GAIN_MODES>;      // GainData::gain_t
using PedestalRawPointers = std::array<float *, N_GAIN_MODES>;  // PedestalData::pedestal_t

extern "C" {

__global__ void jungfrau_image_corrections(GainRawPointers gains,
                                           PedestalRawPointers pedestals,
                                           const uint16_t *halfmodule_data,
                                           uint16_t *out_corrected_data,
                                           float energy_kev) {
    int x = threadIdx.x + blockIdx.x * blockDim.x;
    int y = threadIdx.y + blockIdx.y * blockDim.y;
    int invert_y = HM_HEIGHT - 1 - y;
    int index = y * HM_WIDTH + x;
    int invert_index = invert_y * HM_WIDTH + x;
    int gain_mode = halfmodule_data[index] >> 14;
    float value = halfmodule_data[index] & 0x3fff;
    if (gain_mode == 3) {
        gain_mode = 2;
    }

    out_corrected_data[invert_index] = rintf((value - pedestals[gain_mode][index])
                                             / (gains[gain_mode][index] * energy_kev));
}
// ---- end of copied kernel

// One block per received packet: count 64-bit words that differ from the
// expected pattern. `slot` of entry b is (first_slot + b) % ring_slots.
__global__ void verify(const uint8_t *ring, uint64_t first_slot, uint32_t ring_slots,
                       const uint32_t *packets, uint64_t frame, unsigned long long *bad) {
    uint64_t slot = (first_slot + blockIdx.x) % ring_slots;
    const uint64_t *p = (const uint64_t *)(ring + slot * PAYLOAD_BYTES);
    uint32_t packet = packets[blockIdx.x];
    unsigned long long local = 0;
    for (uint32_t i = threadIdx.x; i < PAYLOAD_BYTES / 8; i += blockDim.x)
        local += (p[i] != payload_word(frame, packet, i));
    atomicAdd(bad, local);
}

// Same, but with loads that bypass the GPU caches (ld.global.cv)
__global__ void verify_cv(const uint8_t *ring, uint64_t first_slot, uint32_t ring_slots,
                          const uint32_t *packets, uint64_t frame, unsigned long long *bad) {
    uint64_t slot = (first_slot + blockIdx.x) % ring_slots;
    const unsigned long long *p = (const unsigned long long *)(ring + slot * PAYLOAD_BYTES);
    uint32_t packet = packets[blockIdx.x];
    unsigned long long local = 0;
    for (uint32_t i = threadIdx.x; i < PAYLOAD_BYTES / 8; i += blockDim.x)
        local += (__ldcv(p + i) != payload_word(frame, packet, i));
    atomicAdd(bad, local);
}

// Stand-in for a detector correction: 8 pixels (16 bytes) per thread, one
// frame per blockIdx.y. pixel = (raw & 0x3fff) - pedestal, scaled by a gain
// chosen by the top two bits. Reads 512 KiB + pedestal, writes 1 MiB per frame.
__global__ void correct(const uint4 *in, const uint4 *ped, float4 *out) {
    const size_t per_frame = FRAME_BYTES / 16;
    size_t i = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= per_frame) return;
    size_t f = blockIdx.y;
    uint4 r = in[f * per_frame + i];
    uint4 p = ped[i];
    const float gain[4] = {1.0f, 0.1f, 0.0f, 0.01f};
    uint32_t rw[4] = {r.x, r.y, r.z, r.w};
    uint32_t pw[4] = {p.x, p.y, p.z, p.w};
    float o[8];
    for (int k = 0; k < 4; k++) {
        for (int h = 0; h < 2; h++) {
            uint32_t raw = (rw[k] >> (16 * h)) & 0xffff;
            uint32_t pd = (pw[k] >> (16 * h)) & 0xffff;
            o[2 * k + h] = ((float)(int)((raw & 0x3fff) - pd)) * gain[raw >> 14];
        }
    }
    float4 *dst = out + (f * per_frame + i) * 2;
    dst[0] = make_float4(o[0], o[1], o[2], o[3]);
    dst[1] = make_float4(o[4], o[5], o[6], o[7]);
}

}
