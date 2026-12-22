# RDMA receive: `rxring` and `rxverbs`

Merged from the `rxproto-rs` prototype, whose history is part of this repository's.
Run the commands below from the repository root. See [`../PLAN.md`](../PLAN.md) for how
these crates are to be used.

Rust port of `rxproto` (a separate repository, checked out next to this one), the low-overhead Jungfrau UDP receive
prototype: `rdma-core` raw-packet queues, each packet split by the NIC into
header and payload, payloads posted in slot order so in-order frames assemble
in place without a copy. See its `README.md` and `PLAN.md` for the design
and hardware results; these crates follow it.

## Crates

- `rxring`: pure Rust, no NIC needed.
  - `header`, `pattern`, `scenario`: wire format, deterministic payloads and
    seeded lossy/reordered streams. Bit-identical to the C++ versions (pinned by
    `tests/assembly.rs::pattern_matches_cpp`), so it can verify traffic from the
    C++ `tx_probe`.
  - `tracker`: works out from packet headers which slots each frame landed in.
  - `landing`: the `PacketRing` and `SlotSource` traits and the software `LandingRing`.
  - `assembler`: in-place / repair frame assembly.
  - `bin/model-probe`: same output as the C++ `model_probe`.
- `rxverbs`: the hardware side, on raw `rdma-mummy-sys` verbs (re-exported as
  `rxverbs::sys`), each call commented with what it does.
  - `ring.rs`: `RdmaRing`, a port of `rdma_ring.cpp`: raw-packet queue pair,
    2-entry scatter (90-byte header split, 128-byte header stride so the SLS
    header is aligned), MAC + UDP-port flow rule, optional mirrored memfd ring,
    optional payload ring in GPU memory (`payload_cuda`).
    Implements `SlotSource`, so the assembler runs on it unchanged.
  - `gpu.rs`: `GpuAssembler`, frame assembly when the payload ring is in GPU memory;
    `kernels/gather.cu` copies the frames that did not land in order.
  - `cuda.rs`: CUDA via the `cudarc` crate, plus dma-buf export (see the GPU section).
  - `bin/rx-probe`: same options and summary as the C++ `rx_probe`, plus `--cuda`.
  - `bin/gpu-bench`: receive into host or GPU memory with GPU checking and morgul's
    correction kernel, and kernel timing (see the GPU section).
  - `kernels/bench.cu`: the CUDA kernels, built to PTX by `build.rs` (needs `nvcc`).
  - `examples/smoke.rs`: opens a netdev's RDMA device, registers memory and
    polls a CQ, without root.
  - `examples/gpureg.rs`: which ways of registering GPU memory work on this host.
  - `examples/capdrop.rs`: drops `CAP_NET_RAW` after the rings exist and keeps
    receiving (see "Running without root").
  - `tests/cudarc_free_semantics.rs`: guards freeing `cuMemAlloc` memory through
    cudarc's `CudaSlice` drop (needs a GPU). `tests/ring_cuda_lifecycle.rs`: creating
    and dropping a GPU ring returns its memory (needs a GPU, a NIC and `CAP_NET_RAW`;
    skips otherwise).

## Differences from the C++ prototype

- **Frame lifetimes.** A delivered `Frame` borrows the ring, so it can't be used
  after the sink returns. To keep data longer (e.g. an async GPU copy), call
  `Frame::hold()`. The slots of a held frame (or its scratch buffer) are not
  reused until `Assembler::release_held()`. The C++ assembler reposts slots as
  soon as its callback returns.
- One extra test (`wrap_at_every_offset`) closes a gap found by mutation testing.

## Build and test

```
cargo test --release
cargo run --release --bin model-probe -- --frames 300 --seed 7 --drop 0.01 --swap 0.02
cargo run --release -p rxverbs --example smoke -- ens3f0np0
```

`cargo test` also runs the GPU tests in `rxverbs/tests/`; they skip themselves without a
GPU (and, for the ring lifecycle test, without a NIC or `CAP_NET_RAW`). To run that one
as root without making `target/` root-owned, build as yourself and run only the test
binary under sudo:
`CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUNNER="sudo -E" cargo test -p rxverbs --test ring_cuda_lifecycle`.

Needs `cmake` and a working libclang for bindgen, including clang's own
headers (Ubuntu `libclang-common-18-dev`; without it bindgen fails with
`'stddef.h' file not found`). At runtime it needs libibverbs (`rdma-core`), which
`rdma-mummy-sys` loads dynamically. The GPU parts need `nvcc` at build time (found at
`/usr/local/cuda/bin/nvcc`, or set `NVCC`; without it the build still succeeds but
`gpu-bench` cannot load its kernels) and `libcuda` at run time.

`model-probe` gives identical output to `../rxproto/build/model_probe` on 420
configurations (seeds, drop and swap rates, mirrored and plain rings).

### Running without root

Creating the raw-packet queue pair needs only `CAP_NET_RAW`, which can be given to a
binary as a file capability (`sudo setcap cap_net_raw+ep target/release/gpu-bench`; it
must be repeated after each rebuild, and a plain `cp` drops it). Nothing else needed
root on this host (`RLIMIT_MEMLOCK` is unlimited). `examples/capdrop.rs` checks that the
capability can be dropped once the rings exist: each thread drops it with `capset` after
creating its ring (an `AF_PACKET` socket then fails with `EPERM`), then keeps receiving
and tears the ring down. Results (host and GPU rings, 1 thread and 9 threads at 99.5
Gb/s): every packet received, teardown succeeded, and `rdma res show qp` showed no queue
pairs left (2 visible while the rings existed, 0 after). Capabilities are per thread, so
a drop in the main thread leaves worker threads' capability intact (also shown); each
thread that creates a ring must drop its own. Dropping is not done inside `RdmaRing`,
because a program may create more rings later. Only tested here with driver 580 and
this mlx5 setup.

## Choice of bindings crate

- **`rdma-mummy-sys`** (RDMA-Rust, in use): current bindgen; covers every
  inline verb this needs (`ibv_post_recv`, `ibv_poll_cq`, `ibv_create_flow`,
  `ibv_destroy_flow`, `ibv_query_port`) as Rust rewrites of the C inline
  functions, checked against this host's headers for `post_recv` and
  `destroy_flow`. It builds against its own bundled headers (slightly older
  than DOCA-OFED's) and loads the real libibverbs at runtime, so it is not tied
  to the installed OFED version. Until 2026-12-21 this repo used its own
  bindgen + C shim crate (`rxverbs-sys`, see history); that remains the
  fallback if a rewrite ever drifts from rdma-core.
- `sideway` (same organisation) has a safe `RawPacket` queue pair type but no
  flow steering yet; the maintainers asked for use cases to start adding it
  (RDMA-Rust/sideway#137, 2026-12-20). Moving the setup code onto it later is
  the natural next step.
- `rdma-sys` 0.3.0 has the inline functions, but pins bindgen 0.59, which panics
  on libclang 18 (anonymous unions). A fix (datenlord/rdma-sys#28) has been open
  since 2024; the repo has had no pushes since 2023.
- `ibverbs` / `ibverbs-sys` (jonhoo/rust-ibverbs, maintained) has no raw-packet
  queue pairs and no flow steering. The maintainers declined a safe raw-packet
  API as too large to maintain (issue #257, closed PR #258). PR #259, open,
  adds `ibv_create_flow`/`ibv_destroy_flow` to `ibverbs-sys`.

## Hardware results (2026-12-21)

(`deluge`, in this repository, is now an equivalent sender.) Senders are the C++ `tx_probe` (`../rxproto/build/tx_probe`); MACs announced
with `../rxproto/tools/announce_mac.py` first. `rx-probe` needs root or `CAP_NET_RAW` (see "Running without root").

- **Correctness**: seeded lossy, reordered streams (`tx_probe --seed 7 --drop
  0.01 --swap 0.02`, and seeds 11 and 3 with heavier loss/reordering on a
  256-slot plain ring) give summaries identical to `model-probe`, with every
  delivered frame verified byte for byte.
- **Line rate**: two pairs, 9 streams each (ens3f1 -> ens3f0, enP6s1f1 ->
  enP6s1f0), 40000 frames per stream: 99.7 Gb/s per port, 46.08 M packets,
  720000 frames, all in place, 0 bytes copied, 0 lost, NIC `rx_discards_phy`
  and `rx_out_of_buffer` 0, 3600 sampled frames verified. The C++ `rx_probe`
  gives an identical summary on the same traffic.
- CPU time does not distinguish the two: both busy-poll, so every receive
  thread is at 100% (about 183 s user per 20 s run for 9 threads, either
  language). Headroom needs a different measurement (rxproto PLAN step 2).
- Kernel interface counters (`/proc/net/dev`, and tools like glances that read
  them) do not see received traffic: steered packets go straight to the queue
  pair. Use `ethtool -S IF` `rx_packets_phy`. The sender's TX does show,
  because `tx_probe` sends through an `AF_PACKET` socket.

## GPU-resident receive ring (2026-12-21)

### Summary

Question (rxproto PLAN step 8): can the NIC write received packets straight into
GPU memory, and is it worth it?

- **Yes, it works.** A `cuMemAlloc` buffer registered with `ibv_reg_dmabuf_mr`
  receives packets directly (`RdmaConfig::payload_cuda`). Every packet of a 23.04 M
  packet, 9-stream, 98.6 Gb/s run was verified on the GPU, with 0 bad words. The C++
  port (`../rxproto`) gives the same results.
- **With morgul's real correction kernel on every frame, the GPU ring lost no
  packets at 100 Gb/s or at 2 x 100 Gb/s**, with rings down to 16 frames deep. The
  default 32 frames leaves a wide margin.
- **The host ring does not do that reliably.** At 100 Gb/s with the same kernel it
  lost anywhere from 0 to 13 M of 23.04 M packets depending on the run and the ring
  depth, and I do not know why (see "Open questions").
- **Two ways of getting HBM do not work here:** plain `ibv_reg_mr` on GPU memory
  needs `nvidia_peermem`, which will not load against DOCA-OFED; and `mbind` to the
  HBM NUMA node gets undone by registration, which moves the pages to node 0.
- Not tested: 400 Gb/s (this host's loopback limit is 200), bitshuffle and LZ4, real
  gain and pedestal maps. See "Caveats".

### What is in the code

| | |
|---|---|
| `RdmaConfig::payload_cuda` | non-mirrored payload ring from `cuMemAlloc`, pre-filled with 0xEE, registered as a dma-buf; headers stay in host memory. The CPU cannot read the payload: `payload_device_ptr(k)` is the device address, and the `SlotSource` payload accessors panic. |
| `rxverbs/src/cuda.rs` | CUDA through the `cudarc` crate (driver API, dlopened, no build-time CUDA). This file only adds the dma-buf export and the pointer-type query, which `cudarc` has no safe wrapper for. The ring allocates with `cudarc::driver::result::malloc_sync` (plain `cuMemAlloc`), not a `CudaSlice` (see Registration). |
| `rxverbs/kernels/bench.cu`, `build.rs` | PTX kernels built with `nvcc`: the pattern-verify kernel, a stand-in correction kernel, and morgul's `jungfrau_image_corrections`. |
| `examples/gpureg.rs` | tries each way of registering GPU-resident memory. |
| `gpu-bench recv` | receives real traffic (`tx_probe --fast` as sender) into a host or CUDA ring; checks every packet on the GPU (`--no-verify` to skip), samples packets on the CPU (`--sample N`), optionally runs the real kernel per frame (`--correct`). Needs root or `CAP_NET_RAW`. |
| `gpu-bench kernel` | no NIC: times a kernel on frames in host memory or HBM, read in place or after a copy-engine copy. |

### Registration

`gpureg`, 64 MiB on `mlx5_0`:

| way | result |
|---|---|
| anonymous mmap, `ibv_reg_mr` | OK |
| mmap + `mbind` to node 1, `ibv_reg_mr` | OK, but see below |
| `cuMemAlloc`, `ibv_reg_dmabuf_mr` | OK |
| `cuMemCreate`/`cuMemMap`, `ibv_reg_dmabuf_mr` | OK |
| `CudaSlice` (cudarc's stream-ordered pool), `ibv_reg_dmabuf_mr` | partial: the first allocation exports, others often fail with `CUDA_ERROR_INVALID_VALUE`; see below |
| `cuMemAlloc`, `ibv_reg_mr` | FAIL (`EFAULT`): needs `nvidia_peermem`, whose build does not match DOCA-OFED's `ib_core` symbol versions; `dmabuf` makes it unnecessary |

**Use `cuMemAlloc`, not cudarc's `CudaSlice`, for a ring.** The CUDA docs list only
`cuMemAlloc` and `cuMemAddressReserve` + `cuMemMap` as sources for a dma-buf export
(`cuMemGetHandleForAddressRange`); a `CudaSlice` comes from `cuMemAllocAsync` (the
stream-ordered pool, `has_async_alloc` is true here), and only some of those export.
Measured with several allocations held at once (`gpureg`, `cuda-pool-dmabuf`): under
32 MiB only allocations that start on a 32 MiB boundary exported (16 MiB ones
alternated OK, FAIL, OK, FAIL; 2 and 4 MiB ones failed after the first), while 32, 48
and 64 MiB ones all exported; plain `cuMemAlloc` always did. It is not about threads:
one thread fails the same way. The earlier "9 threads" failure was simply nine 16 MiB
pool allocations, about half of which cannot export. Why a pool allocation at the start
of a 32 MiB chunk works is not documented; that part is inferred from the pattern.

The ring allocates with `cuMemAlloc` and wraps the pointer in a `CudaSlice`
(`upgrade_device_ptr`) so it is freed on drop, after the memory regions are deregistered.
That drop calls `cuMemFreeAsync` on `cuMemAlloc` memory. NVIDIA documents the runtime
equivalent (`cudaMalloc` memory may be freed with `cudaFreeAsync`, programming guide
4.3.2.2) but the driver API reference does not say so, so
`rxverbs/tests/cudarc_free_semantics.rs` checks that it leaves no error, leaks nothing
and is safe with work still queued; `tests/ring_cuda_lifecycle.rs` (root, needs a NIC;
set `RXVERBS_TEST_NETDEV`) creates and drops a GPU ring 40 times and checks GPU memory
comes back. If those tests ever fail, switch the ring back to
`cu_result::free_sync`. A `blocking_alloc` for cudarc is on the `blocking-alloc` branch of
`ndevenish/cudarc` (unmerged, nothing proposed upstream).

`mbind` to node 1 leaves the pages on node 1 until registration, which pins them
long-term and migrates them out of the HBM node (100% on node 0 afterwards, checked
with `move_pages`). `rx-probe --payload-node` and `RdmaConfig::payload_node`
therefore give an ordinary host ring.

### Proof that packets land in CUDA memory

`gpu-bench recv --alloc cuda` with `tx_probe --fast`. The driver reports the ring as
device memory; the CPU never writes it; a control run of the verify kernel on a
never-written slot fails all 1024 words; then every received packet is checked on the
GPU against the payload pattern, and every 100th is also copied back with
`cuMemcpyDtoH` and checked on the CPU. 9 streams, 23.04 M packets, **98.6 Gb/s, 0 bad
words in 23.6 G, 230400 sampled packets all good, no loss.**

### With morgul's real correction kernel

`bench.cu` holds `jungfrau_image_corrections` copied from `../morgul/cuda/kernels.cu`
(morgul commit `1d6ce35`; body unchanged, types reduced to what it needs, built with
`--expt-relaxed-constexpr -std=c++20` like morgul). It is what
`DataStreamHandler::process_frame` launches per frame in live mode, with the same
shape: grid 32x8, block 32x32, one frame (one 1024x256 half module, 512 KiB = 64
packets) per launch. Gain (double) and pedestal (float) maps are synthetic. Its GPU
output matches a CPU version of the formula (first and last frame, every variant).

For scale: a 100 Gb/s port is about 23.5 k frames/s (1.5 M packets/s), so 200 Gb/s is
47 k and 400 Gb/s is 95 k.

**Kernel alone** (`gpu-bench kernel --gpu-streams N`; one frame per launch, frames
spread over N streams; 512 MiB of frames, host buffer pinned by NIC registration;
input GB/s; "cold" is the first pass, closest to a ring the NIC has just written,
"warm" is repeated passes):

| streams | memory | access | cold | warm | frames/s (warm) | latency per frame |
|---|---|---|---|---|---|---|
| 1 | host | direct | 66 | 21 | 39 k | 13.7 us |
| 1 | host | copy, then kernel | 27 | 27 | 52 k | 20.0 us |
| 1 | HBM | direct | 91 | 92 | 175 k | 11.0 us |
| 9 | host | direct | 119 | 21 | 40 k | 14.4 us |
| 9 | host | copy, then kernel | 45 | 45 | 87 k | 20.4 us |
| 9 | HBM | direct | 164 | 166 | 316 k | 11.2 us |
| 18 | HBM | direct | 164 | 164 | 314 k | 11.2 us |

HBM has about 3x headroom over a 400 Gb/s detector (95 k frames/s); host-direct warm
(about 40 k) is only just above 200 Gb/s. The real kernel is far slower than a simple
16-byte-load stand-in kernel (165 GB/s against 935 on HBM), so stand-in numbers should
not be used for sizing.

**With the NIC receiving** (`gpu-bench recv --correct --no-verify`): the real kernel
runs on every complete frame (64 consecutive slots), and a frame's slots are reposted
only once its kernel has finished, so the ring depth has to cover GPU latency. 9
streams per port, 2048-slot (32-frame) rings, 23.04 M packets per port. Packet loss
is the RDMA `out_of_buffer` counter
(`/sys/class/infiniband/mlx5_N/ports/1/hw_counters/out_of_buffer`); ethtool's
`rx_out_of_buffer` and `rx_discards_phy` stay 0 even when packets are being lost.

| ports | ring | received | lost | max frames in flight, per stream |
|---|---|---|---|---|
| 1 (100 Gb/s) | HBM | 98.6 Gb/s, all packets | 0 | 1 |
| 2 (200 Gb/s) | HBM | 2 x 98.6 Gb/s, all packets | 0 on both | 6 and 9 |
| 1 (100 Gb/s) | host | see next table | 0 to 13 M | up to 32 (ring full) |

**Ring depth, HBM ring** (2 ports, 200 Gb/s, 11.52 M packets per port): 16 frames lost
nothing; 8 frames lost 995 packets on one port (0.009%); 4 frames lost 213 and 392;
2 frames lost about 4.0 M per port. So 16 frames is about the minimum here, with the
kernel alone on the GPU; the other pipeline stages will lengthen how long slots are
held.

**Ring depth, host ring** (1 port; packets lost out of 23.04 M, one entry per run):

| slots (frames) per stream | lost |
|---|---|
| 2048 (32) | 13.2 M, 13.1 M, 8.4 M, 5.5 M |
| 4096 (64) | 0, 4.2 M, 4.5 M |
| 8192 (128) | 6 k, 24 k, 2.2 M |
| 16384 (256) | 0 |
| 32768 (512) | 0 |

When it loses packets the GPU is backlogged (launch-to-release averages 7 to 20 ms and
the ring fills); in clean runs it averages about 20 us. A deeper ring makes a clean run
more likely, not certain, and only one run each was made at 16384 and 32768.

### Pitfalls met on the way

- Registering host memory (`ibv_reg_mr`) pins it long-term, which moves pages out of the
  HBM NUMA node. Check placement after registration, not before.
- Host memory read repeatedly by the GPU, if not pinned, is migrated into HBM by the
  driver within one run; "host" then looks as fast as HBM. The test buffers are pinned
  by registering them with the NIC, like the real ring.
- A copy and the kernel that depends on it must be on the same stream. The first
  `gpu-bench` copied each batch's packet numbers with a plain `cuMemcpyHtoD` and
  launched the verify kernel on a non-blocking stream: the kernel could read the
  previous batch's numbers and report whole-packet mismatches (bad words in 5 of 8
  runs at 4 streams, only on the slower host ring; none once the copy was moved onto
  the kernel's stream). The CPU, checking the same data, never saw a problem, and the
  hardware was not at fault.
- Packet loss on a raw queue pair shows up only in the RDMA `out_of_buffer` counter,
  not in ethtool.

### Open questions

- **Host ring:** why the same configuration alternates between a clean run and a
  backlogged one, and why host-direct reads are about 120 GB/s on the first pass and
  about 20 GB/s on repeats. Both are reproducible and unexplained, and may be related.

### Caveats

- Synthetic gain and pedestal maps; one process with 9 streams per port (18 handlers
  at 200 Gb/s), not 36; no bitshuffle, copy-back or LZ4.
- The senders (`tx_probe`) run on the same host and share its memory bandwidth.
- The "host ring" tested here is read in place by the GPU. morgul's `live.cxx` does not
  do that today: `pass_frame_into_handler` copies each frame into a `std::vector`, and
  the GPU reads that copy. A fair host-path comparison for `live.cxx` would include
  that CPU copy.
- 400 Gb/s was not tested: this host has four 100G ports, so two loopback pairs (200
  Gb/s) is the limit; more needs the detector or a second sending host.

## Not done yet

- Headroom measurement (e.g. count empty polls, or `perf`), 36 streams, 400 Gb/s.
- Acquisition start/end handling, re-sync on frame-number jumps, EPICS
  parameters: as in rxproto's PLAN.
