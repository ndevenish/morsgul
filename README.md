# rxproto-rs

Rust port of [`../rxproto`](../rxproto), the low-overhead Jungfrau UDP receive
prototype: `rdma-core` raw-packet queues, each packet split by the NIC into
header and payload, payloads posted in slot order so in-order frames assemble
in place without a copy. See `../rxproto/README.md` and `PLAN.md` for the design
and hardware results; this repo follows it.

## Crates

- `rxring`: pure Rust, no NIC needed.
  - `header`, `pattern`, `scenario`: wire format, deterministic payloads and
    seeded lossy/reordered streams. Bit-identical to the C++ versions (pinned by
    `tests/assembly.rs::pattern_matches_cpp`), so it can verify traffic from the
    C++ `tx_probe`.
  - `landing`: the `SlotSource` trait and the software `LandingRing`.
  - `assembler`: in-place / repair frame assembly.
  - `bin/model-probe`: same output as the C++ `model_probe`.
- `rxverbs`: the hardware side, on raw `rdma-mummy-sys` verbs (re-exported as
  `rxverbs::sys`), each call commented with what it does.
  - `ring.rs`: `RdmaRing`, a port of `rdma_ring.cpp`: raw-packet queue pair,
    2-entry scatter (90-byte header split, 128-byte header stride so the SLS
    header is aligned), MAC + UDP-port flow rule, optional mirrored memfd ring.
    Implements `SlotSource`, so the assembler runs on it unchanged.
  - `bin/rx-probe`: same options and summary as the C++ `rx_probe`.
  - `examples/smoke.rs`: opens a netdev's RDMA device, registers memory and
    polls a CQ, without root.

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

Needs `cmake` and a working libclang for bindgen, including clang's own
headers (Ubuntu `libclang-common-18-dev`; without it bindgen fails with
`'stddef.h' file not found`). At runtime it needs libibverbs (`rdma-core`), which
`rdma-mummy-sys` loads dynamically.

`model-probe` gives identical output to `../rxproto/build/model_probe` on 420
configurations (seeds, drop and swap rates, mirrored and plain rings).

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

Senders are the C++ `tx_probe` (`../rxproto/build/tx_probe`); MACs announced
with `../rxproto/tools/announce_mac.py` first. `rx-probe` needs root.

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

Question: can the NIC write packets straight into HBM (rxproto PLAN step 8)?
**Yes, with a `cuMemAlloc` buffer registered as a dma-buf.** The `mbind` route
does not work (below).

- `rxverbs/examples/gpureg.rs` tries each way of registering HBM-resident memory
  (64 MiB, `mlx5_0`): host mmap OK; mmap + `mbind` to NUMA node 1 + `ibv_reg_mr`
  OK; `cuMemAlloc` + `ibv_reg_dmabuf_mr` OK; `cuMemCreate`/`cuMemMap` +
  `ibv_reg_dmabuf_mr` OK; `cuMemAlloc` + `ibv_reg_mr` FAIL (needs
  `nvidia_peermem`, which will not load here: DOCA-OFED's `ib_core` symbol
  versions differ from the ones the DKMS module was built against).
- **`mbind` to node 1 does not keep a registered ring in HBM.** Registration
  pins the pages long-term, which migrates them out of node 1 (checked with
  `move_pages` after registration: 100% on node 0; before registration, 100% on
  node 1). `rx-probe --payload-node` and `RdmaConfig::payload_node` therefore
  just give an ordinary host ring. (An earlier version of this README claimed
  otherwise, on the strength of a node-1 free-memory drop that was not checked
  against the page placement.)
- CUDA is reached through the `cudarc` crate (driver API, dlopened; PTX
  kernels from `kernels/bench.cu` built by `build.rs` with nvcc). `rxverbs/src/cuda.rs`
  only adds the dma-buf export and pointer-type query, which cudarc has no safe
  wrapper for. The ring uses `cuMemAlloc` (`result::malloc_sync`): dma-buf export
  of a stream-ordered `CudaSlice` worked in `gpureg` but failed when 9 threads each
  created a ring, cause not found.
- `RdmaConfig::payload_cuda` (`gpu-bench recv --alloc cuda`): non-mirrored ring
  from `cuMemAlloc`, pre-filled with 0xEE, registered with `ibv_reg_dmabuf_mr`;
  headers stay in host memory. The CPU cannot read the payload
  (`payload_device_ptr` gives the device address).
- **Proof that packets land in CUDA memory** (`gpu-bench recv --alloc cuda`,
  `tx_probe --fast`): the driver reports the ring as device memory; the CPU never
  writes it; a control run of the verify kernel on a never-written slot fails
  all 1024 words per slot; then every received packet is checked on the GPU
  against the payload pattern, and every 100th (or every packet, `--sample 1`)
  is also copied back with `cuMemcpyDtoH` and checked on the CPU. 9 streams,
  23.04 M packets, **98.6 Gb/s, 0 bad words in 23.6 G words, 230400 sampled
  packets all good**, no loss (GPU verification of each batch of up to 64 packets
  before reposting).
- **Same check on the host ring** (`--alloc host`, the GPU reads the host ring):
  with 9 streams the receiver only keeps up with ~41 Gb/s (9.6 M of 23.04 M
  packets received), so the GPU has to wait on the link for every batch before
  the slots can be reposted.
- **The host-ring mismatches were a bug in the first version of `gpu-bench`,
  not the hardware.** That version copied each batch's packet numbers to the GPU
  with a plain `cuMemcpyHtoD` (legacy default stream) and launched the verify
  kernel on a non-blocking stream, so the kernel was not ordered after the copy
  and could read the previous batch's packet numbers: whole-packet mismatches
  (e.g. 161 of 711554 packets at 2 streams) while the CPU, checking the same
  ring, found none. Reproduced on the old commit (bad words in 5 of 8 runs at 4
  streams), and gone when only that copy was moved onto the kernel's stream (0 of
  8). The cudarc version and the C++ port copy on the kernel's stream and never
  showed it. It only appeared on the host ring because the GPU was slower there,
  so the late copy lost the race. The earlier "stale GPU cache" guess was wrong.
  The CUDA-ring results (0 bad words) were unaffected in practice, but were
  taken with the unordered copy: re-run with the ordered copy after the cudarc
  migration, still 0 bad.
- **Kernel timing, no NIC** (`gpu-bench kernel`, stand-in correction kernel, not
  the real morgul one; 512 MiB of 512 KiB frames, host buffer pinned by NIC
  registration so the driver cannot migrate it; pedestal and output in HBM):

  | frames per launch | memory | access | cold GB/s | warm GB/s | latency per launch |
  |---|---|---|---|---|---|
  | 1 | host | direct read | 88 | 91 | 10.8 us |
  | 1 | host | copy engine to HBM, then kernel | 49 | 49 | 16.5 us |
  | 1 | CUDA | direct | 188 | 199 | 7.3 us |
  | 8 | host | direct | 247 | 14 | 20.7 us |
  | 8 | host | copy + kernel | 196 | 201 | 30.1 us |
  | 8 | CUDA | direct | 621 | 739 | 11.0 us |
  | 18 | host | direct | 288 | 26 | 33.8 us |
  | 18 | host | copy + kernel | 264 | 272 | 49.4 us |
  | 18 | CUDA | direct | 753 | 935 | 15.6 us |

  "cold" is the first pass over the buffer (closest to a ring the NIC has just
  written); "warm" is repeated passes. Reading the host ring in place is 2-2.6x
  slower than HBM at small launches and 2.6-3x at large ones, and the warm host-direct
  numbers at 8 and 18 frames per launch drop to 14-26 GB/s, reproducibly and
  unexplained. Copying first (single stream of copies) is slower per launch but
  scales with batch size. Unpinned host memory read repeatedly by the GPU was
  migrated to HBM by the driver within one run, which made "host" look as fast
  as HBM until the buffer was pinned.
- **Stand-in kernel caveat:** the table above uses a made-up kernel. The section
  below repeats it with morgul's real one.

### With morgul's real correction kernel

`rxverbs/kernels/bench.cu` now contains `jungfrau_image_corrections` copied from
`../morgul/cuda/kernels.cu` (morgul commit `1d6ce35`; body unchanged, types reduced
to what it needs, built with `--expt-relaxed-constexpr -std=c++20` like morgul).
It is what `DataStreamHandler::process_frame` launches per frame in live mode, with
the same launch shape: grid 32x8, block 32x32, one frame (one 1024x256 half module,
512 KiB = 64 packets) per launch. Gain (double) and pedestal (float) maps are
synthetic. Not included: bitshuffle, the copy back to the host and LZ4. For scale, a
100 Gb/s port is about 23.5 k frames/s (1.5 M packets/s), so 200 Gb/s is 47 k and 400
Gb/s is 95 k frames/s.

- **Kernel copy is correct:** `gpu-bench kernel` compares the GPU output of the
  first and last frame against a CPU implementation of the same formula, for every
  memory and access variant: all match.
- **`gpu-bench kernel --gpu-streams N`** (one frame per launch, frames spread over N
  streams, 512 MiB of frames; input GB/s):

  | streams | memory | access | cold | warm | frames/s (warm) | latency per frame |
  |---|---|---|---|---|---|---|
  | 1 | host | direct | 66 | 21 | 39 k | 13.7 us |
  | 1 | host | copy then kernel | 27 | 27 | 52 k | 20.0 us |
  | 1 | CUDA | direct | 91 | 92 | 175 k | 11.0 us |
  | 9 | host | direct | 119 | 21 | 40 k | 14.4 us |
  | 9 | host | copy then kernel | 45 | 45 | 87 k | 20.4 us |
  | 9 | CUDA | direct | 164 | 166 | 316 k | 11.2 us |
  | 18 | CUDA | direct | 164 | 164 | 314 k | 11.2 us |

  The real kernel is much slower than my stand-in (2-byte loads, float/double map
  reads, one frame per launch): about 165 GB/s on HBM against 935. On the host ring
  it is 2-8x slower than HBM depending on the pass, and the warm host-direct rate
  (about 40 k frames/s) is only just above what a 200 Gb/s detector needs, while the
  HBM figure (about 315 k) has 3x headroom even at 400 Gb/s. The cold-versus-warm gap
  for host-direct reads is reproducible and still unexplained.
- **`gpu-bench recv --correct --no-verify`** receives the real traffic, launches the
  real kernel on every complete frame (64 consecutive slots) and reposts those slots
  only when the kernel has finished (so the ring depth has to cover GPU latency).
  `--no-verify` skips my per-packet pattern check; the CPU still samples 1 in 100
  packets. Packet loss is the RDMA `out_of_buffer` counter
  (`/sys/class/infiniband/mlx5_N/ports/1/hw_counters/out_of_buffer`); ethtool's
  `rx_out_of_buffer` and `rx_discards_phy` stay 0 even when packets are being lost.
  9 streams, 2048-slot (32-frame) rings, 23.04 M packets per port:

  | ports | ring | received | lost (`out_of_buffer`) | frames in flight (max, per stream) |
  |---|---|---|---|---|
  | 1 (100 Gb/s) | HBM (`cuMemAlloc` + dma-buf) | 98.6 Gb/s, all 23.04 M | 0 | 1 |
  | 1 (100 Gb/s) | host | 42 Gb/s, 9.8 M (one run; see the host-ring sweep below, it varies) | 13.2 M | 32 (ring full), avg 20 ms from launch to release |
  | 2 (200 Gb/s) | HBM | 2 x 98.6 Gb/s, all packets | 0 on both | 6 and 9 |

  So at 200 Gb/s with the real kernel running on every frame the HBM ring loses
  nothing. The host ring lost packets in most runs, but not reproducibly: see below.
- **Host ring: erratic, and not simply a matter of depth.** One port, 9 streams, real
  kernel, `--no-verify`, packets lost out of 23.04 M, one entry per run:

  | slots (frames) per stream | lost |
  |---|---|
  | 2048 (32) | 13.2 M, 13.1 M, 8.4 M, 5.5 M |
  | 4096 (64) | 0, 4.2 M, 4.5 M |
  | 8192 (128) | 6 k, 24 k, 2.2 M |
  | 16384 (256) | 0 |
  | 32768 (512) | 0 |

  When it loses packets the GPU is backlogged (launch-to-release averages 7-20 ms
  and the ring fills); in the clean runs it averages about 20 us. A deeper ring makes
  a clean run more likely but does not guarantee one (4096 and 8192 slots were each
  clean once and bad later), and only one run each was made at 16384 and 32768. I do
  not know why the same configuration alternates between the two modes. My earlier
  statement that the host-ring loss was the GPU being limited by reading over the
  link was a guess from one run; the same warm-versus-cold gap seen in `gpu-bench
  kernel` (host-direct reads at about 20 GB/s warm against 120 cold) may be related,
  but that is also unexplained. The HBM ring had no losses in any run.
- **Ring depth** (2 ports, 200 Gb/s, HBM ring, 9 streams each, 11.52 M packets per
  port): 16 frames per ring lost nothing; 8 frames lost 995 packets on one port
  (0.009%); 4 frames lost 213 and 392; 2 frames lost about 4.0 M of 11.5 M per port.
  The default 2048 slots (32 frames) leaves a wide margin; 16 frames is about the
  smallest that is clean here. This is with the kernel alone on the GPU: in the full
  pipeline the other stages will lengthen the time slots are held.
- **Caveats:** synthetic gains and pedestals; one process, 18 handlers, not 36;
  senders (`tx_probe`) run on the same host and share its memory bandwidth; no
  bitshuffle or LZ4 stages; 400 Gb/s not tested (this host has four 100G ports, so
  two loopback pairs is the limit).

## Not done yet

- Headroom measurement (e.g. count empty polls, or `perf`), 36 streams, 400 Gb/s.
- Acquisition start/end handling, re-sync on frame-number jumps, EPICS
  parameters: as in rxproto's PLAN.
