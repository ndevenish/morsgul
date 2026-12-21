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
- Not done: the real morgul kernels, and timing the kernels while the NIC is
  receiving at line rate on the same memory system.

## Not done yet

- Headroom measurement (e.g. count empty polls, or `perf`), 36 streams, 400 Gb/s.
- Acquisition start/end handling, re-sync on frame-number jumps, EPICS
  parameters: as in rxproto's PLAN.
