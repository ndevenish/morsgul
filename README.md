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

- `rxverbs/examples/gpureg.rs` tries each way of registering HBM-resident memory
  (64 MiB, `mlx5_0`): host mmap OK; mmap + `mbind` to NUMA node 1 + `ibv_reg_mr`
  OK; `cuMemAlloc` + `ibv_reg_dmabuf_mr` OK; `cuMemCreate`/`cuMemMap` +
  `ibv_reg_dmabuf_mr` OK; `cuMemAlloc` + `ibv_reg_mr` FAIL (needs
  `nvidia_peermem`, which will not load here: DOCA-OFED's `ib_core` symbol
  versions differ from the ones the DKMS module was built against).
- `rx-probe --payload-node 1` binds the payload ring to the HBM node (headers
  stay in host memory). With it, the seeded lossy stream gives a summary
  identical to the host ring, and the 9-stream line-rate run gives the same
  99.7 Gb/s, 23.04 M packets, all in place, 0 lost, sampled frames verified; node
  1 free memory drops by the ring size, so the pages are really there.
- Not yet tested: a ring from `cudaMalloc`/dmabuf receiving packets (the CPU
  cannot dereference those pointers, so verification needs a device-to-host
  copy), and GPU kernels reading the HBM ring versus the host ring.

## Not done yet

- Headroom measurement (e.g. count empty polls, or `perf`), 36 streams, 400 Gb/s.
- Acquisition start/end handling, re-sync on frame-number jumps, EPICS
  parameters: as in rxproto's PLAN.
