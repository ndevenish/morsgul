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
- `rxverbs-sys`: bindgen bindings to `<infiniband/verbs.h>`, plus `shim.c` for
  the inline functions bindgen cannot link (`ibv_post_recv`, `ibv_poll_cq`,
  `ibv_create_flow`, `ibv_destroy_flow`, `ibv_query_port`).
- `rxverbs`: will hold the `RdmaRing`. For now only `examples/smoke.rs`, which
  opens a netdev's RDMA device, registers memory and polls a CQ (no root).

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

Needs `libibverbs-dev` (`rdma-core`). If libclang's own headers are missing
(`stddef.h` not found; Ubuntu `libclang-common-N-dev`), `rxverbs-sys/build.rs`
falls back on the C compiler's include directory.

`model-probe` gives identical output to `../rxproto/build/model_probe` on 420
configurations (seeds, drop and swap rates, mirrored and plain rings).

## Why not an existing bindings crate

- `rdma-sys` 0.3.0 has the inline functions, but pins bindgen 0.59, which panics
  on libclang 18 (anonymous unions). A fix (datenlord/rdma-sys#28) has been open
  since 2024; the repo has had no pushes since 2023.
- `ibverbs` / `ibverbs-sys` (jonhoo/rust-ibverbs, maintained) has no raw-packet
  queue pairs and no flow steering. The maintainers declined a safe raw-packet
  API as too large to maintain (issue #257, closed PR #258). PR #259, open,
  adds `ibv_create_flow`/`ibv_destroy_flow` to `ibverbs-sys`; with it,
  `ibverbs-sys` would cover everything this needs and `rxverbs-sys` could go.
- `sideway` / `rdma-mummy-sys` (RDMA-Rust, active in 2026) are the most likely
  replacement. `rdma-mummy-sys` uses current bindgen, has `ibv_create_flow`,
  `ibv_poll_cq` and `ibv_post_recv`, and loads the real libibverbs at runtime
  (no tie to the installed OFED version). It builds and works here with the
  same clang-header workaround. `sideway` already has a safe `RawPacket` queue
  pair type but no flow steering; the maintainers asked for use cases to start
  adding it (RDMA-Rust/sideway#137, 2026-12-20).

## Not done yet

`RdmaRing` (raw QP, 2-entry scatter with a 128-byte header stride so the SLS
header is aligned, MAC + UDP steering, mirrored memfd ring), `rx-probe`, and the
comparison against C++ `rx_probe` at 200 Gb/s.
