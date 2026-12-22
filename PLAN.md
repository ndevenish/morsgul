# morsgul: plan and status

Last updated 2026-12-22. Written so a new session can pick this up without the
earlier conversation. Paths starting `../` are sibling checkouts.

## Goal

A production Rust replacement for C++ morgul's live receiver
(`../morgul/cuda/live.cxx`) for the Jungfrau 9M: 36 UDP streams, 9 on each of
four 100 Gb/s ports. It receives with RDMA raw-packet queues straight into GPU
memory, runs the real correction kernels, and does not use `slsReceiver`.

C++ morgul stays in production until step 5 passes.

## Where things are

| | |
|---|---|
| `../rxproto-rs` | RDMA receive prototype in Rust: `rxring` (assembler, software model, tests), `rxverbs` (NIC ring, GPU ring, benchmarks). Its README has the measurements. |
| `../rxproto` | C++ original. Its `PLAN.md` has the receiver design, host facts and how to reproduce the results. |
| `../morgul` | Production C++ and Python: kernels, calibration, pedestals, Python writer. |
| `../morgul-rs` | Superseded; merged into this repo in `734d272`. |

## Decisions

- **Base:** this repo, as a cargo workspace. Keep the shape (one pinned thread
  per stream, reporting to a coordinator), epicars, `morgul-writer` and
  `deluge`. Rewrite `morgul-live`.
- **Straight to Rust.** Skip the step in `../rxproto/PLAN.md` that puts the new
  receiver into C++ `live.cxx` first.
- **Kernels stay in CUDA C++**, compiled to PTX as `rxverbs/build.rs` does.
- **Payload ring in GPU memory.** It lost nothing at 200 Gb/s with the correction
  kernel running; a host ring lost up to 13 M of 23 M packets at 100 Gb/s.
- **Run settings come from EPICS**, monitored and frozen at the first packet.
  See "Run settings".

## Architecture

One stream shown; there are 36, each with its own ring, two threads and ZMQ port.

```
 EPICS PVs                            Jungfrau half module
 NumCapture, mode, F, L,              one UDP port, 64 packets per image
 wavelength                                      |
     | monitor                                   v
     v                                NIC: splits each packet
+---------------------+                |                     |
| Coordinator         |        90 B headers           8192 B pixels
| (one, shared)       |                |                     |
| - run settings,     |                v                     v
|   frozen at first   |         +-------------+      +----------------+
|   packet            |         | header ring |      | payload ring   |
| - run start/end     |         | HOST memory |      | GPU memory     |
| - pedestal verdict  |         +-------------+      +----------------+
|   across 36 streams |                |                     |
| - progress, losses  |                v                     |
+---------------------+   +--------------------------+       |
     ^          |         | RECEIVE THREAD (pinned)  |       |
     | events   | settings| - poll NIC               |       |
     |          +-------->| - assemble from headers  |       |
     +--------------------| - check daq_info         |       |
                          | - launch GPU work        |       |
                          | - release slots when the |       |
                          |   GPU has finished       |       |
                          +--------------------------+       |
                                       | launch              |
                                       v                     v
                          +---------------------------------------+
                          | GPU STREAM                            |
                          | 1 gather/zero (only damaged frames)   |
                          | 2 correct | raw copy | raw copy +     |
                          |                        accumulate     |
                          | 3 bitshuffle                          |
                          | 4 copy to a pooled host buffer        |
                          +---------------------------------------+
                                       | finished buffer + frame info
                                       v
                          +--------------------------+
                          | OUTPUT THREAD            |
                          | LZ4, then ZMQ push       |
                          +--------------------------+
                                       | same messages as C++ morgul
                                       v
                          morgul-writer (separate process) -> HDF5
```

- The CPU never reads pixels until step 4 has copied out the finished image.
- A ring and its assembler stay on one thread (`RdmaRing` is not `Send`), so the
  receive thread also releases the slots.
- The receive thread must never wait for the output thread. If LZ4 or ZMQ falls behind and
  the host buffers run out, drop that image's output and count it. Pedestal
  accumulation still runs.
- Gain and pedestal maps are in GPU memory, shared read-only by all streams, and
  replaced only between runs.

## Code layout

```
morsgul/
  Cargo.toml            existing package, now also the workspace root
  epicars/              submodule
  rxring/               from rxproto-rs; packet tracking, CPU assembler, test patterns
  rxverbs/              from rxproto-rs; NIC ring, GPU assembler, probes, benchmarks
  morgul-gpu/           bitshuffle and compression; correction and pedestals to come
  src/pvs.rs            every PV name, and the run modes
  src/utils.rs          kept; its SlsDetectorHeader is replaced by rxring's
  src/live/             settings, run, stream, output, coordinator
  src/bin/morgul-live.rs     arguments and startup only
  src/bin/morgul-check.rs    stands in for the writer, and checks the images
  src/bin/morgul-writer.rs   kept, with bug fixes
  src/bin/fauxdin-meta.rs    kept; new PVs added for testing
  src/bin/deluge.rs          rewritten as a port of rxproto's tx_probe
  src/bin/deluge-trigger.rs  kept; the trigger gains a run mode
```

What stays from today's 1,800 or so lines (without epicars): everything except
`morgul-live.rs`, which is about a quarter, and `deluge.rs`. From that file, keep the ideas of core
pinning, thread priority, the `Starting`/`ImageReceived`/`Ended` events and the
coordinator loop. The socket code, packet loop and image buffers go.

### Test sender

`deluge` is a port of `../rxproto/tools/tx_probe.cpp`, which stays in rxproto as the C++
reference. `--pedestal F,L` sends a pedestal run and `--signal ADU` images to correct with it;
`--silent`, `--broken`, `--lose-image` and `--no-gain-flags` make them go wrong. Packets are
built by `rxring::packet`. `morgul-live` announces the receiving
MACs to the switch. For other receivers, do it first (see `../rxproto/README.md`).

```
deluge --link ens3f1np1,a0:88:c2:cd:40:de,192.168.1.201 -t 40000 --frames 20000 --first-core 40
rx-probe --netdev ens3f0np0 --port 40000 --streams 9 --first-core 8 --static-payload --verify-every 200
```

- **Send whole Ethernet frames** (`AF_PACKET`, `sendmmsg`), as `tx_probe` does. Ordinary UDP
  between two addresses on this host goes through loopback and never reaches the NIC, so
  an RDMA ring would not see it. Needs `CAP_NET_RAW`.
- **Fast mode:** prebuilt packets, one pinned thread per stream. The C++ version fills a
  100 Gb/s port with 9 streams.
- **Loss and reordering mode:** use `rxring::scenario`, already identical to the C++ one, so
  hardware results can be compared with the software model.
- **Valid headers and data:** use `rxring::pattern`; set row and column per stream, in
  the detector's order (`gains::position_of_stream`): modules along each row, two streams each.
- **Pedestal mode (new):** F and L, with matching `daq_info` bits and pixel gain bits, and
  options to lose the first image or a forced image. This tests our handling, not whether
  the real detector sets those bits.
- **Keep** the broadcast trigger, so one command starts all senders.

This still needs an RDMA-capable NIC at the receiver. Without one, use `rxring`'s software
ring, or write a `SlotSource` that reads a socket (optional).

## Run settings

`slsReceiver` used to deliver these with each frame. They become PVs:

| Setting | PV |
|---|---|
| Expected images | `NumCapture` (exists) |
| Run mode: 0 normal, 1 raw, 2 pedestal | `RunMode` (new) |
| Pedestal frames, pedestal loops | `PedestalFrames`, `PedestalLoops` (new) |
| Wavelength | `BL24I-MO-DCM-01:WAVELENGTH.RBV` (exists) |

All but the wavelength start with `BL24I-JUNGFRAU-META:FD:`. The names are only in
`src/pvs.rs`, and are provisional. The prefix can be changed with `--meta-prefix` or
`MORGUL_META_PREFIX`; use a test prefix when running `fauxdin-meta` on a beamline network, so
that it does not answer for the real IOC.

All are monitored (`Client::watch`), so the values are already in memory when a
packet lands. There is no "ready to trigger" handshake.

**Freeze once per acquisition, for all streams.** The first stream to get a packet
copies every value into one shared read-only settings object. The other streams
use that copy. It is dropped when every stream that took part has ended.

- **Late updates:** the start script must set the PVs well before the trigger. The
  receiver cannot enforce this, so it logs an error if a PV changed just before
  the freeze or soon after it.
- **A PV's monitor dies** (a bug, not an IOC that is away): stop with an error once no run is
  in progress, as later runs could get old settings.
- **Never-read PV:** report an error for that run. Do not panic. If it is the mode, send
  nothing.
- **IOC disconnected:** an epicars `Watcher` keeps returning the last value and
  does not say it is stale. So every PV is also read every 2 s, and a run that starts
  with one not read for 8 s uses its last value and logs an error.
- **Back-to-back runs:** the detector's frame counter carries on from run to run (seen
  2026-12-22: 1, 101, 201). A frame past the end of the run, after a pause, starts a new run.
  If the number of images is unknown or too high, or the detector was stopped early, only the
  timeout (500 ms) ends a run, so leave longer than that before the next one.
- The start script sets the mode for every run, including normal ones. After the
  freeze it can set it back to normal safely.

**Frame index:** the header carries the detector's frame number, not the index in the
run. All streams must subtract the same first frame number; if each used its own
first packet, a lost first frame would shift that module.

## Pedestal runs

### What the detector does

With `pedestal_frames` = F and `pedestal_loops` = L, the detector overrides the
number of images to `2 * F * L`. By C++ morgul's logic
(`live.cxx`, `process_frame`), for image index i counted from 0:

- `i % F != F - 1`: gain not forced (G0)
- `i % F == F - 1`: gain forced, to G1 if `i < F * L`, otherwise G2

So a run starts with F - 1 unforced images and looks like normal data at the first
packet. The mode has to be declared by PV; the headers can only check it.

### What the packet header says

`SlsDetectorHeader::daq_info` (SLS `detSpec3`), bits 12-13. Values are from the
detector server's `RegisterDefs.h`:

| bits 13-12 | meaning |
|---|---|
| `00` | not forced |
| `01` | forced to G1 |
| `11` | forced to G2 (both bits, not just bit 13) |

**Not verified:** that the detector's built-in pedestal mode sets these bits image by
image. Check with a recorded pedestal run before relying on them.

### Cross-checks

At the freeze:

1. `NumCapture == 2 * F * L`, with F at least 2 (or there is nothing
   for G0) and L at least 1.

During the run, per stream, from the headers:

2. **F:** the forced images are F frame numbers apart. The unforced images before the
   first forced one also give it: there should be F - 1. Prefer the spacing, since
   it still works if the first image was lost. Use differences in frame number, not
   counts of images received, and expect a multiple of F where a forced image was
   lost.
3. **L:** there are L images forced to G1, then L forced to G2. With losses, use the
   frame numbers: the last G1 and first G2 images are F apart.
4. **Start of run:** the first forced image is number `start + F - 1`. This checks the
   first frame number the streams share, and can recover it if image 0 was lost.
5. **Agreement:** all 36 streams see the same flags for the same frame number.

With F = 1 every image is forced, which looks like a fixed-gain run until the change
from G1 to G2.

If the header bits turn out not to work, bits 14-15 of the pixels give the same
information: most pixels in a forced image should report that gain.

### Using the results

- **Expected gain:** once the bits are verified, take each image's expected gain from
  its header instead of from the image index. A lost or misnumbered image then cannot
  put data in the wrong gain. Until then use the index, as C++ does, and only warn if
  the header disagrees.
- **Never replace good pedestals with bad ones.** Accumulate into temporary buffers.
  Register and save the new pedestals only if the checks pass at the end of the run.
  Decided 2026-12-22: one missing or broken module must not stop the rest. So judge the
  run first, then each stream:
  - If `NumCapture`, F or L is wrong, or no more than half of the 36 streams pass, the run is
    bad: register nothing.
  - Otherwise register the streams that pass. One that fails, or sent nothing, keeps its old
    pedestals, marked as outdated. Every later run that uses them logs an error naming the
    module. Nothing is sent from a module with no pedestals at all, also with an error.
- **Tell the control system.** `morgul-live` serves status PVs, as well as logging errors.
  Prefix `BL24I-JUNGFRAU:LIVE:` for now (`--status-prefix`):
  - `State`: 0 the last run was fine, 1 warnings, 2 errors. `Message`: what was wrong.
  - `ModulesSilent`: sent nothing in the last run. `PedestalsBad`: pedestals are missing, or
    older than the last pedestal run.
  - The epicars server cannot send alarm severities, so alarm on the value of `State`.
  - If the PVs cannot be served, that is logged and data taking carries on. This happens when
    an IOC of another user on the same host has the CA port, e.g. with the receiver as root.
- **Which check counts:** the pixels' own gain bits, as the header bits are not verified on the
  real detector. If the headers do have the bits and disagree, the module fails too. If no
  stream's headers have them, only warn. One dead chip in four does not fail a module.
- **Always write the raw images**, whatever the checks say.

| Declared | Headers show | Action |
|---|---|---|
| pedestal | matching pattern | register the pedestals |
| pedestal | matching, but not on a few modules | register the others; error naming those |
| pedestal | different F or L, or no forced images | error; keep the old pedestals |
| pedestal | matching pattern with images lost | register, and report the losses |
| pedestal, `NumCapture` wrong | any | error at the start; write raw, do not register |
| normal | pedestal pattern | error. The messages to the writer do not say so |
| normal | every image forced the same way | warn: detector is in a fixed-gain mode |

The accumulate kernel skips pixels that are exactly 0, so packets lost from an image do
no harm **provided their slots are zeroed** (see step 2).

## Steps

1. **Workspace. Done 2026-12-22.** `rxring` and `rxverbs` merged with their history, one
   `SlsDetectorHeader`, unused dependencies dropped, `tx_probe` ported into `deluge`.
   Against `tx_probe`: same bytes on the wire (apart from the exposure time, which `deluge`
   sets), same `rx-probe` summary with loss and reordering (and the same as the software
   model), and the same line rate. 199.6 Gb/s over two ports with no loss.
   Plain cargo commands and the pre-commit hooks now cover all three crates.
2. **Assembler on GPU memory. Done 2026-12-22.** `rxring::FrameTracker` works out from the
   headers which slots each frame landed in. `rxring::Assembler` (CPU) and
   `rxverbs::GpuAssembler` both use it. The GPU one passes a sink the frame's header
   (so `daq_info` too), packet mask and device address. In-order frames are used in place;
   others, including frames that wrap the end of the ring, are gathered by a kernel into
   one scratch buffer with missing packets zeroed. Slots are released when the GPU has
   finished with the frame. `end_acquisition` lets the frame counter restart.
   - All GPU work on a frame must be on the assembler's CUDA stream: that ordering is what
     makes one scratch buffer enough.
   - Tested against the CPU assembler (`rxverbs/tests/gpu_assembly.rs` and
     `gpu_slots_held.rs`, no NIC needed) and
     on the NIC (`rx-probe --cuda`): same result as the software model for a lossy,
     reordered stream with every byte checked; 9 streams at 76 Gb/s with 12% of frames
     incomplete, nothing lost in the receiver; 199.6 Gb/s over two ports with no loss. No
     correction kernel was running in these.
   - Loading a CUDA module waits for all GPU work in the process, and blocks other threads'
     CUDA calls while it does. In step 3, load every module (so create every `GpuAssembler`)
     before any stream starts receiving, and avoid blocking CUDA calls during a run.
   - Not handled: packets still arriving from the last run after `end_acquisition`, and a
     frame counter that restarts without it being called (every packet would be counted as
     late). Step 3 decides when a run has ended, so it must cover both.
3. **New live binary, raw mode. Done 2026-12-22.** `morgul-live`, with the code in `src/live/`.
   Every image is sent on uncorrected, whatever the mode; it logs an error if the mode is
   not raw. `morgul-check` takes the writer's place and checks every pixel against `deluge`.
   - 199.6 Gb/s over two ports, 18 streams: 360000 images, none lost, 23 of 72 cores in use:
     13.6 receiving, 9.7 compressing and sending. `deluge`'s images hardly compress, so
     real ones will differ. By proportion, all 36 streams at 400 Gb/s need about 20 cores for
     compressing on top of 36 for receiving. **Not tested:** this host has two ports.
   - Receive threads should be busy all the time, so 13.6 cores rather than 18 means they
     are sometimes blocked, probably on a lock in the CUDA driver. Watch this with 36 streams.
     Creating fewer events (two per image now) is the first thing to try.
   - Receive threads poll all the time, whatever the data rate, so count a whole core for
     each. One thread serving two or more streams could free many of them; needs testing for
     loss at full rate.
   - Of the 9.7 output cores, at most 3.8 are LZ4 and 1.2 the ZMQ send calls (elapsed time in
     those threads). The rest is not broken down: probably ZMQ's own threads copying to TCP.
     Measure that before optimising. The writer's stand-in was on the same host, so this
     was over loopback.
   - Compressed images are byte for byte those of the C bitshuffle library.
   - Tested on the NIC: lost and swapped packets; five runs 0.1 s apart with the frame
     counter restarting; single-image runs; `NumCapture` too low (the extra images are kept,
     with an error); no writer; IOC stopped and restarted.
   - A run ends for a stream shortly after its last expected image, or when packets stop.
     The rules, including late packets and counter restarts, are in `src/live/run.rs`.
   - Tested with `morgul-writer` later, including nine silent streams; files checked with h5py.
     Images that never arrived read as `0x8000`, as in Python morgul's virtual datasets.
   - Not tested: with a counter that carries on between runs on the
     NIC (unit tests only).
   - `epicars` mixed up PVs that share a connection. Fixed on the branch the submodule now
     points to, https://github.com/ndevenish/epicars/pull/3. Point it at `refactor_client`
     once that is merged.
4. **Correction and pedestals. Done 2026-12-22.** Port gain loading, the pedestal library and the pedestal
   run handling above. The kernels are small; most of the work is in
   `../morgul/cuda/calibration.cxx`.
   *Done when* pedestal tests with wrong F, wrong L, a lost first image and a lost forced
   image all behave as in the table.
   - All of those behave as in the table on the NIC, with 18 streams. So do a silent and a
     broken module, inconsistent settings, no header flags, and a restart in between.
   - 199.5 Gb/s on two ports with every image corrected: 360000 images, none lost, and all
     7200 of those checked are correct.
   - Pedestals are kept for each exposure time, but the file only holds the last. It has C++
     morgul's format, but its own name: `/dev/shm/morgul-live-pedestals.h5`.
   - A missing module or image never stops a run. An image with packets missing counts as a
     missing one: it is not sent, or used for pedestals. All of these are logged as errors.
   - In Normal mode, an image that cannot be corrected (no pedestals, gain map or wavelength)
     is not sent, so that nobody mistakes it for corrected data. C++ does the same.
   - **Cost of all 36 streams**, measured 2026-12-22 on two ports with every image corrected.
     Nothing lost at 1 kHz (153 Gb/s) or 1.25 kHz (191 Gb/s). 1 kHz is the target.

     | Per half-module image, at 1 kHz | Median | 99% are under |
     |---|---|---|
     | `correct` | 4.1 us | 7.0 us |
     | `bitshuffle` | 3.2 us | 7.6 us |
     | copy to host | 4.2 us | 6.8 us |

     The GPU is running kernels 20% of the time, and kernels or copies 29%. So of each 1 ms,
     about 0.7 ms is free. That is roughly 20 us for each half module if kernels ran one at a
     time. `tools/gpu-profile.py` gets these numbers from an nsys profile.
   - CPU at 1 kHz: 36 cores receiving, by design as they poll, and 6.5 for output, of which
     LZ4 is 4.6 (about 130 us per image). At 1.25 kHz the output takes 8.6.
   - Creating a CUDA event per image blocked the receive threads for 12-20% of the time.
     They are now reused (`EventPool`), and the threads are never blocked. Do not create or
     destroy CUDA objects while receiving.
   - **Polling or sleeping.** Only about 3% of a polling thread's time is work: one core's
     worth for all 36 streams. By default the NIC now wakes a thread after 64 packets
     or 100 us instead (`--poll` for the old way). All 36 streams at 1 kHz, measured 2026-12-22:

     | | Receive cores | Fullest ring, quiet machine | Machine with 72 busy loops |
     |---|---|---|---|
     | Poll, a core each | 36 | 3% | lost whole images on every stream |
     | Sleep, a core each | 2.1 | 8% | ring 69% full, some images dropped |
     | Sleep, 6 shared cores | 2.6 | 5% | ring full, 320 packets lost |
     | Sleep, any core (the default) | 2.4 | 5% | rings 20-37% full, nothing lost in 5 runs |

     So threads that sleep should not be pinned. Real-time priority made it worse: threads
     stopped for up to 1.4 s, probably waiting for a CUDA lock held by a thread that could
     not run.
   - One thread for several streams is not needed when they sleep.
   - **Buffers.** The detector's maximum is 2.4 kHz: 92 Gb/s for each port with 9 streams, and
     366 Gb/s in all. The table above is with rings of 4096 packets (27 ms at 2.4 kHz) and 64
     image buffers for each stream. Those filled up when the machine was busy, so the defaults
     are now 16384 (107 ms) and 1024. That is 4.6 GB on the GPU and 18 GB on the host. It
     also covers the 20-45 ms that it takes to finish a pedestal run.
   - Long runs with those, and 5 s of 72 busy loops every minute. Nothing lost or dropped:

     | 3 minutes, 183 Gb/s, 7.8 million images | Cores | Fullest ring |
     |---|---|---|
     | 18 streams at 2.4 kHz, 9 for each port | 8.7 | 52% |
     | 36 streams at 1.2 kHz, 18 for each port | 10.8 | 16% |

   - Not tested: 366 Gb/s, which needs four ports receiving. nvidia-smi shows the GPU about
     40% busy at 183 Gb/s, so expect about 80%.
5. **Compare with C++, then real hardware.** Run the same raw frames through both and
   require identical output. Then one real module, then all 18. Needs the switch fix.
   - *C++ comparison done 2026-12-22*, with `tools/compare-cpp`. Every message is identical
     byte for byte, for all 36 half modules: two pedestal runs, raw images, and images
     corrected with each set of pedestals. The frames are made up, and include every gain,
     random values, dead pixels and pixels in the wrong gain.
   - This found a bug in C++, fixed there the same day: its buffer was 360 bytes too small
     for an image of pure noise, so the last 4 rows were lost.
   - Not compared: anything before the image is assembled (slsReceiver), incomplete images,
     and frames from the real detector.

   - **First packets from the 9M, 2026-12-22.** 100 frames at 500 Hz, chips off: 35 of 36
     streams, every image complete. Nothing came from M625 half 1 (module 8, second
     interface, UDP port 30017), and the NIC did not see its packets either.
     The switch had turned that link off, for going up and down too often (link flap
     protection). With it on again: all 36 streams, 3600 images, no errors.
   - **1 kHz from the 9M, 2026-12-22.** 10 s, chips off, raw mode: 360000 images from 36
     streams, none incomplete or dropped, fullest ring 1.6%, at most 9 of 1024 image buffers in
     use. Compressing took 0.3 ms for each raw image (about 11 cores), and made 7 GB/s.
   - **Pedestal mode on the 9M, 2026-12-22.** `pedestalmode 20 50`, chips off: 2000 images from
     each stream. `daq_info` does show the forced gain of each image: every stream had it, and
     it matched our pattern for all of M595 half 0 (the log only shows the first failure). The
     pedestals were rejected, as no pixel was in gain 0, which is right with the chips off.
   - **First pedestals from the 9M, 2026-12-22.** Chips on, 200 V, 1 ms exposure: good for all 36
     half modules, and the headers matched our pattern for all of them. With no writer
     connected, the images are dropped but the pedestals are still made.
   - With exposure and period both 1 ms, the images came every 1.0025 ms, not 1 ms: the
     detector stretches the period if the exposure does not fit.
   - Raw dark images with the chips on compress only 1.4 times: 13.5 GB/s at 1 kHz.
   - **First corrected images from the 9M, 2026-12-22.** 1000 dark images at 1 ms, 36 streams, all
     there and all corrected: 99.98% of pixels are zero. Of 9.4 million pixels, 1060 are not zero in
     more than half of the images and 5335 in more than 5%; the rest, 0.0015% of the time.
     Negative values are cut to zero, so this does not show noise or drift.
   - **1000 raw dark images, 35 s later.** Corrected separately in numpy, they have the same number
     of pixels above zero, module by module. Noise is about 0.6 keV (24 ADU; 12.4 keV is 510).
   - 1835 pixels have no gain 0 pedestal, 1113 of them in M578 half 1. They come out as 0, like a
     real pixel without counts, unless they are in another gain. They need to be in the mask.
   - **Not understood:** in parts of some half modules, mostly M595, M594 and M642, gain 0 is 75 or
     150 ADU (0.15 or 0.3 of a 12.4 keV photon) below the pedestals, steadily for the whole run.
     8% of all pixels are more than 60 ADU low.
   - Both halves of M578 start each run about 85 ADU high and take 100 images to settle. In every
     stream looked at, the very first image is about 100 ADU low.
   - Gain 0 pedestals fall by about 300 to 900 ADU from 1 ms to 0.5 ms, most where they were high:
     leakage current, or light getting in.
   - **2 kHz from the 9M, 2026-12-22.** 0.5 ms exposure and period (1.99 kHz), Normal mode, 100000
     images in 50 s: 3.6 million images received, none incomplete, fullest ring 3.5%. 338000 were
     then lost because `morgul-check` stopped reading 16 streams, by holding their locks while it
     waited for another. Fixed, and tested with 36 streams of recorded images at 2 kHz for 20 s.
   - The detector numbers its modules along each row. We had assumed down each column, but
     only in checks and in the test sender. The receiver now takes the position of each stream
     from the headers, and reports an error if it changes or two streams have the same one.

## Known bugs

`src/bin/morgul-writer.rs`. Fixed 2026-12-22: module numbers and image shape did not match
the Python writer; a silent stream hung the others; a file error or an extra image stopped
the whole writer. It now refuses to start without the HDF5 bitshuffle plugin. Left:

- The `Ready`, `NumCaptured` and `Subfolder` PVs are served but nothing uses them.

`exptime` in the image files was 100 times too small, here and in the Python writer, until
both were fixed on 2026-12-22. Do not mix pedestals and data from before and after that.

## Open questions

- **Undecided:** when a half module fails a pedestal run, its images are corrected with its
  older pedestals, with an error for every run. Is that right, or should nothing be sent
  from it until it has good ones?
- Which IOC serves the new PVs (names agreed for now, see "Run settings"). Is
  `BL24I-JUNGFRAU:LIVE:` right for the status PVs?
- Static MAC entries on the switch, which is blocked on access to it (`../rxproto/PLAN.md`).
  `morgul-live` announces its interfaces when it starts and every 10 s, so that the switch
  does not flood the detector's packets to other ports. Static entries would also cover the
  time when it is not running.
