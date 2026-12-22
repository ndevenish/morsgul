# Comparing with C++ morgul

Puts the same raw frames through both receivers and compares every message for the writer,
byte for byte.

1. `build.sh OUT_DIR` builds `harness`, which runs frames through C++ morgul's own
   `DataStreamHandler`. Only slsReceiver is left out. Needs `../morgul` built.
2. `make_frames.py FRAMES_DIR 4 6` makes pedestal runs with F=4, L=6 (48 images), and 54
   images to correct. Any file of raw half-module images will do, e.g. from the detector.
3. Record C++: start `morgul-check --streams 36 --zmq-port 42001 --record CPP_DIR`, then
   `harness /scratch/nickd/GAINS 42001 100000 0.9762 pedestal:4:6:a.raw normal:data.raw`.
   100000 is the exposure time in units of 100 ns, and 0.9762 the wavelength.
4. Record Rust: run `morgul-live` with a test IOC that has the same wavelength, record it with
   `morgul-check` in the same way, and send each file with
   `deluge --exptime 0.01 --replay FILE`, adding `--pedestal 4,6` for a pedestal run.
5. `compare.py CPP_DIR RUST_DIR pedestal,normal`
