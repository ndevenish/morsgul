"""Raw half-module frames that exercise every path through the correction.

make_frames.py OUT_DIR F L: writes pedestal_a.raw, pedestal_b.raw and data.raw
"""

import sys
from pathlib import Path

import numpy as np

out, F, L = Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
PIXELS = 256 * 1024
BITS = np.array([0b00, 0b01, 0b11], dtype=np.uint16) << 14
rng = np.random.default_rng(1)


def pedestal(name):
    base = np.stack([rng.uniform(lo, lo + 1500, PIXELS) for lo in (2000, 14000, 13500)])
    dead = rng.random(PIXELS) < 0.005  # always zero
    stuck = rng.random(PIXELS) < 0.005  # never leaves G0
    frames = []
    for i in range(2 * F * L):
        forced = (1 if i < F * L else 2) if i % F == F - 1 else 0
        mode = np.full(PIXELS, forced)
        wrong = rng.random(PIXELS) < 0.01
        mode[wrong] = rng.integers(0, 3, wrong.sum())
        mode[stuck] = 0
        value = np.clip(rng.normal(base[mode, np.arange(PIXELS)], 20), 1, 0x3FFF)
        frame = value.astype(np.uint16) | BITS[mode]
        frame[(mode == 2) & (rng.random(PIXELS) < 0.01)] &= 0xBFFF  # gain bits 10
        frame[dead | (rng.random(PIXELS) < 0.01)] = 0
        frames.append(frame)
    np.array(frames, dtype=np.uint16).tofile(out / f"{name}.raw")
    return base


base = pedestal("pedestal_a")
pedestal("pedestal_b")
data = [rng.integers(0, 0x10000, PIXELS, dtype=np.uint16) for _ in range(24)]
for _ in range(24):  # photons on a dark image, some in each gain
    mode = rng.choice(3, PIXELS, p=[0.8, 0.15, 0.05])
    signal = rng.exponential(1000, PIXELS) * np.array([1, -1, -1])[mode]
    value = np.clip(base[mode, np.arange(PIXELS)] + signal, 0, 0x3FFF)
    data.append(value.astype(np.uint16) | BITS[mode])
data += [np.full(PIXELS, v, dtype=np.uint16) for v in (0, 0x3FFF, 0x4000, 0x8000, 0xC000, 0xFFFF)]
np.array(data, dtype=np.uint16).tofile(out / "data.raw")
