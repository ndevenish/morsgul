"""compare.py CPP_DIR RUST_DIR MODES: compare messages saved by morgul-check --record

MODES is the mode of each run, e.g. pedestal,normal,raw
"""

import json
import struct
import sys
from pathlib import Path

import numpy as np

cpp, rust, modes = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3].split(",")


def messages(path):
    data, at, out = path.read_bytes(), 0, {}
    while at < len(data):
        h, c = struct.unpack_from("<II", data, at)
        header = json.loads(data[at + 8 : at + 8 + h])
        out[header["frameIndex"]] = header, data[at + 8 + h : at + 8 + h + c]
        at += 8 + h + c
    return out


def blocks(chunk):
    at, out = 12, []
    while at < len(chunk):
        (n,) = struct.unpack_from(">I", chunk, at)
        out.append(chunk[at + 4 : at + 4 + n])
        at += 4 + n
    return out


def cpp_ran_out_of_room(a, b):
    """C++ morgul's buffer is too small for an image of pure noise. The blocks at the
    end that do not fit come out empty, which it does not notice."""
    a, b = blocks(a), blocks(b)
    return len(a) == len(b) == 64 and all(x == y or not x for x, y in zip(a, b))


names = sorted(p.name for p in cpp.iterdir())
good = names == sorted(p.name for p in rust.iterdir()) and len(names) > 0
print(f"{len(names)} streams of runs from C++, the same from Rust: {good}")
for run, mode in enumerate(modes):
    images = missing = headers = chunks = overflows = streams = 0
    distinct = set()
    for name in (n for n in names if n.startswith(f"{run}_")):
        a, b = messages(cpp / name), messages(rust / name)
        streams += 1
        missing += len(a.keys() ^ b.keys())
        for i in a.keys() & b.keys():
            (ha, ca), (hb, cb) = a[i], b[i]
            images += 1
            corrected = hb.pop("corrected")
            headers += ha != hb or corrected != (mode == "normal")
            if ca != cb:
                if cpp_ran_out_of_room(ca, cb):
                    overflows += 1
                else:
                    chunks += 1
            distinct.add(hash(ca))
    good &= images > 0 and not (missing or headers or chunks)
    print(
        f"run {run} {mode}: {streams} streams, {images} images ({len(distinct)} distinct), "
        f"{missing} only in one, {headers} headers differ, {chunks} images differ"
        + (f", {overflows} did not fit in C++'s buffer" if overflows else "")
    )
print("IDENTICAL, apart from any that did not fit" if good else "DIFFERENT")
sys.exit(not good)
