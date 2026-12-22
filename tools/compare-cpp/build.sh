#!/bin/bash
# build.sh OUT_DIR [MORGUL_DIR]: compile the harness with the flags that C++ morgul was
# configured with. Reads its _build directory, but writes only to OUT_DIR.
set -e
HERE=$(cd "$(dirname "$0")" && pwd); mkdir -p "$1"; OUT=$(cd "$1" && pwd)
MORGUL=$(cd "${2:-$HERE/../../../morgul}" && pwd); cd "$MORGUL/_build"
command_for() { ninja -t commands morgul-cuda | grep -- "-c $MORGUL/cuda/$1\b" | sed 's/ -MD.* -c / -c /; s/ -c .*//'; }
CXX=$(command_for live.cxx); NVCC=$(command_for kernels.cu)
# eval, as the commands have quotes in them
eval "$CXX -x c++ -I'$MORGUL/cuda' -c '$HERE/harness.cxx' -o '$OUT/harness.o'" &
for f in calibration hdf5_tools util; do eval "$CXX -x c++ -c '$MORGUL/cuda/$f.cxx' -o '$OUT/$f.o'" & done
eval "$NVCC -x cu -c '$MORGUL/cuda/kernels.cu' -o '$OUT/kernels.o'" &
for job in $(jobs -p); do wait "$job"; done
LINK=$(ninja -t commands morgul-cuda | grep -- "-o morgul-cuda " | sed 's/^: && //; s/ && :$//; s/-Wl,--dependency-file=[^ ]*//')
LINK=${LINK/CMakeFiles\/morgul-cuda.dir\/cuda\/main.cxx.o/$OUT/*.o}
LINK=${LINK/ liblibmorgul.a/}
eval "${LINK/-o morgul-cuda/-o $OUT/harness}"
