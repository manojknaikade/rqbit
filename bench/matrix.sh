#!/usr/bin/env bash
# The full baseline + Rank 4 matrix behind bench/results.md.
cd "$(dirname "$0")/.."
NB=_disable_disk_write_net_benchmark
r() { local label=$1; shift; LABEL="$label" bash bench/run.sh "$@" || echo "FAILED $label"; }
r "A in-order" A
r "A random" A --random-order
r "B in-order" B
r "B random" B --random-order
FEATURES=$NB r "A in-order nodisk" A
FEATURES=$NB r "A random nodisk" A --random-order
FEATURES=$NB r "B in-order nodisk" B
FEATURES=$NB r "B random nodisk" B --random-order
RUNS=1 SAMPLE_SECS=10 r "A in-order sample" A
RUNS=1 SAMPLE_SECS=10 r "B in-order sample" B
r "B in-order blocking=8" B --blocking 8
r "B in-order blocking=16" B --blocking 16
r "B in-order blocking=32" B --blocking 32
echo MATRIX_DONE
