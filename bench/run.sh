#!/usr/bin/env bash
# Loopback download benchmark driver. See bench/results.md.
#
#   bench/run.sh <A|B> [extra leech args...]
#
# Shape A: one file, 256 KiB pieces. Shape B: 8 files, 16 MiB pieces.
# Each shape is SIZE_GIB in total (default 4: the 8 GiB in the plan didn't fit the
# free disk next to the other benchmark clones).
#
# Environment:
#   RUNS=5            leecher runs; the median is reported
#   SIZE_GIB=4        total data per shape (only used when generating data)
#   FEATURES=         cargo features for the example, e.g. _disable_disk_write_net_benchmark
#   PORT=16100        first seeder port (pick another if a sibling bench runs at the same time)
#   SEEDERS=4         seeding sessions
#   SEED_UPLOAD_LIMIT= bytes/s per seeding session
#   LABEL=            name for the summary row (default: shape + args)
#   SAMPLE_SECS=      if set, `sample` the leecher for this many seconds during run 1
#   MAX_LOAD=4        before each run, wait (up to MAX_LOAD_WAIT s, default 1800) until the
#                     1-minute load average is below this; the load at start is logged
#
# Each leecher runs under /usr/bin/time -l. Output dirs are deleted after each run.
# One summary row per invocation is appended to bench/logs/summary.tsv.
set -euo pipefail

SHAPE=${1:?usage: bench/run.sh <A|B> [leech args...]}
shift
RUNS=${RUNS:-5}
SIZE_GIB=${SIZE_GIB:-4}
FEATURES=${FEATURES:-}
PORT=${PORT:-16100}
SEEDERS=${SEEDERS:-4}
LABEL=${LABEL:-"$SHAPE $*"}

ROOT=$(cd "$(dirname "$0")/.." && pwd)
BENCH=$ROOT/bench
DATA=$BENCH/data
LOGS=$BENCH/logs
OUT=$BENCH/out/$SHAPE-$PORT
mkdir -p "$DATA" "$LOGS"

case $SHAPE in
A) PIECE=$((256 * 1024)) ;;
B) PIECE=$((16 * 1024 * 1024)) ;;
*) echo "unknown shape $SHAPE" >&2; exit 2 ;;
esac

# --- test data (random bytes, generated locally) ---
make_data() {
  local mib=$((SIZE_GIB * 1024))
  if [[ $SHAPE == A ]]; then
    if [[ ! -f $DATA/A/shapeA.bin ]]; then
      mkdir -p "$DATA/A"
      dd if=/dev/urandom of="$DATA/A/shapeA.bin" bs=1m count=$mib 2>/dev/null
    fi
    SRC=$DATA/A/shapeA.bin
  else
    if [[ ! -f $DATA/B/file7.bin ]]; then
      mkdir -p "$DATA/B"
      for i in 0 1 2 3 4 5 6 7; do
        dd if=/dev/urandom of="$DATA/B/file$i.bin" bs=1m count=$((mib / 8)) 2>/dev/null
      done
    fi
    SRC=$DATA/B
  fi
}
make_data

# --- build ---
TARGET_DIR=$ROOT/target
if [[ -n $FEATURES ]]; then TARGET_DIR=$ROOT/target/bench-$(echo "$FEATURES" | tr ', ' '__'); fi
CARGO_TARGET_DIR=$TARGET_DIR cargo build --release -q -p librqbit --example bench_loopback \
  ${FEATURES:+--features "$FEATURES"}
BIN=$TARGET_DIR/release/examples/bench_loopback

# --- seeders ---
TORRENT=$BENCH/out/$SHAPE-$PORT.torrent
mkdir -p "$BENCH/out"
SEEDLOG=$LOGS/seed-$SHAPE-$PORT.log
"$BIN" seed --data "$SRC" --torrent-out "$TORRENT" --piece-length "$PIECE" \
  --sessions "$SEEDERS" --port "$PORT" \
  ${SEED_UPLOAD_LIMIT:+--upload-limit "$SEED_UPLOAD_LIMIT"} >"$SEEDLOG" 2>&1 &
SEED_PID=$!
cleanup() { kill "$SEED_PID" 2>/dev/null || true; rm -rf "$OUT"; }
trap cleanup EXIT
for _ in $(seq 600); do
  grep -q SEED_READY "$SEEDLOG" && break
  kill -0 "$SEED_PID" 2>/dev/null || { cat "$SEEDLOG"; exit 1; }
  sleep 0.5
done
grep -q SEED_READY "$SEEDLOG" || { echo "seeders not ready" >&2; exit 1; }

# --- leecher runs ---
STAMP=$(date +%Y%m%d-%H%M%S)
RUNLOGS=()
load1() { sysctl -n vm.loadavg | awk '{print $2}'; }
for run in $(seq "$RUNS"); do
  rm -rf "$OUT"
  waited=0
  while awk -v l="$(load1)" -v m="${MAX_LOAD:-4}" 'BEGIN{exit !(l>=m)}' && ((waited < ${MAX_LOAD_WAIT:-1800})); do
    sleep 5; waited=$((waited + 5))
  done
  echo "run $run: load1=$(load1) waited=${waited}s"
  LOG=$LOGS/$STAMP-$SHAPE-run$run.log
  RUNLOGS+=("$LOG")
  echo "LOAD_AT_START $(load1)" >"$LOG.load"
  /usr/bin/time -l "$BIN" leech --torrent "$TORRENT" --out "$OUT" \
    --seed-port "$PORT" --seed-sessions "$SEEDERS" "$@" >"$LOG" 2>&1 &
  TPID=$!
  if [[ $run == 1 && -n ${SAMPLE_SECS:-} ]]; then
    sleep 1.5
    LPID=$(pgrep -P "$TPID" | head -1 || true)
    if [[ -n $LPID ]]; then
      sample "$LPID" "$SAMPLE_SECS" -mayDie -file "$LOGS/$STAMP-$SHAPE.sample.txt" >/dev/null 2>&1 || true
    fi
  fi
  wait "$TPID"
  grep RESULT "$LOG" | sed "s/^/run $run: /"
  rm -rf "$OUT"
done

python3 -I - "$LABEL" "$FEATURES" "$LOGS/summary.tsv" "${RUNLOGS[@]}" <<'EOF'
import re, statistics, sys, os
label, features, summary, logs = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4:]
rows = []
for p in logs:
    t = open(p).read()
    try:
        load = float(open(p + ".load").read().split()[1])
    except Exception:
        load = float("nan")
    m = re.search(r"^RESULT (.*)$", t, re.M)
    r = dict(kv.split("=", 1) for kv in m.group(1).split())
    def tl(pat, conv=float):
        m = re.search(pat, t, re.M)
        return conv(m.group(1)) if m else float("nan")
    r["user"] = tl(r"([\d.]+) user")
    r["sys"] = tl(r"([\d.]+) sys")
    r["rss_mb"] = tl(r"^\s*(\d+)\s+maximum resident set size") / 1e6
    r["vcsw"] = tl(r"^\s*(\d+)\s+voluntary context switches")
    r["ivcsw"] = tl(r"^\s*(\d+)\s+involuntary context switches")
    r["instr_g"] = tl(r"^\s*(\d+)\s+instructions retired") / 1e9
    r["load1"] = load
    rows.append(r)
cols = ["wall_s", "mb_s", "user", "sys", "vcsw", "ivcsw", "instr_g", "rss_mb",
        "pread_n", "pread_bytes", "pwrite_n", "pwrite_bytes", "zero_permit_pct",
        "avg_busy_permits", "load1"]
med = {c: statistics.median(float(r[c]) for r in rows) for c in cols}
spread = (min(float(r["wall_s"]) for r in rows), max(float(r["wall_s"]) for r in rows))
new = not os.path.exists(summary)
with open(summary, "a") as f:
    if new:
        f.write("\t".join(["label", "features", "runs", "wall_min", "wall_max"] + cols) + "\n")
    f.write("\t".join([label, features or "-", str(len(rows)), f"{spread[0]:.2f}", f"{spread[1]:.2f}"]
                      + [f"{med[c]:.3f}" for c in cols]) + "\n")
print(f"MEDIAN {label} [{features or '-'}] n={len(rows)} wall={med['wall_s']:.2f}s "
      f"({spread[0]:.2f}-{spread[1]:.2f}) {med['mb_s']:.0f} MB/s user={med['user']:.2f} sys={med['sys']:.2f} "
      f"ivcsw={med['ivcsw']:.0f} pread_n={med['pread_n']:.0f} pwrite_n={med['pwrite_n']:.0f} "
      f"zero_permits={med['zero_permit_pct']:.2f}% busy={med['avg_busy_permits']:.2f} load1={med['load1']:.1f}")
EOF
