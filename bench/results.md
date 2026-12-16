# Loopback benchmark results

Fork rev: 37bae80 plus the harness only (`perf/bench`; no engine changes).
Machine: Apple M2 Pro, 10 cores, 16 GiB RAM, internal SSD (APFS). Date: 2026-12-16.

## Setup

- `bench/run.sh <A|B> [leech args]` (driven by `bench/matrix.sh`). Seeder process: 4
  sessions on 127.0.0.1:17100–17103, DHT/LSD off, no upload limit. Leecher: separate
  process, one session, peers = the 4 seeders, fresh output dir per run, deleted afterwards.
- **Shapes are 4 GiB, not the plan's 8 GiB**: the disk had 35–37 GiB free and three
  sibling clones also needed scratch space. Source data is random bytes from `/dev/urandom`.
  - **A**: one 4 GiB file, 256 KiB pieces (16,384 pieces).
  - **B**: 8 × 512 MiB files, 16 MiB pieces (256 pieces).
- 5 leecher runs per row; the table shows medians, with the wall-time range.
- `/usr/bin/time -l` for CPU and context switches; the `instructions retired` figure includes kernel work.
- Storage counts come from the counting `StorageFactory` wrapper in `examples/bench_loopback.rs`.
  `pwrite_n` counts `pwrite_all_vectored` calls (one per 16 KiB chunk), `pread_n` counts `pread_exact`.
- Permits: a plain thread reads `session.blocking_spawner().semaphore().available_permits()`
  every 10 ms. "0 free" is the share of samples with no permit free. "Avg busy" is
  `permits − available`, averaged over the samples.
- **Noise.** Three sibling sessions were building and benchmarking on the same machine.
  Before each run the script waited until the 1-minute load average was below 4 (median
  load at start: 3.8–3.9). The first two A in-order runs hit the 30-minute wait cap and ran
  at load 6.5. Shape A on disk is still noisy (13–30 s), so compare medians loosely and
  trust the call counts and permit numbers more than the A wall times.
- The seeders run on the same machine (in a separate process) and share the CPU and page cache.
- The `_disable_disk_write_net_benchmark` binary was linked with the Command Line Tools
  (`DEVELOPER_DIR`) while Xcode was broken. rustc does the codegen either way.

## Baseline

| Row | Wall median (range) | MB/s | user s | sys s | invol. ctx sw | instr (G) | pread n | pwrite n | permits 0 free | avg busy / 8 |
|---|---|---|---|---|---|---|---|---|---|---|
| A in-order | 20.07 (13.46–29.57) | 214 | 6.02 | 27.09 | 1.12 M | 127 | 65,537 | 262,144 | 0% | 3.08 |
| A random | 25.11 (21.20–30.34) | 171 | 6.38 | 36.38 | 1.52 M | 221 | 65,537 | 262,268 | 0% | 3.63 |
| B in-order | 9.38 (8.03–9.62) | 458 | 5.43 | 14.46 | 1.04 M | 51 | 65,544 | 262,151 | 0% | 1.00 |
| B random | 4.72 (4.53–5.10) | 910 | 4.80 | 15.57 | 0.79 M | 45 | 65,544 | 262,151 | 0% | 2.27 |
| A in-order, no disk | 4.53 (4.49–4.61) | 948 | 3.90 | 14.71 | 0.98 M | 44 | 1 | 0 | 0% | 2.46 |
| A random, no disk | 5.39 (5.26–9.22) | 796 | 4.67 | 13.77 | 1.03 M | 49 | 1 | 0 | 0% | 2.52 |
| B in-order, no disk | 7.97 (3.86–8.99) | 539 | 3.19 | 10.31 | 0.94 M | 29 | 8 | 0 | 0% | 0.31 |
| B random, no disk | 4.13 (3.54–4.36) | 1040 | 2.58 | 10.16 | 0.72 M | 23 | 8 | 0 | 0% | 1.52 |

Peak RSS of the leecher was 11–13 MB in every row.

Readings:
- **Read-back is visible in the counts.** Every on-disk run does 65.5k `pread`s, one per
  64 KiB of data (`check_piece`'s 64 KiB buffer), which is 4 GiB read back, on top of 262k
  `pwritev`s (one per 16 KiB chunk). Rank 2 targets the first number.
- **Disk dominates shape A.** Removing disk writes and hashing takes A from about 20 s to
  4.5 s (4.4×). On B the difference is small: 9.4 s → 8.0 s in-order and 4.7 s → 4.1 s random.
- **In-order is about 2× slower than random on B**, with or without disk. That makes it a
  network or protocol effect (piece assignment and stealing across 4 seeders with 16 MiB
  pieces), not a disk effect. B in-order without disk is bimodal (3.9 s or 8–9 s). This was
  not investigated further. It is worth a look for whoever touches the picker.
- **Random is slower than in-order on shape A** (25 s vs 20 s, sys 36 s vs 27 s). The
  picker cannot explain that: at 16k pieces the whole random picking costs about 1 G
  instructions, against the +94 G measured. The extra is kernel time in `pwritev`, from
  scattered writes into one large file.

## Where the time goes (`sample <pid> 10`, in-order, run 1 of a separate single-run set)

Shares are of *non-idle* stack samples across all leecher threads. Idle means the top of
the stack is a condvar, kevent, workqueue or sleep wait. These are wall-time shares, not
CPU: a thread blocked inside `pwritev` counts as `pwritev`.

| Bucket | Shape A (191 MB/s run) | Shape B (253 MB/s run) |
|---|---|---|
| `pwritev` | **96.6%** | 22.4% |
| `pread` | 0.1% | 2.8% |
| `sendto` | 0.2% | 3.3% |
| SHA-1 (`AccelerateCrypto_SHA1_compress`) | 0.7% | 9.1% |
| `acquire_piece` / picker | 0.4% | 0.0% |
| tokio blocking-pool mutex (`__psynch_mutexwait` under `blocking::pool`) | ~0% | **33–37%** |
| `readv` (socket receive) | 0.3% | 6.2% |

- **Shape A: writers pile up in `pwritev` on the single file.** With 8 files (B) the
  `pwritev` share drops to 22%. Concurrent positioned writes to one APFS file look
  serialized in the kernel. The profile shows the symptom; the kernel lock itself was not
  traced. This, not the picker, caps single-file torrents in this setup.
- **Shape B: a third of non-idle time is tokio's blocking-pool mutex.** These are threads
  in `blocking::pool::Spawner::spawn_blocking` (called when `block_in_place` hands off the
  worker) and in `blocking::pool::Inner::run` (blocking threads parking and waking). That is
  the per-16-KiB-chunk `block_in_place` churn described in the plan's "possible follow-up".
  At this point it is a stronger lead than Rank 4.
- **The picker is negligible at 16k pieces** (0.4% on A). It matters at 200k pieces; see the
  microbenchmark.
- **SHA-1 is 9% on B** and mostly runs inside the read-back path, so Rank 2 spreads it out
  but does not remove it.

## Picker microbenchmark

`cargo test --release -p librqbit --lib bench_acquire_piece -- --ignored --nocapture`
(200k pieces in one file, first half done, 50 peers with random half bitfields, 2,000 picks
kept in flight):

| Mode | ns per `acquire_piece` (4 runs) |
|---|---|
| in-order | 507,000 – 532,000 |
| random | 861,000 – 884,000 |

At 400 picks/s (100 MB/s with 256 KiB pieces) that is 20% of a core in-order and 35% random,
all of it under the torrent write lock. The plan's estimate of 10–20% was, if anything, low.

## Rank 4: blocking-permit limit (shape B, in-order, 5 runs each)

| `--blocking` | Wall median (range) | MB/s | sys s | permits 0 free | avg busy |
|---|---|---|---|---|---|
| 8 | 7.79 (5.34–9.27) | 552 | 14.79 | 0% | 1.27 / 8 |
| 16 | 8.91 (5.34–9.47) | 482 | 14.67 | 0% | 0.96 / 16 |
| 32 | 6.87 (4.98–8.69) | 625 | 15.56 | 0% | 1.60 / 32 |

**Verdict: drop Rank 4.** Across all 57 leecher runs in this matrix (50,625 samples at
10 ms) the 8 permits were **never** all taken: 0 samples with zero free. The most ever
busy on average was 3.6 of 8 (shape A random). On B, 16 and 32 permits change nothing
beyond noise: the three ranges overlap almost completely, and 16 was the slowest median.
The plan's back-of-envelope figure (about 0.6 permits busy on B) was low, because
permits are also held across every chunk `pwritev`, but the conclusion is the same:
nothing queues on the semaphore. The cost that does show up in the same path is the
tokio blocking-pool handoff (above), which more permits would make worse, not better.

## Not done

- Step 0.6 (`timed_existence` lock hold times) was not run; it was not in this session's brief.
- `fs_usage` cross-check: needs `sudo`, which the user has to run themselves.
- Rank 3's swarm setup (capped seeder, 6 leechers trading) is supported by the harness
  (`--peers`, `--listen-port`, `--linger-secs`, `SEED_UPLOAD_LIMIT`) but was not run here.
