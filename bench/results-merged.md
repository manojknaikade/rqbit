# perf/merged vs baseline (37bae80 + harness)

Run on 2026-12-16 on an M2 Pro, alternating baseline and merged for each row so both see the same conditions. The other perf sessions were idle; the 1-minute load average was kept under 4.
- Each row: 4 GiB of data, 4 loopback seeders, median of 5 runs, range in brackets.
- "No disk" builds use `_disable_disk_write_net_benchmark`, which turns off disk writes and hash checks.
- Shape A: one file, 256 KiB pieces. Shape B: 8 files, 16 MiB pieces.
- Merged includes: the faster picker (Rank 1), hashing on receive (Rank 2) and rarest-first with W = 8 (Rank 3).

| Row | Base wall | Merged wall | Base MB/s | Merged MB/s | Base user / sys s | Merged user / sys s | pread calls base → merged |
|---|---|---|---|---|---|---|---|
| A in-order | 28.3 s (10.7–28.7) | 19.8 s (11.9–29.6) | 152 | 217 | 5.3 / 39.0 | 4.8 / 30.0 | 65,537 → 1 |
| A random | 19.9 s (16.8–25.5) | 26.7 s (23.6–29.1) | 216 | 161 | 6.6 / 31.0 | 5.8 / 35.7 | 65,537 → 1 |
| A in-order, no disk | 4.49 s (3.97–4.65) | **3.84 s** (3.46–3.88) | 957 | 1118 | 3.9 / 15.0 | **2.9** / 14.1 | 1 → 1 |
| A random, no disk | 5.33 s (5.10–5.42) | **4.96 s** (4.88–5.00) | 806 | 867 | 4.9 / 14.9 | 4.4 / 15.0 | 1 → 1 |
| B in-order | 6.06 s (5.78–6.62) | **5.30 s** (4.86–5.53) | 709 | 811 | 5.0 / 14.8 | 5.1 / 14.6 | 65,544 → 8 |
| B random | 4.35 s (4.31–4.50) | 4.36 s (4.12–4.40) | 987 | 986 | 4.8 / 15.1 | 4.9 / 14.5 | 65,544 → 8 |
| B in-order, no disk | 3.83 s (3.76–3.86) | 3.72 s (3.70–3.79) | 1121 | 1156 | 2.7 / 13.2 | 2.7 / 13.2 | 8 → 8 |
| B random, no disk | 3.81 s (3.75–3.83) | 3.57 s (3.34–3.86) | 1127 | 1204 | 2.8 / 12.9 | 2.4 / 11.1 | 8 → 8 |

## What the numbers show
- **Read-back is gone.** Hash checks no longer read pieces back from disk. The remaining 1 or 8 reads per run happen while the torrent is being set up, before any download starts.
- **Shape B in-order:** 13% faster (709 → 811 MB/s), and the ranges don't overlap.
- **Shape B random:** unchanged.
- **Shape A without disk:** CPU and the picker are the limit here. In-order is 14% faster and uses 27% less user CPU; random is 7% faster.
- **Shape A on disk is too noisy to rank.** Both builds range from about 11 to 30 s. 63–97% of busy time is `pwritev` into one file, and macOS seems to serialize concurrent writes to a single file. Changes to the engine can't show up through that until it is fixed.

## Profile of the merged build (`sample`, 10 s, shares of busy samples)

| Bucket | A | B |
|---|---|---|
| `pwritev` | 63.1% | 21.6% |
| `pread` | 0.0% | 0.0% |
| SHA-1 | 6.2% | 12.9% |
| lock wait (`__psynch_mutexwait`, mostly tokio's blocking pool) | 15.7% | 32.6% |
| `sendto` | 2.2% | 4.7% |
| picker | 0.2% | 0.0% |

## Leads for the next round
1. **Batch chunk writes.** Each 16 KiB chunk is written through its own `block_in_place`, and a third of B's busy time is lock waiting in tokio's blocking pool. Writing a peer's consecutive chunks in one call should cut that.
2. **Single-file writes.** Find out why concurrent `pwritev` calls into one file serialize on macOS. Pre-allocating the file, using larger writes, or using fewer writers per file are options to test.
3. **Rarest-first window W.** The swarm test (`rarest.md` in the perf-session notes folder) found 16 better than 8 (112 s vs 147 s). The code still uses 8.
