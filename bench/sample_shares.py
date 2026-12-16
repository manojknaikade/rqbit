#!/usr/bin/env python3
"""Shares of time in a macOS `sample` call graph.

Usage: python3 -I bench/sample_shares.py <sample.txt>

Inclusive samples per bucket (a node counts once even when the bucket's symbol
recurses), as a share of busy samples: all samples minus those whose top of stack
is an idle wait (condvar, kevent, sleep, workqueue park).
"""

import re
import sys

BUCKETS = {
    "pread": r"\bpread\b|__pread",
    "pwritev": r"pwritev",
    "sendto": r"sendto",
    "write/writev (socket)": r"^(__)?writev?(_nocancel)?\b",
    "recvfrom/read (socket)": r"recvfrom|^(__)?read(_nocancel)?\b",
    "SHA-1": r"SHA1|sha1|Sha1",
    "acquire_piece (picker)": r"acquire_piece|acquire_next_piece|pick_random|iter_queued",
    "mark_chunk_downloaded": r"mark_chunk_downloaded",
    "parking_lot lock wait": r"lock_slow|lock_exclusive_slow|lock_shared_slow|RawRwLock.*slow",
}
IDLE = r"__psynch_cvwait|kevent|__semwait_signal|__workq_kernreturn|mach_msg2_trap|__ulock_wait|nanosleep|__select|poll\b"

LINE = re.compile(r"^([\s+!:|]*)(\d+)\s+(.+?)\s+\(in ")


def parse(path):
    nodes = []  # (depth, count, symbol)
    in_graph = False
    with open(path, errors="replace") as f:
        for line in f:
            if line.startswith("Call graph:"):
                in_graph = True
                continue
            if in_graph and (line.startswith("Total number in stack") or line.startswith("Sort by top of stack")):
                break
            if not in_graph:
                continue
            m = LINE.match(line)
            if m:
                nodes.append((len(m.group(1)), int(m.group(2)), m.group(3).strip()))
    return nodes


def main():
    nodes = parse(sys.argv[1])
    # Leaf (self) samples: a node's count minus its children's counts.
    self_counts = []
    for i, (d, c, _) in enumerate(nodes):
        # Direct children: the following nodes one level down, until depth <= d.
        child = 0
        j = i + 1
        child_depth = None
        while j < len(nodes) and nodes[j][0] > d:
            if child_depth is None:
                child_depth = nodes[j][0]
            if nodes[j][0] == child_depth:
                child += nodes[j][1]
            j += 1
        self_counts.append(max(c - child, 0))

    total = sum(self_counts)
    idle = sum(sc for sc, (_, _, s) in zip(self_counts, nodes) if re.search(IDLE, s))
    busy = total - idle

    print(f"samples total={total} idle={idle} busy={busy}")
    for name, pat in BUCKETS.items():
        rx = re.compile(pat)
        incl = 0
        stack = []  # (depth, matched_or_ancestor_matched)
        for d, c, s in nodes:
            while stack and stack[-1][0] >= d:
                stack.pop()
            anc = bool(stack) and stack[-1][1]
            hit = bool(rx.search(s))
            if hit and not anc:
                incl += c
            stack.append((d, anc or hit))
        share = incl * 100.0 / busy if busy else 0.0
        print(f"{name:28s} {incl:8d}  {share:5.1f}% of busy")

    # Top self-time symbols, busy only.
    agg = {}
    for sc, (_, _, s) in zip(self_counts, nodes):
        if sc and not re.search(IDLE, s):
            agg[s] = agg.get(s, 0) + sc
    print("top self (busy):")
    for s, c in sorted(agg.items(), key=lambda kv: -kv[1])[:15]:
        print(f"  {c * 100.0 / busy if busy else 0:5.1f}%  {s[:100]}")


if __name__ == "__main__":
    main()
