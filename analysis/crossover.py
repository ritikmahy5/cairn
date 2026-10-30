#!/usr/bin/env python3
"""Prints every usable index-scaling-crossover run as one table row.

    python analysis/crossover.py [--results DIR] [--cairn-sim BIN]

A row is one run: the index (full copies applied by K goroutines, or S
shards), the load (workers x mutations per second each), what was offered
against what was configured, the slowest copy or shard's applied rate,
the backlog left at the end of the measurement window, how many of the
load generator's once-a-second samples fell in the window (far fewer than
one a second means the generator itself stalled, so its rates are coarse
and the run says as much about the generator as the index), how the run ended
(analysis/runs.py: copy_load_state for full copies, load_state for
shards), and the largest resident set and Go heap of any index process.
Memory is converted here from bytes, never by hand. Runs that fail
`cairn-sim check`, were built from a modified tree or failed an invariant
are listed below the table with the reason.
"""

import argparse
import gzip
import json
import sys
from pathlib import Path

from runs import copy_load_state, load_runs, load_state

GIB = 2**30


def window_samples(run: dict) -> str:
    """Load samples inside the measurement window, against its length in
    seconds (one sample is due each second)."""
    s = run["summary"]
    with gzip.open(run["dir"] / "timeseries.jsonl.gz", "rt") as f:
        ts = [json.loads(line)["t_ns"] for line in f]
    inside = sum(s["window_start_ns"] <= t <= s["window_end_ns"] for t in ts)
    return f"{inside}/{(s['window_end_ns'] - s['window_start_ns']) // 10**9}"


def row(run: dict) -> list:
    s = run["summary"]
    labels = s["extra"]["labels"]
    workers = labels["workers"]
    configured = s["extra"]["configured_per_s"]
    full = labels["policy"] == "full_replica"
    index = (f"full copy x {labels['index_nodes']}, {labels.get('full_replica_threads', 1)} goroutines" if full
             else f"{labels['index_shards']} shards")
    nodes = s.get("replicas") or []
    applied = [n["applied_per_s"] for n in nodes]
    window_s = (s["window_end_ns"] - s["window_start_ns"]) / 1e9
    if s["offered_per_s"] is None or not applied or None in applied:
        state, slowest = "unmeasured", "-"
    else:
        state = copy_load_state(s) if full else load_state(s)
        slowest = f"{min(applied):,.0f}" if full else f"{sum(applied):,.0f} (sum)"
    offered = "-" if s["offered_per_s"] is None else f"{s['offered_per_s']:,.0f} ({s['offered_per_s'] / configured:.0%})"
    backlog = "-" if s["backlog_end"] is None or s["offered_per_s"] is None else \
        f"{s['backlog_end'] / (s['offered_per_s'] * window_s):.1%}"
    rss = max((n["max_rss_bytes"] or 0 for n in nodes), default=0) / GIB
    heap = max((n["max_heap_inuse_bytes"] or 0 for n in nodes), default=0) / GIB
    blocks = run["manifest"].get("blocks_per_worker", "")
    return [index, f"{workers:,} x {configured // workers:,}/s", str(run["manifest"]["seed"]), f"{configured:,}",
            offered, slowest, backlog, window_samples(run), state, f"{rss:.1f}", f"{heap:.1f}", f"`{run['dir'].name}`"]


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--results", type=Path, default=Path("results"))
    p.add_argument("--cairn-sim", default="bin/cairn-sim")
    a = p.parse_args()
    runs, excluded = load_runs(a.results / "index-scaling-crossover", False, a.cairn_sim)
    head = ["index", "workers x rate", "seed", "configured/s", "offered/s", "applied/s (slowest copy or all shards)",
            "backlog at window end", "load samples in window", "ended", "peak RSS GiB", "peak heap GiB", "run"]
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))
    for r in sorted(runs, key=lambda r: (r["summary"]["extra"]["labels"]["policy"], r["dir"].name)):
        print("| " + " | ".join(row(r)) + " |")
    for e in excluded:
        print(f"excluded `{e['run_id']}`: {e['reason']}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
