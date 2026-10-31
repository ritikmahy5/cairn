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
It also shows the agents' batch limits, the mutations per batch the index
processes received in the window and the share of those batches that were
duplicates (resent), and how the load was generated: processes (a run
split over several machines and merged) times connections per replica.
Memory is converted here from bytes, never by hand. Runs that fail
`cairn-sim check`, were built from a modified tree or failed an invariant
are listed below the table with the reason.
"""

import argparse
import gzip
import json
import re
import sys
from collections import defaultdict
from pathlib import Path

from runs import batch_limits, copy_load_state, load_runs, load_state

GIB = 2**30


def window_samples(run: dict) -> str:
    """Load samples inside the measurement window, against its length in
    seconds (one sample is due each second)."""
    s = run["summary"]
    with gzip.open(run["dir"] / "timeseries.jsonl.gz", "rt") as f:
        ts = [json.loads(line)["t_ns"] for line in f]
    inside = sum(s["window_start_ns"] <= t <= s["window_end_ns"] for t in ts)
    return f"{inside}/{(s['window_end_ns'] - s['window_start_ns']) // 10**9}"


def _metric(text: str, name: str):
    m = re.search(r"^" + name + r"(?:\{[^}]*\})? (\S+)$", text, re.M)
    return None if m is None else float(m.group(1))


def batches_in_window(run: dict):
    """(mutations per batch, duplicate share of batches) over every index
    process between its first and last scrape in the window, or None if a
    process has fewer than two scrapes there."""
    s = run["summary"]
    t0, ws, we = s["start_unix_ns"], s["window_start_ns"], s["window_end_ns"]
    scrapes = defaultdict(list)
    for f in (run["dir"] / "metrics").iterdir():
        text = f.read_text()
        batches = _metric(text, "cairn_replica_batches_total")
        if batches is None:
            continue  # not an index process
        t = int(re.match(r"# scraped_at \S+ unix_ns (\d+)", text).group(1)) - t0
        if ws <= t <= we:
            scrapes[f.name.rsplit(".", 2)[0]].append((t, batches, _metric(text, "cairn_replica_mutations_applied_total"),
                                                      _metric(text, "cairn_replica_duplicate_batches_total") or 0))
    batches = mutations = duplicates = 0
    for node in {n["node"] for n in s.get("replicas") or []}:
        w = sorted(scrapes.get(node, []))
        if len(w) < 2:
            return None
        batches += w[-1][1] - w[0][1]
        mutations += w[-1][2] - w[0][2]
        duplicates += w[-1][3] - w[0][3]
    return (mutations / batches, duplicates / batches) if batches else None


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
    most, delay = batch_limits(run["dir"])
    per_batch = batches_in_window(run)
    batch = "-" if per_batch is None else f"{per_batch[0]:,.0f}"
    dup = "-" if per_batch is None else f"{per_batch[1]:.1%}"
    load = f"{len(s['extra'].get('load_parts') or [None])} x {s['extra'].get('load_connections', 1)}"
    return [index, f"{workers:,} x {configured // workers:,}/s", str(run["manifest"]["seed"]), f"{most:,} / {delay} ms",
            load, f"{configured:,}", offered, slowest, backlog, window_samples(run), state, batch, dup,
            f"{rss:.1f}", f"{heap:.1f}", f"`{run['dir'].name}`"]


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--results", type=Path, default=Path("results"))
    p.add_argument("--cairn-sim", default="bin/cairn-sim")
    a = p.parse_args()
    runs, excluded = load_runs(a.results / "index-scaling-crossover", False, a.cairn_sim)
    head = ["index", "workers x rate", "seed", "batch limit (mutations / delay)", "load processes x connections",
            "configured/s", "offered/s", "applied/s (slowest copy or all shards)", "backlog at window end",
            "load samples in window", "ended", "mutations per batch", "duplicate batches", "peak RSS GiB",
            "peak heap GiB", "run"]
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))
    for r in sorted(runs, key=lambda r: (r["summary"]["extra"]["labels"]["policy"], r["dir"].name)):
        print("| " + " | ".join(row(r)) + " |")
    for e in excluded:
        print(f"excluded `{e['run_id']}`: {e['reason']}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
