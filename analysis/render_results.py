#!/usr/bin/env python3
"""Writes the README's results table from the run directories.

    python analysis/render_results.py [--results DIR] [--cairn-sim BIN] [--check]

Every number in the README's results section is written by this script,
between the markers <!-- results:begin --> and <!-- results:end -->, from
summary.json files of runs that pass `cairn-sim check`, were built from a
clean tree and passed every invariant. Each row names the runs it was
computed from. The rows are declared in ROWS below: an experiment, which runs
(by their labels), which metric, and how the runs combine (the median over
seeds). A row no usable run matches is an error, not a missing line.

--check exits non-zero if the README is not what the runs produce.
"""

import argparse
import json
import statistics
import sys
from pathlib import Path

from runs import load_runs

ROOT = Path(__file__).resolve().parent.parent
BEGIN, END = "<!-- results:begin -->", "<!-- results:end -->"


def path(summary: dict, dotted: str):
    """The value at a dotted path such as extra.labels.segment_len; list
    elements are numbered (faults.0.kind)."""
    v = summary
    for part in dotted.split("."):
        if isinstance(v, list):
            v = v[int(part)] if part.isdigit() and int(part) < len(v) else None
        elif isinstance(v, dict):
            v = v.get(part)
        else:
            return None
    return v


def fault(kind: str, **fields):
    """Selects runs whose first fault is of kind, with the given fields."""
    where = {"extra.labels.faults.0.kind": kind}
    where.update({f"extra.labels.faults.0.{k}": v for k, v in fields.items()})
    return where


SIM = "simulation, synthetic cost model"
# (experiment, setting shown, selection, metric, format, mode note)
ROWS = [
    ("staleness", "no injected ingest lag", fault("link_delay", delay_ms=0), "reuse_ratio", "{:.3f}", SIM),
    ("staleness", "1 s ingest lag", fault("link_delay", delay_ms=1000), "reuse_ratio", "{:.3f}", SIM),
    ("staleness", "30 s ingest lag", fault("link_delay", delay_ms=30000), "reuse_ratio", "{:.3f}", SIM),
    ("staleness", "30 s ingest lag", fault("link_delay", delay_ms=30000), "false_positive_reuse", "{:.4f}", SIM),
    ("staleness", "30 s ingest lag", fault("link_delay", delay_ms=30000), "index_false_negative", "{:.3f}", SIM),
    ("fault-recovery", "no fault, cairn", {"extra.policy": "cairn", "extra.labels.faults": []}, "reuse_ratio", "{:.3f}", SIM),
    ("fault-recovery", "no fault, least-loaded", {"extra.policy": "least_loaded", "extra.labels.faults": []}, "reuse_ratio",
     "{:.3f}", SIM),
    ("fault-recovery", "routers cut off from one shard for 30 s", fault("partition", to="replica-1-*"), "reuse_ratio", "{:.3f}", SIM),
    ("fault-recovery", "re-sharding 8 to 10 shards, routers told 15 s late", fault("reshard"), "reuse_ratio", "{:.3f}", SIM),
    ("staleness", "every agent cut off from every replica for 30 s, anti-entropy every 5 s",
     dict(fault("partition", until_s=90), **{"extra.labels.anti_entropy_interval_s": 5}), "index_false_negative", "{:.3f}", SIM),
    ("segment-length", "segments of 1 block", {"extra.labels.segment_len": 1}, "segments_per_request", "{:.1f}", SIM),
    ("segment-length", "segments of 16 blocks", {"extra.labels.segment_len": 16}, "segments_per_request", "{:.1f}", SIM),
    ("segment-length", "segments of 256 blocks", {"extra.labels.segment_len": 256}, "segments_per_request", "{:.1f}", SIM),
]

METRIC_NAMES = {
    "reuse_ratio": "reuse ratio", "false_positive_reuse": "false-positive reuse",
    "index_false_negative": "index false negatives", "segments_per_request": "index lookups per request",
}


# Recovery times come from analysis/recovery.py, which applies the same rules
# to the runs it uses: (fault kind, where it applies, setting shown).
RECOVERY = [
    ("replica_restart", {"node": "replica-0-0"}, "an index replica restarts empty"),
    ("link_loss", {"from": "agents"}, "half of the batches to one shard lost for 30 s"),
    ("partition", {"from": "agents"}, "agents cut off from one shard for 30 s"),
    ("partition", {"from": "routers"}, "routers cut off from one shard for 30 s"),
    ("worker_restart", {}, "32 of 1,024 workers restart empty"),
    ("worker_crash", {}, "32 of 1,024 workers crash for good"),
    ("reshard", {}, "re-sharding 8 to 10 shards, routers told 15 s late"),
]


def recovery_rows(results: Path) -> list:
    path = results / "fault-recovery" / "figures" / "recovery.json"
    data = json.loads(path.read_text())
    lines = []
    for kind, where, setting in RECOVERY:
        rows = [r for r in data["faults"] if r["fault"]["kind"] == kind and all(r["fault"].get(k) == v for k, v in where.items())]
        if len(rows) != 1:
            raise SystemExit(f"render_results: {path} has {len(rows)} entries for {kind} {where}, want 1")
        r = rows[0]
        value = "not within the run" if r["recovered_after_s"] is None else f"{r['recovered_after_s']} s after the {r['measured_from']}"
        ids = ", ".join(f"`{i}`" for i in r["runs"])
        lines.append(f"| fault-recovery | {setting} | recovery time (reuse back within 5% of fault-free for 30 s) | "
                     f"{value} (median curve of {r['seeds']} seeds) | {SIM} | {ids} |")
    return lines


def render(results: Path, cairn_sim: str) -> str:
    cache = {}
    lines = ["| Experiment | Setting | Metric | Value | Mode | Runs |", "|---|---|---|---|---|---|"]
    for experiment, setting, where, metric, fmt, mode in ROWS:
        if experiment not in cache:
            cache[experiment], _ = load_runs(results / experiment, False, cairn_sim)
        runs = [r for r in cache[experiment] if all(path(r["summary"], k) == v for k, v in where.items())]
        values = [path(r["summary"], metric) for r in runs]
        if not runs or any(v is None for v in values):
            raise SystemExit(f"render_results: no usable {experiment} run has {metric} for {where}")
        value = statistics.median(values)
        shown = fmt.format(value) + (f" (median of {len(runs)})" if len(runs) > 1 else "")
        ids = ", ".join(f"`{r['dir'].name}`" for r in runs)
        lines.append(f"| {experiment} | {setting} | {METRIC_NAMES.get(metric, metric)} | {shown} | {mode} | {ids} |")
    lines += recovery_rows(results)
    return "\n".join(lines) + "\n"


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--results", default=str(ROOT / "results"))
    p.add_argument("--cairn-sim", default=str(ROOT / "bin" / "cairn-sim"))
    p.add_argument("--readme", default=str(ROOT / "README.md"))
    p.add_argument("--check", action="store_true")
    args = p.parse_args()
    if not Path(args.cairn_sim).is_file():
        print(f"render_results: {args.cairn_sim} not found; run `make build` first", file=sys.stderr)
        return 1
    readme = Path(args.readme).read_text()
    if readme.count(BEGIN) != 1 or readme.count(END) != 1 or readme.index(BEGIN) > readme.index(END):
        print(f"render_results: {args.readme} needs exactly one {BEGIN} … {END} section", file=sys.stderr)
        return 1
    head, rest = readme.split(BEGIN)
    _, tail = rest.split(END)
    updated = head + BEGIN + "\n" + render(Path(args.results), args.cairn_sim) + END + tail
    if args.check:
        if updated != readme:
            print("render_results: the README's results section is not what the runs produce", file=sys.stderr)
            return 1
        return 0
    Path(args.readme).write_text(updated)
    print(f"wrote the results section of {args.readme}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
