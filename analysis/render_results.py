#!/usr/bin/env python3
"""Writes the results tables of the README and docs/results.md from the runs.

    python analysis/render_results.py [--results DIR] [--cairn-sim BIN] [--check]

Every number in those tables is written by this script, from summary.json
files of runs that pass `cairn-sim check`, were built from a clean tree and
passed every invariant; each row names the runs it was computed from. The
README gets every row between <!-- results:begin --> and <!-- results:end -->;
docs/results.md gets each experiment's rows between
<!-- results:<experiment>:begin --> and <!-- results:<experiment>:end -->. The
rows are declared in ROWS below: an experiment, which runs (by their labels),
which metric, and how the runs combine (the median over seeds). A row no
usable run matches is an error, not a missing line. Rows about the trace
itself are computed from the trace file, whose SHA-256 must be the one
scripts/fetch_traces.sh records, and cite it.

--check exits non-zero if a file is not what the runs produce.
"""

import argparse
import hashlib
import json
import re
import statistics
import sys
from pathlib import Path

from runs import FALLS_BEHIND, GENERATOR_BOUND, KEEPS_UP, batch_limits, load_runs, load_state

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
CAL = "simulation, cost model calibrated on vLLM"


def ms(v):
    return f"{v / 1e6:,.0f} ms"


def sel(workers, policy):
    return {"extra.labels.workers": workers, "extra.policy": policy}
# (experiment, setting shown, selection, metric, format, mode note); rows in
# DETAIL below go to docs/results.md only.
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
    ("routing-quality-sensitivity", "16 workers, random", sel(16, "random"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-sensitivity", "16 workers, full replica of the index", sel(16, "full_replica"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-sensitivity", "16 workers, cairn", sel(16, "cairn"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-sensitivity", "16 workers, oracle", sel(16, "oracle"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-sensitivity", "64 workers, random", sel(64, "random"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-sensitivity", "64 workers, cairn", sel(64, "cairn"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-sensitivity", "16 workers, random", sel(16, "random"), "ttft_ns.p50", ms, CAL),
    ("routing-quality-sensitivity", "16 workers, cairn", sel(16, "cairn"), "ttft_ns.p50", ms, CAL),
    ("routing-quality", "256 workers, random", sel(256, "random"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality", "256 workers, cairn", sel(256, "cairn"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality", "256 workers, oracle", sel(256, "oracle"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality", "1,024 workers, random", sel(1024, "random"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality", "1,024 workers, cairn", sel(1024, "cairn"), "reuse_ratio", "{:.3f}", CAL),
    ("segment-length", "segments of 1 block", {"extra.labels.segment_len": 1}, "segments_per_request", "{:.1f}", SIM),
    ("segment-length", "segments of 16 blocks", {"extra.labels.segment_len": 16}, "segments_per_request", "{:.1f}", SIM),
    ("segment-length", "segments of 256 blocks", {"extra.labels.segment_len": 256}, "segments_per_request", "{:.1f}", SIM),
]

POLICIES = [("random", "random"), ("least_loaded", "least-loaded"), ("full_replica", "full replica of the index"),
            ("cells", "cells"), ("cairn", "cairn"), ("oracle", "oracle")]
DETAIL = [(exp, f"{n:,} workers, {name}", sel(n, pol), metric, fmt, CAL)
          for exp, sizes in (("routing-quality-sensitivity", (8, 16, 32, 64)), ("routing-quality", (256, 1024)))
          for metric, fmt in (("reuse_ratio", "{:.3f}"), ("ttft_ns.p50", ms))
          for n in sizes for pol, name in POLICIES]

METRIC_NAMES = {
    "reuse_ratio": "reuse ratio", "false_positive_reuse": "false-positive reuse",
    "index_false_negative": "index false negatives", "segments_per_request": "index lookups per request",
    "ttft_ns.p50": "simulated time to first token, median",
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
        if not r["dropped"]:
            value = "no measurable drop"
        ids = ", ".join(f"`{i}`" for i in r["runs"])
        lines.append(("fault-recovery", f"| fault-recovery | {setting} | recovery time (reuse back within 5% of fault-free for 30 s) | "
                                        f"{value} (median curve of {r['seeds']} seeds) | {SIM} | {ids} |"))
    return lines


# Index scaling, shown as what the replicas applied against what was
# offered and how each run ended (analysis/runs.py load_state); a point run
# with several seeds shows the medians, how many runs ended which way and
# the range of the applied rate. README rows only; docs/results.md gets
# every point. (shards, workers, mutations per worker per second, most
# mutations per batch, longest batch delay in ms)
SCALING = [(1, 1024, 500, 256, 5), (1, 1024, 2500, 256, 5), (4, 1024, 2500, 256, 5), (8, 1024, 2500, 256, 5),
           (4, 1024, 2500, 4096, 200), (4, 4096, 500, 256, 5)]


def scaled(runs) -> str:
    """One point's value: applied against offered, and how the runs ended."""
    states = [load_state(r["summary"]) for r in runs]
    applied = [r["summary"]["applied_per_s"] for r in runs]
    offered = [r["summary"]["offered_per_s"] for r in runs]
    if len(runs) == 1:
        return f"{applied[0]:,.0f}/s of {offered[0]:,.0f}/s offered ({states[0]})"
    ended = ", ".join(f"{s} in {states.count(s)}" for s in (KEEPS_UP, FALLS_BEHIND, GENERATOR_BOUND) if s in states)
    return (f"{statistics.median(applied):,.0f}/s of {statistics.median(offered):,.0f}/s offered, medians of "
            f"{len(runs)} runs ({ended}); applied {min(applied):,.0f}-{max(applied):,.0f}/s")


def scaling_rows(results: Path, cairn_sim: str, points=SCALING) -> list:
    runs, _ = load_runs(results / "index-scaling", False, cairn_sim)

    def point(r):
        labels = r["summary"]["extra"]["labels"]
        workers = labels["workers"]
        return (labels["shards"], workers, r["summary"]["extra"]["configured_per_s"] // workers) + batch_limits(r["dir"])

    by_point = {}
    for r in runs:
        by_point.setdefault(point(r), []).append(r)
    lines = []
    for p in (sorted(by_point) if points is None else points):
        rs = sorted(by_point.get(p, []), key=lambda r: r["manifest"]["seed"])
        if not rs:
            raise SystemExit(f"render_results: no usable index-scaling run for {p}")
        shards, workers, rate, most, delay = p
        setting = (f"{shards} shard{'s' if shards > 1 else ''}, {workers:,} workers x {rate:,} mutations/s each, "
                   f"batches of up to {most:,} mutations or {delay} ms")
        mode = f"live, every process on one {rs[0]['manifest']['host']['cores']}-core machine, loopback"
        ids = ", ".join(f"`{r['dir'].name}`" for r in rs)
        lines.append(("index-scaling", f"| index-scaling | {setting} | mutations applied by the index | {scaled(rs)} | "
                                       f"{mode} | {ids} |"))
    return lines


TRACE = "traces/mooncake/mooncake_trace.jsonl"


def trace_rows() -> list:
    """Facts about the trace itself, cited by the file's SHA-256."""
    data = (ROOT / TRACE).read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    recorded = re.search(r"mooncake_trace\.jsonl ([0-9a-f]{64})", (ROOT / "scripts" / "fetch_traces.sh").read_text())
    if not recorded or recorded.group(1) != digest:
        raise SystemExit(f"render_results: {TRACE} is not the trace scripts/fetch_traces.sh records")
    rows = [json.loads(line) for line in data.decode().splitlines() if line.strip()]
    seen, reused, total, first = set(), 0, 0, {}
    for r in rows:
        ids, n = r["hash_ids"], r["input_length"]
        k = 0
        # A trace id stands for 512 tokens; a partial last block is never reused.
        while k < len(ids) and (k < len(ids) - 1 or n % 512 == 0) and ids[k] in seen:
            k += 1
        reused, total = reused + k * 512, total + n
        first[ids[0]] = first.get(ids[0], 0) + 1
        seen.update(ids)
    top3 = sum(sorted(first.values(), reverse=True)[:3])
    cite = f"trace `{TRACE}` (SHA-256 `{digest[:12]}…`)"
    return [("trace", f"| trace | every block ever computed cached on every worker at once | reuse ceiling | {reused / total:.3f} | "
                      f"computed from the trace | {cite} |"),
            ("trace", f"| trace | requests starting with one of the 3 most common first blocks | share of requests | "
                      f"{top3 / len(rows):.1%} | computed from the trace | {cite} |")]


def render(results: Path, cairn_sim: str, rows=None) -> list:
    """Every row, as (experiment, table line)."""
    cache = {}
    out = []
    for experiment, setting, where, metric, fmt, mode in (ROWS if rows is None else rows):
        if experiment not in cache:
            cache[experiment], _ = load_runs(results / experiment, False, cairn_sim)
        runs = [r for r in cache[experiment] if all(path(r["summary"], k) == v for k, v in where.items())]
        values = [path(r["summary"], metric) for r in runs]
        if not runs or any(v is None for v in values):
            raise SystemExit(f"render_results: no usable {experiment} run has {metric} for {where}")
        value = statistics.median(values)
        shown = (fmt(value) if callable(fmt) else fmt.format(value)) + (f" (median of {len(runs)})" if len(runs) > 1 else "")
        ids = ", ".join(f"`{r['dir'].name}`" for r in runs)
        out.append((experiment, f"| {experiment} | {setting} | {METRIC_NAMES.get(metric, metric)} | {shown} | {mode} | {ids} |"))
    if rows is not None:
        return out
    return out + scaling_rows(results, cairn_sim) + recovery_rows(results) + trace_rows()


HEADER = ["| Experiment | Setting | Metric | Value | Mode | Source |", "|---|---|---|---|---|---|"]


def fill(text: str, begin: str, end: str, lines: list, name: str) -> str:
    if text.count(begin) != 1 or text.count(end) != 1 or text.index(begin) > text.index(end):
        raise SystemExit(f"render_results: {name} needs exactly one {begin} … {end} section")
    head, rest = text.split(begin)
    _, tail = rest.split(end)
    return head + begin + "\n" + "\n".join(HEADER + lines) + "\n" + end + tail


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--results", default=str(ROOT / "results"))
    p.add_argument("--cairn-sim", default=str(ROOT / "bin" / "cairn-sim"))
    p.add_argument("--check", action="store_true")
    args = p.parse_args()
    if not Path(args.cairn_sim).is_file():
        print(f"render_results: {args.cairn_sim} not found; run `make build` first", file=sys.stderr)
        return 1
    rows = render(Path(args.results), args.cairn_sim)
    detail = render(Path(args.results), args.cairn_sim, DETAIL) + scaling_rows(Path(args.results), args.cairn_sim, None)
    stale = []
    readme = ROOT / "README.md"
    files = {readme: fill(readme.read_text(), BEGIN, END, [line for _, line in rows], "README.md")}
    doc = ROOT / "docs" / "results.md"
    if doc.exists():
        text = doc.read_text()
        for experiment in sorted({e for e, _ in rows}):
            b, e = f"<!-- results:{experiment}:begin -->", f"<!-- results:{experiment}:end -->"
            if b in text:
                text = fill(text, b, e, [line for x, line in rows if x == experiment], "docs/results.md")
        for experiment in sorted({e for e, _ in detail}):
            b, e = f"<!-- results:{experiment}:all:begin -->", f"<!-- results:{experiment}:all:end -->"
            if b in text:
                text = fill(text, b, e, [line for x, line in detail if x == experiment], "docs/results.md")
        files[doc] = text
    for f, text in files.items():
        if f.read_text() != text:
            stale.append(f)
            if not args.check:
                f.write_text(text)
    if args.check:
        for f in stale:
            print(f"render_results: {f.relative_to(ROOT)} is not what the runs produce", file=sys.stderr)
        return 1 if stale else 0
    print("wrote " + (", ".join(str(f.relative_to(ROOT)) for f in stale) or "nothing (already up to date)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
