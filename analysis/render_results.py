#!/usr/bin/env python3
"""Writes the results tables of the README and docs/results.md from the runs.

    python analysis/render_results.py [--results DIR] [--cairn-sim BIN] [--check]
    python analysis/render_results.py --results results/reference --from-summaries [--check]

Every number in those tables is written by this script, from summary.json
files of runs that pass `cairn-sim check`, were built from a clean tree and
passed every invariant; each row names the runs it was computed from. The
docs/results.md gets every row between <!-- results:begin --> and
<!-- results:end -->, and each experiment's rows between
<!-- results:<experiment>:begin --> and <!-- results:<experiment>:end -->;
the README gets the few rows named in HEADLINE, between
<!-- results:headline:begin --> and <!-- results:headline:end -->. The
rows are declared in ROWS below: an experiment, which runs (by their labels),
which metric, and how the runs combine (the median over seeds). A row no
usable run matches is an error, not a missing line. Rows about the trace
itself are computed from the trace file, whose SHA-256 must be the one
scripts/fetch_traces.sh records, and cite it.

--check exits non-zero if a file is not what the runs produce, or if a run
id cited anywhere in them (in backquotes) names no run directory.

--from-summaries builds the same tables from results/reference/, which holds
only the small files of every cited run (analysis/export_reference.py): the
runs' summaries are trusted as written instead of being re-checked against
their raw records, which that set does not include.
"""

import argparse
import hashlib
import json
import math
import re
import statistics
import subprocess
import sys
from pathlib import Path

from crossover import window_samples
import fleet
from runs import (FALLS_BEHIND, GENERATOR_BOUND, KEEPS_UP, OVERLOADED, TIMEOUT_BOUND, applied_per_s,
                  batch_limits, bootstrap_ci, copy_load_state, derived, dispatch_shortfall, load_runs, load_state,
                  lookup_load, only_lost_requests, timeout_share, unrouted_fraction, wait_split)

ROOT = Path(__file__).resolve().parent.parent
BEGIN, END = "<!-- results:begin -->", "<!-- results:end -->"
HEADLINE_BEGIN, HEADLINE_END = "<!-- results:headline:begin -->", "<!-- results:headline:end -->"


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


def ms1(v):
    return f"{v / 1e6:,.1f} ms"


def s1(v):
    return f"{v / 1e9:,.1f} s"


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
    ("routing-quality-conversations", "16 workers, random", sel(16, "random"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-conversations", "16 workers, cairn", sel(16, "cairn"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-conversations", "16 workers, oracle", sel(16, "oracle"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-conversations", "256 workers, random", sel(256, "random"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-conversations", "256 workers, full replica of the index", sel(256, "full_replica"), "reuse_ratio",
     "{:.3f}", CAL),
    ("routing-quality-conversations", "256 workers, cairn", sel(256, "cairn"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-conversations", "256 workers, oracle", sel(256, "oracle"), "reuse_ratio", "{:.3f}", CAL),
    ("routing-quality-conversations", "16 workers, random", sel(16, "random"), "ttft_ns.p50", ms, CAL),
    ("routing-quality-conversations", "16 workers, cairn", sel(16, "cairn"), "ttft_ns.p50", ms, CAL),
    ("routing-quality-conversations", "256 workers, random", sel(256, "random"), "ttft_ns.p50", ms, CAL),
    ("routing-quality-conversations", "256 workers, cairn", sel(256, "cairn"), "ttft_ns.p50", ms, CAL),
    ("routing-quality-conversations", "256 workers, cairn", sel(256, "cairn"), "index_false_negative", "{:.4f}", CAL),
    ("routing-quality-conversations", "256 workers, cairn", sel(256, "cairn"), "false_positive_reuse", "{:.4f}", CAL),
    ("segment-length", "segments of 1 block", {"extra.labels.segment_len": 1}, "segments_per_request", "{:.1f}", SIM),
    ("segment-length", "segments of 16 blocks", {"extra.labels.segment_len": 16}, "segments_per_request", "{:.1f}", SIM),
    ("segment-length", "segments of 256 blocks", {"extra.labels.segment_len": 256}, "segments_per_request", "{:.1f}", SIM),
]

# The README's short table: rows of the full one, each named by its
# experiment column, the start of its setting, its metric and, where the
# setting alone is ambiguous, part of its mode. Each must match exactly one
# row, so a renamed or vanished row fails loudly instead of dropping out.
HEADLINE = [
    ("routing-quality", "1,024 workers, full replica of the index", "reuse ratio", None),
    ("routing-quality", "1,024 workers, cairn", "reuse ratio", None),
    ("routing-quality", "1,024 workers, random", "reuse ratio", None),
    ("routing-quality-sensitivity", "16 workers, random", "simulated time to first token, median", None),
    ("routing-quality-sensitivity", "16 workers, cairn", "simulated time to first token, median", None),
    ("index-scaling", "full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 1,500",
     "mutations applied by the slowest copy", "index spread over 2 machines"),
    ("index-scaling", "16 shards, 1 replica each, 4,096 workers x 1,500", "mutations applied by all shards together",
     "index spread over 2 machines"),
    ("index-scaling", "full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 750",
     "mutations applied by the slowest copy", "on AWS EC2"),
    ("index-scaling", "16 shards, 1 replica each, 4,096 workers x 250", "mutations applied by all shards together",
     "on AWS EC2"),
    ("trace", "requests starting with one of the 3 most common first blocks", "share of requests", None),
    ("routing-quality-conversations", "256 workers, random", "reuse ratio", None),
    ("routing-quality-conversations", "256 workers, cairn", "reuse ratio", None),
]


def headline(lines: list) -> list:
    """The HEADLINE rows of lines, in HEADLINE's order."""
    out = []
    for experiment, setting, metric, mode in HEADLINE:
        hits = []
        for line in lines:
            cells = [c.strip() for c in line.strip("|").split("|")]
            if (cells[0] == experiment and cells[1].startswith(setting) and cells[2] == metric
                    and (mode is None or mode in cells[4])):
                hits.append(line)
        if len(set(hits)) != 1:
            raise SystemExit(f"render_results: headline row {experiment} / {setting} / {metric} matches "
                             f"{len(set(hits))} rows, want 1")
        out.append(hits[0])
    return out


POLICIES = [("random", "random"), ("least_loaded", "least-loaded"), ("full_replica", "full replica of the index"),
            ("cells", "cells"), ("cairn", "cairn"), ("oracle", "oracle")]
ROUTING_SIZES = (("routing-quality-sensitivity", (8, 16, 32, 64)), ("routing-quality", (256, 1024)))
# The conversations workload's runs also show the approximate per-router
# view, whose reuse there depends on how often one router sees a whole
# conversation.
CONVERSATION_SIZES = (("routing-quality-conversations", (16, 64, 256)),)
CONVERSATION_POLICIES = POLICIES[:2] + [("approximate", "approximate per-router view")] + POLICIES[2:]
ROUTING_METRICS = (("reuse_ratio", "{:.3f}"), ("ttft_ns.p50", ms), ("ttft_ns.p99", ms), ("ttft_ns.mean", ms1),
                   ("queue_ns.mean", ms1), ("routing_ns.mean", ms1), ("queueing_ns.mean", ms1), ("queue_ns.max", s1))
DETAIL = [(exp, f"{n:,} workers, {name}", sel(n, pol), metric, fmt, CAL)
          for sizes_of, policies in ((ROUTING_SIZES, POLICIES), (CONVERSATION_SIZES, CONVERSATION_POLICIES))
          for exp, sizes in sizes_of
          for metric, fmt in ROUTING_METRICS
          if metric != "ttft_ns.p99" or sizes_of is CONVERSATION_SIZES
          for n in sizes for pol, name in policies]
# How long each fleet size's compressed replay lasts (requests arrive until
# the end of the measurement window), to read the waits against: a wait
# longer than the whole replay means the queues never drained. Every policy
# replays the same trace in the same time; the random-routing runs show it.
DETAIL += [(exp, f"{n:,} workers", sel(n, "random"), "window_end_ns", s1, CAL)
           for exp, sizes in ROUTING_SIZES for n in sizes]

# Rows combined as the mean over the seeds of each run's mean rather than
# the median: means of means add, so the routing and queueing rows add up
# to the wait row, and the wait to the time to first token less the
# prefill, in the table itself.
MEAN_OVER_SEEDS = {"ttft_ns.mean", "queue_ns.mean", "routing_ns.mean", "queueing_ns.mean"}

METRIC_NAMES = {
    "reuse_ratio": "reuse ratio", "false_positive_reuse": "false-positive reuse",
    "index_false_negative": "index false negatives", "segments_per_request": "index lookups per request",
    "ttft_ns.p50": "simulated time to first token, median",
    "ttft_ns.p99": "simulated time to first token, 99th percentile",
    # Means, because only means split exactly: time to first token is the
    # wait from arrival to the start of prefill plus the prefill itself.
    "ttft_ns.mean": "simulated time to first token, mean over seeds of each run's mean",
    "queue_ns.mean": "simulated wait from arrival to the start of prefill, mean over seeds of each run's mean",
    # That wait split at the routing decision, so the index lookups and the
    # queueing at the chosen worker show apart.
    "routing_ns.mean": "simulated routing time, arrival to the routing decision, mean over seeds of each run's mean",
    "queueing_ns.mean": "simulated queueing, routing decision to the start of prefill (includes the hop to the worker), "
                        "mean over seeds of each run's mean",
    "queue_ns.max": "simulated wait from arrival to the start of prefill, longest",
    "window_end_ns": "length of the compressed replay, the same for every policy (requests arrive until then)",
}

# Metrics computed from a run's request records instead of read from its
# summary.
FROM_RECORDS = {
    "routing_ns.mean": lambda run: wait_split(run)["routing_ns"],
    "queueing_ns.mean": lambda run: wait_split(run)["queueing_ns"],
}


def metric_value(run: dict, metric: str):
    return FROM_RECORDS[metric](run) if metric in FROM_RECORDS else path(run["summary"], metric)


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
    """One point's value: applied against offered, and how the runs ended.
    A generator-bound run measured the load generator, not the index, so it
    is counted but left out of the medians and the range."""
    states = [load_state(r["summary"]) for r in runs]
    if len(runs) == 1:
        s = runs[0]["summary"]
        return f"{s['applied_per_s']:,.0f}/s of {s['offered_per_s']:,.0f}/s offered ({states[0]})"
    ended = ", ".join(f"{s} in {states.count(s)}" for s in (KEEPS_UP, FALLS_BEHIND, GENERATOR_BOUND) if s in states)
    measured = [r["summary"] for r, st in zip(runs, states) if st != GENERATOR_BOUND]
    if not measured:
        return f"not measured: generator-bound in all {len(runs)} runs"
    applied = [s["applied_per_s"] for s in measured]
    offered = [s["offered_per_s"] for s in measured]
    if len(measured) == 1:
        return (f"{applied[0]:,.0f}/s of {offered[0]:,.0f}/s offered in the one run not generator-bound "
                f"of {len(runs)} ({ended})")
    which = f"{len(runs)} runs" if len(measured) == len(runs) else f"the {len(measured)} runs not generator-bound"
    return (f"{statistics.median(applied):,.0f}/s of {statistics.median(offered):,.0f}/s offered, medians of "
            f"{which} ({ended}); applied {min(applied):,.0f}-{max(applied):,.0f}/s")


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


# Index scaling with the load generator on machines of its own: a full copy
# of the index in each of two routers against 16 shards, at the same points,
# grouped by how the load was generated (processes, the machines they ran
# on, connections per replica) so that only runs made the same way share a
# row. Only runs of CROSSOVER_BUILD are shown: earlier builds had defects
# that changed these rates. A copy must apply every mutation, so a full
# copy's rate is its slowest copy's; shards' rates add up. README rows only.
CROSSOVER_BUILD = "577dfab"
CROSSOVER = [(1024, 2500), (4096, 500), (4096, 2500)]


def crossover_rows(results: Path, cairn_sim: str) -> list:
    runs, _ = load_runs(results / "index-scaling-crossover", False, cairn_sim)
    groups = {}
    for r in runs:
        s = r["summary"]
        labels = s["extra"]["labels"]
        workers = labels["workers"]
        rate = s["extra"]["configured_per_s"] // workers
        if not r["manifest"]["git_commit"].startswith(CROSSOVER_BUILD) or (workers, rate) not in CROSSOVER:
            continue
        full = labels["policy"] == "full_replica"
        parts = s["extra"].get("load_parts") or []
        design = (f"full copy of the index in each of {labels['index_nodes']} routers, "
                  f"{labels.get('full_replica_threads', 1)} apply goroutines each" if full
                  else f"{labels['index_shards']} shards, {labels['replicas']} replica each")
        load = (len(parts), len({p["host"] for p in parts}), s["extra"].get("load_connections", 1))
        key = (workers, rate, load, not full, design) + batch_limits(r["dir"])
        groups.setdefault(key, []).append(r)
    lines = []
    for key in sorted(groups):
        (workers, rate, (processes, machines, conns), _, design, most, delay) = key
        rs = sorted(groups[key], key=lambda r: r["manifest"]["seed"])
        value, metric = load_value(rs)
        setting = (f"{design}, {workers:,} workers x {rate:,} mutations/s each, "
                   f"batches of up to {most:,} mutations or {delay} ms")
        mode = (f"live, index on one machine, load from {processes} processes on {machines} other "
                f"machine{'s' if machines > 1 else ''}, {conns} connections per replica each")
        ids = ", ".join(f"`{r['dir'].name}`" for r in rs)
        lines.append(("index-scaling-crossover", f"| index-scaling | {setting} | {metric} | {value} | {mode} | {ids} |"))
    return lines


def load_value(rs) -> tuple:
    """(value, metric) of one group of load runs made the same way: applied
    against offered, how the runs ended and how many load samples each
    took. A generator-bound run is counted but left out of the medians."""
    full = rs[0]["summary"]["extra"]["labels"]["policy"] == "full_replica"
    states = [(copy_load_state if full else load_state)(r["summary"]) for r in rs]
    measured = [r for r, st in zip(rs, states) if st != GENERATOR_BOUND]
    applied = [(min if full else sum)(n["applied_per_s"] for n in r["summary"]["replicas"]) for r in measured]
    offered = [r["summary"]["offered_per_s"] for r in measured]
    ended = ", ".join(f"{s} in {states.count(s)}" for s in (KEEPS_UP, FALLS_BEHIND, GENERATOR_BOUND) if s in states)
    samples = sorted(window_samples(r) for r in rs)
    if not measured:
        value = f"not measured: generator-bound in all {len(rs)} runs"
    elif len(rs) == 1:
        value = f"{applied[0]:,.0f}/s of {offered[0]:,.0f}/s offered ({states[0]})"
    else:
        which = f"{len(rs)} runs" if len(measured) == len(rs) else f"the {len(measured)} runs not generator-bound"
        value = (f"{statistics.median(applied):,.0f}/s of {statistics.median(offered):,.0f}/s offered, medians of "
                 f"{which} ({ended}); applied {min(applied):,.0f}-{max(applied):,.0f}/s")
    value += f"; load samples taken in the window (one is due each second): {', '.join(dict.fromkeys(samples))}"
    metric = "mutations applied by the slowest copy" if full else "mutations applied by all shards together"
    return value, metric


# Index scaling with the index spread over machines whose index processes
# are held to a few CPUs each, so that one machine is the limit at a load
# the load machines can offer: on the cluster (one or two index machines)
# and on EC2 (one to three). The CPUs are read from the GOMAXPROCS every
# index process reported (Go sets it from the CPUs the process may run on),
# never from the configuration. Each experiment's rows come from one build.
HOSTS_BUILDS = {"index-scaling-hosts": "d27f065", "index-scaling-ec2": "d40cc45"}
HOSTS_WHERE = {"index-scaling-hosts": "live", "index-scaling-ec2": "live on AWS EC2"}


def index_cpus(run: dict) -> int:
    """The one GOMAXPROCS every index process of the run reported."""
    if (stored := derived(run, "index_cpus")) is not None:
        return stored
    seen = set()
    for f in (run["dir"] / "metrics").iterdir():
        text = f.read_text()
        if "cairn_replica_batches_total" not in text:
            continue  # not an index process
        m = re.search(r"^go_sched_gomaxprocs_threads (\S+)$", text, re.M)
        if m is None:
            raise SystemExit(f"render_results: {run['dir'].name}: {f.name} has no go_sched_gomaxprocs_threads")
        seen.add(int(float(m.group(1))))
    if len(seen) != 1:
        raise SystemExit(f"render_results: {run['dir'].name}: index processes report GOMAXPROCS {sorted(seen)}")
    return seen.pop()


def peak_memory(rs: list, full: bool) -> str:
    """The index's peak resident memory (the largest of a process's
    scrapes): of the larger copy for a full copy, which one machine must
    hold, or of all shards together."""
    gib = []
    for r in rs:
        peaks = [n.get("max_rss_bytes") for n in r["summary"]["replicas"]]
        if None in peaks:
            raise SystemExit(f"render_results: {r['dir'].name}: an index process has no max_rss_bytes")
        gib.append((max if full else sum)(peaks) / 2**30)
    what = "the larger copy" if full else "all shards together"
    shown = f"{gib[0]:.1f} GiB" if len(gib) == 1 else f"{statistics.median(gib):.1f} GiB, median of {len(gib)} runs"
    return f"peak resident memory of {what}: {shown}"


def hosts_rows(results: Path, cairn_sim: str, experiment: str = "index-scaling-hosts") -> list:
    runs, _ = load_runs(results / experiment, False, cairn_sim)
    groups = {}
    for r in runs:
        if not r["manifest"]["git_commit"].startswith(HOSTS_BUILDS[experiment]):
            continue
        s = r["summary"]
        labels = s["extra"]["labels"]
        workers = labels["workers"]
        full = labels["policy"] == "full_replica"
        design = (f"full copy of the index in each of {labels['index_nodes']} routers, "
                  f"{labels.get('full_replica_threads', 1)} apply goroutines each" if full
                  else f"{labels['index_shards']} shards, {labels['replicas']} replica each")
        # A run that records no load parts generated its load from one
        # process, on the host its manifest names.
        parts = s["extra"].get("load_parts") or []
        load = ((len(parts), len({p["host"] for p in parts})) if parts else (1, 1)) + (
            s["extra"].get("load_connections", 1),)
        key = (not full, design, s["extra"]["configured_per_s"] // workers, workers,
               len(s["extra"].get("index_hosts") or []), index_cpus(r), load) + batch_limits(r["dir"])
        groups.setdefault(key, []).append(r)
    lines = []
    for key in sorted(groups):
        (sharded, design, rate, workers, hosts, cpus, (processes, machines, conns), most, delay) = key
        rs = sorted(groups[key], key=lambda r: r["manifest"]["seed"])
        value, metric = load_value(rs)
        if experiment == "index-scaling-ec2":
            value += "; " + peak_memory(rs, not sharded)
        setting = (f"{design}, {workers:,} workers x {rate:,} mutations/s each, "
                   f"batches of up to {most:,} mutations or {delay} ms")
        mode = (f"{HOSTS_WHERE[experiment]}, index spread over {hosts} machine{'s' if hosts > 1 else ''}, "
                f"its processes held to {cpus} CPUs on each, load from {processes} "
                f"process{'es' if processes > 1 else ''} on {machines} other machine{'s' if machines > 1 else ''}, "
                f"{conns} connections per replica{' each' if processes > 1 else ''}")
        ids = ", ".join(f"`{r['dir'].name}`" for r in rs)
        lines.append((experiment, f"| index-scaling | {setting} | {metric} | {value} | {mode} | {ids} |"))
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
    out = [("trace", f"| trace | every block ever computed cached on every worker at once | reuse ceiling | {reused / total:.3f} | "
                     f"computed from the trace | {cite} |"),
           ("trace", f"| trace | requests starting with one of the 3 most common first blocks | share of requests | "
                     f"{top3 / len(rows):.1%} | computed from the trace | {cite} |")]
    return out + release_rows(rows, cite)


# The Mooncake team's later release of its traces: one hour of
# conversation requests and one of tool-and-agent requests to Kimi.
AGENT_TRACE, CONVERSATION_TRACE = "traces/mooncake/toolagent_trace.jsonl", "traces/mooncake/conversation_trace.jsonl"


def pinned_trace(path: str) -> tuple:
    """(rows, citation) of a trace whose SHA-256 is the one
    scripts/fetch_traces.sh records."""
    data = (ROOT / path).read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    name = Path(path).name
    recorded = re.search(re.escape(name) + r" ([0-9a-f]{64})", (ROOT / "scripts" / "fetch_traces.sh").read_text())
    if not recorded or recorded.group(1) != digest:
        raise SystemExit(f"render_results: {path} is not the trace scripts/fetch_traces.sh records")
    return [json.loads(line) for line in data.decode().splitlines() if line.strip()], f"`{path}` (SHA-256 `{digest[:12]}…`)"


def reuse_split(rows: list) -> tuple:
    """(reuse ceiling, the part of it from blocks that at least 1% of the
    requests contain). Shared that widely, a block is soon on every worker
    whatever the routing; the rest is reuse a router must send a request
    to the right worker to get."""
    contain = {}
    for r in rows:
        for h in set(r["hash_ids"]):
            contain[h] = contain.get(h, 0) + 1
    seen, reused, wide, total = set(), 0, 0, 0
    for r in rows:
        ids, n = r["hash_ids"], r["input_length"]
        k = 0
        while k < len(ids) and (k < len(ids) - 1 or n % 512 == 0) and ids[k] in seen:
            k += 1
        reused += k * 512
        wide += 512 * sum(contain[h] >= 0.01 * len(rows) for h in ids[:k])
        total += n
        seen.update(ids)
    return reused / total, wide / total


def release_rows(rows: list, cite: str) -> list:
    agent, agent_cite = pinned_trace(AGENT_TRACE)
    conv, conv_cite = pinned_trace(CONVERSATION_TRACE)
    # The traces renumber the blocks and re-time the requests, but a request
    # keeps its output length, so equal lengths in the same order identify
    # the same requests.
    same = sum(a["output_length"] == b["output_length"] for a, b in zip(rows, agent)) if len(rows) == len(agent) else 0
    _, wide = reuse_split(rows)
    conv_ceiling, conv_wide = reuse_split(conv)
    computed = "computed from the traces"
    return [
        ("trace", f"| trace | the same requests as the tool-and-agent trace of the Mooncake team's later release | "
                  f"requests whose output length matches, in order | {same:,} of {len(rows):,} | {computed} | "
                  f"{cite}, trace {agent_cite} |"),
        ("trace", f"| trace | reuse from blocks that at least 1% of requests contain | share of input tokens | {wide:.3f} | "
                  f"computed from the trace | {cite} |"),
        ("trace", f"| trace | conversation trace of the same release: every block ever computed cached on every worker at "
                  f"once | reuse ceiling | {conv_ceiling:.3f} | computed from the trace | trace {conv_cite} |"),
        ("trace", f"| trace | conversation trace of the same release: reuse from blocks that at least 1% of requests contain | "
                  f"share of input tokens | {conv_wide:.3f} | computed from the trace | trace {conv_cite} |")]


def render(results: Path, cairn_sim: str, rows=None) -> list:
    """Every row, as (experiment, table line)."""
    cache = {}
    out = []
    for experiment, setting, where, metric, fmt, mode in (ROWS if rows is None else rows):
        if experiment not in cache:
            cache[experiment], _ = load_runs(results / experiment, False, cairn_sim)
        runs = [r for r in cache[experiment] if all(path(r["summary"], k) == v for k, v in where.items())]
        values = [metric_value(r, metric) for r in runs]
        if not runs or any(v is None for v in values):
            raise SystemExit(f"render_results: no usable {experiment} run has {metric} for {where}")
        how = "mean" if metric in MEAN_OVER_SEEDS else "median"
        value = statistics.fmean(values) if how == "mean" else statistics.median(values)
        shown = (fmt(value) if callable(fmt) else fmt.format(value)) + (f" ({how} of {len(runs)})" if len(runs) > 1 else "")
        ids = ", ".join(f"`{r['dir'].name}`" for r in runs)
        out.append((experiment, f"| {experiment} | {setting} | {METRIC_NAMES.get(metric, metric)} | {shown} | {mode} | {ids} |"))
    if rows is not None:
        return out
    return (out + scaling_rows(results, cairn_sim) + crossover_rows(results, cairn_sim) + hosts_rows(results, cairn_sim)
            + hosts_rows(results, cairn_sim, "index-scaling-ec2") + recovery_rows(results) + trace_rows())


# Live segment-length and hot-segment runs, for
# docs/segment-length-and-hot-segments.md. Runs that issued under 95% of
# the requests due are set aside (they measured the load generator); runs
# that lost requests are kept, and a point losing over 1% is marked
# overloaded. Each cell is the median over the runs used, then every run's
# value in run-id order; a 95% bootstrap interval is given only with five
# or more runs.


def live_runs(results: Path, experiment: str, cairn_sim: str):
    runs, _ = load_runs(results / experiment, False, cairn_sim, keep_failed=frozenset({"worker-accounting"}))
    used, set_aside = [], []
    for r in sorted(runs, key=lambda r: r["dir"].name):
        if dispatch_shortfall(r["summary"]) or (r["failed"] and not only_lost_requests(r["dir"])):
            set_aside.append(r)
        else:
            used.append(r)
    return used, set_aside


def spread(values, fmt="{:,.0f}") -> str:
    """Median, then each value, then the interval when there are enough."""
    med = statistics.median(values)
    text = fmt.format(med) + " (" + "; ".join(fmt.format(v) for v in values) + ")"
    ci = bootstrap_ci(values)
    return text + (f", 95% CI {fmt.format(ci[0])}-{fmt.format(ci[1])}" if ci else "")


def ids_of(runs) -> str:
    return ", ".join(f"`{r['dir'].name}`" for r in runs)


def seglen_live_rows(results: Path, cairn_sim: str) -> list:
    used, aside = live_runs(results, "segment-length-live", cairn_sim)
    lines = ["| Segment length | Lookups in flight | Lookup p99 (ms) | Lookup p50 (ms) | Lookups per request | "
             "Replica imbalance | Requests cut short by a timeout | Requests lost | Runs used (set aside) | Source |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    def key(r):
        l = r["summary"]["extra"]["labels"]
        return l["segment_len"], l["parallelism"]
    for g, p in sorted({key(r) for r in used + aside}):
        rs = [r for r in used if key(r) == (g, p)]
        n_aside = sum(1 for r in aside if key(r) == (g, p))
        flight = "all" if p >= 1000 else str(p)
        if not rs:
            lines.append(f"| {g} | {flight} | not measured | | | | | | 0 ({n_aside}) | |")
            continue
        lost = statistics.median(unrouted_fraction(r["summary"]) for r in rs)
        cut = statistics.median(timeout_share(r) for r in rs)
        mark = " (overloaded)" if lost > OVERLOADED else " (timeout-bound)" if cut > TIMEOUT_BOUND else ""
        lines.append(f"| {g} | {flight} | {spread([r['summary']['lookup_ns']['p99'] / 1e6 for r in rs])}{mark} | "
                     f"{spread([r['summary']['lookup_ns']['p50'] / 1e6 for r in rs], '{:,.1f}')} | "
                     f"{spread([r['summary']['segments_per_request'] for r in rs], '{:,.1f}')} | "
                     f"{spread([lookup_load(r)['imbalance'] for r in rs if lookup_load(r)['imbalance'] is not None], '{:.2f}')} | "
                     f"{cut:.0%} | {lost:.1%} | {len(rs)} ({n_aside}) | {ids_of(rs)} |")
    return lines


HOT_ORDER = [("baseline", "no mitigation"), ("replicas-fastest", "4 replicas for hot shards, fastest"),
             ("replicas-two-choices", "4 replicas for hot shards, two choices"), ("cache-100ms", "cache 100 ms"),
             ("cache-1s", "cache 1 s"), ("both", "4 replicas (two choices) and cache 1 s")]


def hot_setup(r) -> str:
    cfg = (r["dir"] / "config.resolved.yaml").read_text()
    hot, two = "hot_shards:" in cfg, "replica_choice: two_choices" in cfg
    ttl = re.search(r"cache_ttl_ms: (\d+)", cfg)
    if hot and ttl:
        return "both"
    if hot:
        return "replicas-two-choices" if two else "replicas-fastest"
    if ttl:
        return "cache-1s" if ttl.group(1) == "1000" else f"cache-{ttl.group(1)}ms"
    return "baseline"


def hot_rows(results: Path, cairn_sim: str) -> list:
    used, aside = live_runs(results, "hot-segments", cairn_sim)
    lines = ["| Segment length | Setup | Lookup p99 (ms) | Change in median p99 | Lookup p50 (ms) | Requests cut short "
             "by a timeout | Replica imbalance | Segments from cache | Mutations applied by all replicas (per s) | "
             "Reuse ratio (live) | Reusable blocks not claimed | Runs used (set aside) | Source |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for g in sorted({r["summary"]["extra"]["labels"]["segment_len"] for r in used}):
        base = None
        for name, label in HOT_ORDER:
            rs = [r for r in used if r["summary"]["extra"]["labels"]["segment_len"] == g and hot_setup(r) == name]
            n_aside = sum(1 for r in aside if r["summary"]["extra"]["labels"]["segment_len"] == g and hot_setup(r) == name)
            p99 = [r["summary"]["lookup_ns"]["p99"] / 1e6 for r in rs]
            med = statistics.median(p99)
            if name == "baseline":
                base = med
            hits = []
            for r in rs:
                rt = lookup_load(r)["routers"]
                h, m = sum(x["cache_hits"] or 0 for x in rt), sum(x["cache_misses"] or 0 for x in rt)
                hits.append(h / (h + m) if h + m else 0.0)
            applied = [sum(applied_per_s(r).values()) for r in rs]
            change = "—" if name == "baseline" else f"{(med - base) / base:+.0%}"
            cut = statistics.median(timeout_share(r) for r in rs)
            mark = " (timeout-bound)" if cut > TIMEOUT_BOUND else ""
            lines.append(f"| {g} | {label} | {spread(p99)}{mark} | {change} | "
                         f"{spread([r['summary']['lookup_ns']['p50'] / 1e6 for r in rs], '{:,.1f}')} | {cut:.0%} | "
                         f"{spread([lookup_load(r)['imbalance'] for r in rs], '{:.2f}')} | {statistics.median(hits):.0%} | "
                         f"{spread(applied)} | {spread([r['summary']['reuse_ratio'] for r in rs], '{:.3f}')} | "
                         f"{statistics.median(r['summary']['false_negative_reuse'] for r in rs):.0%} | "
                         f"{len(rs)} ({n_aside}) | {ids_of(rs)} |")
    return lines


def cache_cost_rows(results: Path, cairn_sim: str) -> list:
    runs, _ = load_runs(results / "hot-segments-cache-cost", False, cairn_sim)
    def ttl(r):
        m = re.search(r"cache_ttl_ms: (\d+)", (r["dir"] / "config.resolved.yaml").read_text())
        return int(m.group(1)) if m else 0
    lines = ["| Workload | Segment length | Cache | Reuse ratio | Change in median | Change per seed | Source |",
             "|---|---|---|---|---|---|---|"]
    for wl in ("mooncake", "synthetic"):
        for g in (1, 256):
            group = {t: sorted([r for r in runs if r["summary"]["extra"]["labels"]["workload"] == wl
                                and r["summary"]["extra"]["labels"]["segment_len"] == g and ttl(r) == t],
                               key=lambda r: r["manifest"]["seed"]) for t in (0, 100, 1000)}
            base = {r["manifest"]["seed"]: r["summary"]["reuse_ratio"] for r in group[0]}
            b = statistics.median(base.values())
            for t, rs in group.items():
                reuse = [r["summary"]["reuse_ratio"] for r in rs]
                med = statistics.median(reuse)
                per_seed = "—" if t == 0 else "; ".join(
                    f"{(r['summary']['reuse_ratio'] - base[r['manifest']['seed']]) / base[r['manifest']['seed']]:+.2%}" for r in rs)
                lines.append(f"| {wl} | {g} | {'none' if t == 0 else f'{t} ms'} | {spread(reuse, '{:.4f}')} | "
                             f"{'—' if t == 0 else f'{(med - b) / b:+.2%}'} | {per_seed} | {ids_of(rs)} |")
    return lines


# What limits routing by cache on the Mooncake traces: simulated sweeps of
# the cache per worker, the routing score's weight on queued tokens and its
# load cap, on both traces of the release. The sweeps ran on two builds
# between which nothing in the simulator changed. A setting and seed run
# more than once (in both builds, or in two configurations of one) must
# give identical summaries, and the render stops if they do not, so a
# later build that changes the results can never be mixed in unnoticed;
# the earliest such run is the one cited. Index-backed policies of other
# builds are not comparable (the index's protocol changed before these).
# Each cell is the median over its seeds, then every seed's value; time to
# first token is simulated.
SCORE_BEGIN, SCORE_END = "<!-- results:routing-score:begin -->", "<!-- results:routing-score:end -->"
SCORE_BUILDS = ("dae19cf", "cbff0c7")
SCORE_EXPERIMENTS = ("routing-quality-cache-size", "routing-quality-queue-weight", "routing-quality-conversation-trace")


def score_setting(r) -> tuple:
    text = (r["dir"] / "config.resolved.yaml").read_text()
    field = lambda name: re.search(rf"^\s+{name}: ([^\s,}}]+)", text, re.M).group(1)
    trace = "conversation" if "conversation_trace" in text else "agent"
    return (trace, int(field("workers")), int(field("capacity_blocks")), float(field("beta")), float(field("epsilon")),
            field("policy"))


def score_rows(results: Path, cairn_sim: str) -> list:
    runs = [r for e in SCORE_EXPERIMENTS if (results / e).is_dir() for r in load_runs(results / e, False, cairn_sim)[0]
            if r["manifest"]["git_commit"][:7] in SCORE_BUILDS]
    first = {}  # (setting, seed) -> its earliest run; run ids begin with their start time
    for r in sorted(runs, key=lambda r: r["dir"].name):
        key = (score_setting(r), r["manifest"]["seed"])
        if key not in first:
            first[key] = r
        elif r["summary"] != first[key]["summary"]:
            raise SystemExit(f"render_results: {first[key]['dir'].name} and {r['dir'].name} ran the same setting "
                             "and seed but their summaries differ, so their builds cannot share the routing-score table")
    cells = {}
    for (setting, _), r in first.items():
        cells.setdefault(setting, []).append(r)
    lines = ["| Trace | Workers | Cache per worker (blocks) | Queue weight | Load cap | Policy | Reuse ratio "
             "| Time to first token, median (simulated) | Time to first token, p99 (simulated) | Source |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    order = {p: i for i, p in enumerate(["random", "least_loaded", "approximate", "cells", "full_replica", "cairn",
                                          "oracle"])}
    for key in sorted(cells, key=lambda k: (k[0], k[1], k[2], -k[3], k[4], order.get(k[5], 99))):
        rs = sorted(cells[key], key=lambda r: r["manifest"]["seed"])
        trace, n, cap, beta, eps, policy = key
        reuse = [r["summary"]["reuse_ratio"] for r in rs]
        p50, p99 = (statistics.median(r["summary"]["ttft_ns"][q] for r in rs) for q in ("p50", "p99"))
        lines.append(f"| {trace} | {n:,} | {cap:,} | {beta:g} | {eps:g} | {policy.replace('_', ' ')} | "
                     f"{spread(reuse, '{:.3f}')} | {ms1(p50)} | {ms1(p99)} | {ids_of(rs)} |")
    return lines


# Index designs: every policy, the full copy of the index on each router and
# the approximate per-router view included, at queue weights 1 and 0, on
# both traces, in one simulated sweep of one build. Settings it shares with
# the routing-score sweeps above must give identical summaries (the render
# stops otherwise), so the two tables can be read together.
DESIGN_BEGIN, DESIGN_END = "<!-- results:index-designs:begin -->", "<!-- results:index-designs:end -->"
DESIGN_BUILD = "079fa12"
DESIGN_EXPERIMENTS = ("routing-quality-index-designs", "routing-quality-conversation-trace")
DESIGN_ORDER = ["random", "approximate", "full_replica", "cairn", "oracle"]


def design_rows(results: Path, cairn_sim: str) -> list:
    runs = [r for e in sorted(set(DESIGN_EXPERIMENTS) | set(SCORE_EXPERIMENTS)) if (results / e).is_dir()
            for r in load_runs(results / e, False, cairn_sim)[0]]
    design = [r for r in runs if r["manifest"]["git_commit"][:7] == DESIGN_BUILD]
    earlier = {(score_setting(r), r["manifest"]["seed"]): r for r in runs
               if r["manifest"]["git_commit"][:7] in SCORE_BUILDS}
    cells, same = {}, 0
    for r in design:
        key = score_setting(r)
        if (key, r["manifest"]["seed"]) in earlier:
            if earlier[(key, r["manifest"]["seed"])]["summary"] != r["summary"]:
                raise SystemExit(f"render_results: {r['dir'].name} and {earlier[(key, r['manifest']['seed'])]['dir'].name} "
                                 "ran the same setting and seed but their summaries differ")
            same += 1
        cells.setdefault(key, []).append(r)
    if {k[4] for k in cells} != {0.25}:
        raise SystemExit(f"render_results: the index-designs page states one load cap, 0.25; runs have {sorted({k[4] for k in cells})}")
    lines = ["| Trace | Workers | Cache per worker (blocks) | Queue weight | Policy | Reuse ratio "
             "| Time to first token, median (simulated) | Source |", "|---|---|---|---|---|---|---|---|"]
    for key in sorted(cells, key=lambda k: (k[0], k[1], k[2], k[3], DESIGN_ORDER.index(k[5]))):
        rs = sorted(cells[key], key=lambda r: r["manifest"]["seed"])
        if len(rs) != 3:
            raise SystemExit(f"render_results: index-designs setting {key} has {len(rs)} seeds, want 3")
        trace, n, cap, beta, _, policy = key
        p50 = statistics.median(r["summary"]["ttft_ns"]["p50"] for r in rs)
        lines.append(f"| {trace} | {n:,} | {cap:,} | {beta:g} | {policy.replace('_', ' ')} | "
                     f"{spread([r['summary']['reuse_ratio'] for r in rs], '{:.3f}')} | {ms1(p50)} | {ids_of(rs)} |")
    return lines + ["", f"{same} of these runs repeat a setting and seed of the routing-score sweeps above, each with "
                        "an identical summary."]


# Staleness under each queue weight: the staleness experiment's injected
# ingest lag, Cairn's routing at queue weights 1 and 0, in one sweep.
STALE_SCORE_BEGIN, STALE_SCORE_END = "<!-- results:staleness-score:begin -->", "<!-- results:staleness-score:end -->"


def staleness_score_rows(results: Path, cairn_sim: str) -> list:
    cells = {}
    for r in load_runs(results / "staleness-score", False, cairn_sim)[0]:
        text = (r["dir"] / "config.resolved.yaml").read_text()
        beta = float(re.search(r"^\s+beta: ([^\s,}]+)", text, re.M).group(1))
        faults = r["summary"]["extra"]["labels"]["faults"]
        if len(faults) != 1 or faults[0]["kind"] != "link_delay":
            raise SystemExit(f"render_results: {r['dir'].name} is not one injected ingest lag: {faults}")
        cells.setdefault((faults[0]["delay_ms"], beta), []).append(r)
    lines = ["| Ingest lag | Queue weight | Reuse ratio | Index false negatives | Source |", "|---|---|---|---|---|"]
    for (lag, beta) in sorted(cells, key=lambda k: (k[0], -k[1])):
        rs = sorted(cells[(lag, beta)], key=lambda r: r["manifest"]["seed"])
        lag_text = "none" if lag == 0 else f"{lag:,} ms" if lag < 1000 else f"{lag / 1000:g} s"
        lines.append(f"| {lag_text} | {beta:g} | {spread([r['summary']['reuse_ratio'] for r in rs], '{:.3f}')} | "
                     f"{spread([r['summary']['index_false_negative'] for r in rs], '{:.3f}')} | {ids_of(rs)} |")
    return lines


# Real engines: each policy of each fleet replay (fresh vLLM engines behind
# Cairn, an unscored warm-up, then the measured slice), with the reuse an
# unlimited cache would have allowed on the engines the router chose
# (analysis/fleet.py). A replay is used only if it was built from a clean
# tree, ran to its end with no failed request, and its records give its
# summary.
FLEET_BEGIN, FLEET_END = "<!-- results:vllm-fleet:begin -->", "<!-- results:vllm-fleet:end -->"
TWIN_BEGIN, TWIN_END = "<!-- results:vllm-fleet-twin:begin -->", "<!-- results:vllm-fleet-twin:end -->"
FLEET_ORDER = ["random", "least-loaded", "full-replica", "cairn-reuse-only", "cairn"]


def fleet_rows(results: Path, cairn_sim: str) -> list:
    lines = ["| Replay | Policy | Requests | Cached share of prompt tokens | Unlimited-cache ceiling | Share of the "
             "ceiling reached | Time to first token, mean | Time to first token, median | Requests per engine | KV cache "
             "per engine (tokens) |", "|---|---|---|---|---|---|---|---|---|---|"]
    for it in sorted(fleet.replays(results, cairn_sim is None, ROOT),
                     key=lambda x: (x["replay"], FLEET_ORDER.index(x["policy"]))):
        if it["check"] != "ok":
            lines.append(f"| `{it['replay']}` | {it['policy']} | set aside: {it['check']} | | | | | | | |")
            continue
        s, c = it["summary"], it["ceiling"]
        per = sorted(s["per_worker"].values(), reverse=True)
        kv = sorted(set(it["kv_tokens"]))
        lines.append(f"| `{it['replay']}` | {it['policy']} | {s['requests']:,} ({s['failed']} failed) | "
                     f"{s['cached_share']:.3f} | {c['ceiling']:.3f} | {c['reached']:.2f} | "
                     f"{s['ttft_us']['mean'] / 1e3:,.0f} ms | {s['ttft_us']['p50'] / 1e3:,.0f} ms | "
                     f"{' / '.join(f'{v:,}' for v in per)} | {' / '.join(f'{v:,}' for v in kv)} |")
    return lines


def twin_rows(results: Path, cairn_sim: str) -> list:
    """The simulator twins of the fleet replays, at their calibrated cost
    model and with every cost coefficient multiplied by a factor. A slowed
    run at factor 1 must equal the twin of the same seed exactly."""
    base = load_runs(results / "vllm-fleet-twin", False, cairn_sim)[0]
    slowed = load_runs(results / "vllm-fleet-twin-slowed", False, cairn_sim)[0] \
        if (results / "vllm-fleet-twin-slowed").is_dir() else []
    calibrated, cells = {}, {}
    for r in base:
        key, c = fleet.twin_of(r), fleet.cost(r)
        if calibrated.setdefault(key, c) != c:
            raise SystemExit(f"render_results: the twins of {key} disagree on their cost model")
        cells.setdefault((key, 1), []).append(r)
    by_seed = {(fleet.twin_of(r), r["manifest"]["seed"]): r for r in base}
    for r in slowed:
        key, c = fleet.twin_of(r), fleet.cost(r)
        ratios = {round(c[f] / calibrated[key][f], 6) for f in fleet.COST_FIELDS}
        if len(ratios) != 1 or not float(next(iter(ratios))).is_integer():
            raise SystemExit(f"render_results: {r['dir'].name} does not scale every cost coefficient by one whole factor")
        k = int(ratios.pop())
        if k == 1:
            twin = by_seed[(key, r["manifest"]["seed"])]
            if twin["summary"] != r["summary"]:
                raise SystemExit(f"render_results: {r['dir'].name} at factor 1 differs from the twin {twin['dir'].name}")
            continue
        cells.setdefault((key, k), []).append(r)
    lines = ["| Replay | Policy | Cost × | Reuse ratio | Unlimited-cache ceiling | Share of the ceiling reached | "
             "Time to first token, mean (simulated) | Wait before prefill, mean (simulated) | Source |",
             "|---|---|---|---|---|---|---|---|---|"]
    for (key, k) in sorted(cells, key=lambda x: (x[0][0], FLEET_ORDER.index(x[0][1]), x[1])):
        rs = sorted(cells[(key, k)], key=lambda r: r["manifest"]["seed"])
        if len(rs) != 3:
            raise SystemExit(f"render_results: twin {key} at factor {k} has {len(rs)} seeds, want 3")
        ceil = [fleet.twin_ceiling(r, ROOT) for r in rs]
        lines.append(f"| `{key[0]}` | {key[1]} | {k} | {spread([r['summary']['reuse_ratio'] for r in rs], '{:.3f}')} | "
                     f"{statistics.median(c['ceiling'] for c in ceil):.3f} | "
                     f"{statistics.median(c['reached'] for c in ceil):.2f} | "
                     f"{ms(statistics.median(r['summary']['ttft_ns']['mean'] for r in rs))} | "
                     f"{ms(statistics.median(r['summary']['queue_ns']['mean'] for r in rs))} | {ids_of(rs)} |")
    return lines


# The rerun of the segment-length-256 point with no mitigation, two builds
# of the index alternating seed by seed in one launch: the build before the
# per-key change and the build after it. Each cell is the median over the
# runs used, then the range [min–max]; runs are set aside by the same rules
# as the other live tables.
RERUN_BUILDS = [("52f875b", "before the per-key change"), ("3e9afb3", "after it: entries sorted, epoch by slot")]


def median_range(values, fmt) -> str:
    return f"{fmt.format(statistics.median(values))} [{fmt.format(min(values))}–{fmt.format(max(values))}]"


def hot_rerun_rows(results: Path, cairn_sim: str) -> list:
    used, aside = live_runs(results, "hot-segments-rerun", cairn_sim)
    lines = ["| Build | Lookup p50 (ms) | Lookup p99 (ms) | Requests cut short by a timeout | Reuse ratio (live) | "
             "Runs used (set aside) | Source |", "|---|---|---|---|---|---|---|"]
    for commit, what in RERUN_BUILDS:
        rs = [r for r in used if r["manifest"]["git_commit"].startswith(commit)]
        n_aside = sum(1 for r in aside if r["manifest"]["git_commit"].startswith(commit))
        if not rs:
            raise SystemExit(f"render_results: no usable hot-segments-rerun run of {commit}")
        lines.append(f"| `{commit}` ({what}) | {median_range([r['summary']['lookup_ns']['p50'] / 1e6 for r in rs], '{:,.2f}')} | "
                     f"{median_range([r['summary']['lookup_ns']['p99'] / 1e6 for r in rs], '{:,.1f}')} | "
                     f"{median_range([timeout_share(r) for r in rs], '{:.1%}')} | "
                     f"{median_range([r['summary']['reuse_ratio'] for r in rs], '{:.3f}')} | {len(rs)} ({n_aside}) | {ids_of(rs)} |")
    return lines


# The README's sentence on the rerun, from the same runs. The wording is
# checked against them: the fold is said in words only when the ratio is
# close to a whole number, "reached the timeout" means a p99 within 10% of
# the lookup timeout, and reuse is called unchanged only when the two
# builds' ranges overlap; otherwise the render stops.
RERUN_LIVE_BEGIN, RERUN_LIVE_END = "<!-- results:shared-key-live:begin -->", "<!-- results:shared-key-live:end -->"
RERUN_SECTION = "docs/segment-length-and-hot-segments.md#length-256-rerun-before-and-after-the-per-key-change"
FOLD = {2: "twofold", 3: "threefold", 4: "fourfold", 5: "fivefold"}
COUNT = {1: "one", 2: "two", 3: "three"}


def lookup_timeout_ms(run: dict) -> int:
    m = re.search(r"^\s+lookup:\n(?:\s+.*\n)*?\s+timeout_ms: (\d+)$", (run["dir"] / "config.resolved.yaml").read_text(), re.M)
    if m is None:
        raise SystemExit(f"render_results: {run['dir'].name} has no router lookup timeout_ms")
    return int(m.group(1))


def rerun_sentence(results: Path, cairn_sim) -> list:
    used, aside = live_runs(results, "hot-segments-rerun", cairn_sim)
    if aside:
        raise SystemExit(f"render_results: the README's rerun sentence assumes no run set aside; {len(aside)} were")
    before, after = ([r for r in used if r["manifest"]["git_commit"].startswith(c)] for c, _ in RERUN_BUILDS)
    if not before or len(before) != len(after):
        raise SystemExit("render_results: the rerun needs the same number of runs of each build")
    timeouts = {lookup_timeout_ms(r) for r in used}
    if len(timeouts) != 1:
        raise SystemExit(f"render_results: rerun runs disagree on the lookup timeout: {sorted(timeouts)}")
    timeout = timeouts.pop()
    p50 = [statistics.median(r["summary"]["lookup_ns"]["p50"] / 1e6 for r in rs) for rs in (before, after)]
    fold = p50[0] / p50[1]
    if round(fold) not in FOLD or abs(fold - round(fold)) > 0.25:
        raise SystemExit(f"render_results: lookup p50 fell {fold:.2f}-fold, which the README's wording does not cover")
    p99 = [r["summary"]["lookup_ns"]["p99"] / 1e6 for r in after]
    capped = [v for v in p99 if v >= 0.9 * timeout]
    below = [v for v in p99 if v < 0.9 * timeout]
    if len(capped) not in COUNT or len(below) not in COUNT:
        raise SystemExit(f"render_results: the README's wording needs seeds both below and at the timeout: {p99}")
    cut = [statistics.median(timeout_share(r) for r in rs) for rs in (before, after)]
    if cut[1] >= cut[0]:
        raise SystemExit(f"render_results: the share cut short by a timeout did not fall: {cut}")
    reuse = [[r["summary"]["reuse_ratio"] for r in rs] for rs in (before, after)]
    if max(min(reuse[0]), min(reuse[1])) > min(max(reuse[0]), max(reuse[1])):
        raise SystemExit(f"render_results: the reuse ranges do not overlap, so the README cannot call reuse unchanged: {reuse}")
    ids = ", ".join(f"`{r['dir'].name}`" for r in before + after)
    return [f"  Over {len(after)} seeds per build, in a live rerun of the hot-segments point at segment length 256 with "
            f"both builds interleaved in one launch ([details]({RERUN_SECTION})), the median lookup p50 fell about "
            f"{FOLD[round(fold)]}, from {p50[0]:.2f} ms to {p50[1]:.2f} ms; the lookup p99 fell below "
            f"{math.ceil(max(below)):.0f} ms in {COUNT[len(below)]} of {COUNT[len(after)]} seeds, while "
            f"{COUNT[len(capped)]} still reached the {timeout} ms lookup timeout; the median share of requests cut short "
            f"by a timeout fell from {cut[0]:.1%} to {cut[1]:.1%}; and the median reuse was unchanged "
            f"({statistics.median(reuse[0]):.3f} before, {statistics.median(reuse[1]):.3f} after, the ranges "
            f"overlapping). Runs {ids}."]


# Batched lookups: the hot-segments fleet and load at segment lengths 1,
# 16 and 256, a request's lookups sent one call per segment or one call per
# owning shard, the two alternating within each seed in one launch. Each
# cell is the median over the runs used, then the range [min–max]. Calls
# per request are the routers' calls sent, hedges included, over their
# decisions in the measurement window; replica calls and segments per
# second are summed over every replica. As in the tables above, a point is
# marked timeout-bound when over 10% of its requests were cut short by a
# timeout, and overloaded when it lost over 1% of its requests. A p99 near
# the timeout is not taken as a sign of timeouts: a request's lookup time
# spans several rounds of calls, so it can pass the timeout although no
# call reached it. The load generator retries a route call that fails or
# passes 10 s, and a retried call's slow attempt leaves no lookup time, so
# where over 1% of route calls were retried the p99 is marked as a lower
# bound.
BATCHING = [(False, "one call per segment"), (True, "one call per shard")]


def batched(run: dict) -> bool:
    cfg = (run["dir"] / "config.resolved.yaml").read_text()
    return re.search(r"^\s+batch_by_shard: true$", cfg, re.M) is not None


def calls_per_request(run: dict) -> float:
    rt = lookup_load(run)["routers"]
    sent, decided = (sum(x[k] for x in rt) for k in ("lookups_sent", "decisions"))
    if not decided:
        raise SystemExit(f"render_results: {run['dir'].name} counted no routing decisions in its window")
    return sent / decided


def replica_rate(run: dict, field: str) -> float:
    rates = [x.get(field) for x in lookup_load(run)["replicas"]]
    if not rates or None in rates:
        raise SystemExit(f"render_results: {run['dir'].name} lacks {field} for some replica")
    return sum(rates)


def retried_share(run: dict) -> float:
    s = run["summary"]
    return s["extra"]["transport"]["route_retries"] / s["all_requests"]


def batched_rows(results: Path, cairn_sim: str) -> list:
    used, aside = live_runs(results, "batched-lookups", cairn_sim)
    # The page states one lookup timeout for every run.
    timeouts = {lookup_timeout_ms(r) for r in used}
    if len(timeouts) != 1:
        raise SystemExit(f"render_results: batched-lookups runs disagree on the lookup timeout: {sorted(timeouts)}")
    lines = ["| Segment length | Lookups sent | Calls per request | Segments per request | Lookup p50 (ms) | "
             "Lookup p99 (ms) | Requests cut short by a timeout | Route calls retried | Requests lost | "
             "Reuse ratio (live) | Replica calls per s | Replica segments per s | Runs used (set aside) | Source |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    def key(r):
        return r["summary"]["extra"]["labels"]["segment_len"], batched(r)
    for g in sorted({key(r)[0] for r in used + aside}):
        for on, label in BATCHING:
            rs = [r for r in used if key(r) == (g, on)]
            n_aside = sum(1 for r in aside if key(r) == (g, on))
            if not rs:
                lines.append(f"| {g} | {label} | not measured | | | | | | | | | | 0 ({n_aside}) | |")
                continue
            p99 = [r["summary"]["lookup_ns"]["p99"] / 1e6 for r in rs]
            lost_each = [unrouted_fraction(r["summary"]) for r in rs]
            lost = statistics.median(lost_each)
            cut = statistics.median(timeout_share(r) for r in rs)
            retried = [retried_share(r) for r in rs]
            notes = ["overloaded" if lost > OVERLOADED else "timeout-bound" if cut > TIMEOUT_BOUND else "",
                     "a lower bound" if statistics.median(retried) > 0.01 else ""]
            mark = "; ".join(n for n in notes if n)
            mark = f" ({mark})" if mark else ""
            lines.append(f"| {g} | {label} | {median_range([calls_per_request(r) for r in rs], '{:,.1f}')} | "
                         f"{median_range([r['summary']['segments_per_request'] for r in rs], '{:,.1f}')} | "
                         f"{median_range([r['summary']['lookup_ns']['p50'] / 1e6 for r in rs], '{:,.2f}')} | "
                         f"{median_range(p99, '{:,.1f}')}{mark} | "
                         f"{median_range([timeout_share(r) for r in rs], '{:.1%}')} | "
                         f"{median_range(retried, '{:.1%}')} | {median_range(lost_each, '{:.1%}')} | "
                         f"{median_range([r['summary']['reuse_ratio'] for r in rs], '{:.3f}')} | "
                         f"{median_range([replica_rate(r, 'lookups_per_s') for r in rs], '{:,.0f}')} | "
                         f"{median_range([replica_rate(r, 'segments_per_s') for r in rs], '{:,.0f}')} | "
                         f"{len(rs)} ({n_aside}) | {ids_of(rs)} |")
    return lines


LIVE_DOC = ROOT / "docs" / "segment-length-and-hot-segments.md"
LIVE_TABLES = {"segment-length-live": seglen_live_rows, "hot-segments": hot_rows, "hot-segments-cache-cost": cache_cost_rows,
               "hot-segments-rerun": hot_rerun_rows, "batched-lookups": batched_rows}


HEADER = ["| Experiment | Setting | Metric | Value | Mode | Source |", "|---|---|---|---|---|---|"]


def fill(text: str, begin: str, end: str, lines: list, name: str, header=HEADER) -> str:
    if text.count(begin) != 1 or text.count(end) != 1 or text.index(begin) > text.index(end):
        raise SystemExit(f"render_results: {name} needs exactly one {begin} … {end} section")
    head, rest = text.split(begin)
    old, tail = rest.split(end)
    indent = old[len(old.rstrip(" ")):]  # an end marker inside a list item keeps its place in it
    return head + begin + "\n" + "\n".join(header + lines) + "\n" + indent + end + tail


# The README's shared-key benchmark table: go test benchmarks of one replica
# whose workers all hold the same keys (internal/index/bench_test.go), run
# as test binaries of three commits in one job (analysis/import_go_bench.py
# wrote the runs). Each cell is the median over the repetitions of one
# run; the commits, in order, with what each changed (the README's text
# says it in full).
SHARED_KEY_BEGIN, SHARED_KEY_END = "<!-- results:shared-key-benchmark:begin -->", "<!-- results:shared-key-benchmark:end -->"
SHARED_KEY_BUILDS = [("52f875b", "before"), ("316cbc4", "sorted and merged"), ("3e9afb3", "+ epoch by slot")]
SHARED_KEY_ROWS = [("LongestPrefixSharedChain/keys=shared", "lookup of a 16-block chain shared by every worker, each to a random depth"),
                   ("ApplySharedKey/keys=shared", "update (a delete and a put) of one key every worker holds")]
SHARED_KEY_WORKERS = [256, 1024, 4096]


def microbench_runs(results: Path, cairn_sim) -> list:
    """The go test benchmark runs under results/microbench/ that pass
    `cairn-sim check` (or, read from summaries alone, whose stored check
    result is ok) and were built from a clean tree."""
    runs = []
    for d in sorted(p for p in (results / "microbench").iterdir() if p.is_dir()):
        summary = json.loads((d / "summary.json").read_text())
        if summary.get("format") != "go test -bench":
            continue
        if cairn_sim is None:
            ok = json.loads((d / "derived.json").read_text())["check"] == "ok"
        else:
            ok = subprocess.run([cairn_sim, "check", str(d)], capture_output=True).returncode == 0
        manifest = json.loads((d / "manifest.json").read_text())
        if ok and not manifest["git_dirty"]:
            runs.append({"dir": d, "manifest": manifest, "summary": summary})
    return runs


def short_time(ns: float) -> str:
    """ns to three significant figures, in ns, µs or ms."""
    for unit, scale in (("ms", 1e6), ("µs", 1e3), ("ns", 1)):
        if ns >= scale or unit == "ns":
            v = ns / scale
            return f"{v:.{max(0, 2 - int(math.floor(math.log10(v))))}f} {unit}"


def shared_key_block(results: Path, cairn_sim) -> list:
    runs = microbench_runs(results, cairn_sim)
    chosen = []
    for commit, _ in SHARED_KEY_BUILDS:
        rs = [r for r in runs if r["manifest"]["git_commit"].startswith(commit)]
        if len(rs) != 1:
            raise SystemExit(f"render_results: {len(rs)} usable go test benchmark runs of {commit}, want 1")
        chosen.append(rs[0])
    # One job: the same start, node and CPU for every commit, so the
    # columns compare code, not machines. The README names the CPU.
    hosts = {(r["manifest"]["started_at"], tuple(r["manifest"]["host"]["node_names"]), r["manifest"]["host"]["cpu_model"])
             for r in chosen}
    if len(hosts) != 1:
        raise SystemExit(f"render_results: the shared-key benchmark runs are not from one job: {sorted(hosts)}")
    cpu = chosen[0]["manifest"]["host"]["cpu_model"]
    if "Xeon(R) CPU E5-2680 v4" not in cpu:
        raise SystemExit(f"render_results: the README names the CPU as a Xeon E5-2680 v4; the runs ran on {cpu}")
    reps = set()
    lines = ["  | benchmark | workers | " + " | ".join(f"{what} (`{c}`)" for c, what in SHARED_KEY_BUILDS) + " |",
             "  |---|--:|" + "--:|" * len(SHARED_KEY_BUILDS)]
    for bench, what in SHARED_KEY_ROWS:
        medians = []  # per commit, per worker count
        for r in chosen:
            row = []
            for w in SHARED_KEY_WORKERS:
                ns = [b["ns_per_op"] for b in r["summary"]["benchmarks"] if b["name"] == f"{bench}/workers={w}"]
                if not ns:
                    raise SystemExit(f"render_results: {r['dir'].name} has no {bench}/workers={w}")
                reps.add(len(ns))
                row.append(statistics.median(ns))
            medians.append(row)
        for i, w in enumerate(SHARED_KEY_WORKERS):
            lines.append(f"  | {what} | {w:,} | " + " | ".join(short_time(m[i]) for m in medians) + " |")
        # How the time grows with the workers: the exponent k in time ∝
        # workers^k between neighbouring sizes (1 = in proportion, 2 = with
        # the square), from the medians above.
        steps = list(zip(SHARED_KEY_WORKERS, SHARED_KEY_WORKERS[1:]))
        lines.append(f"  | {what}: growth exponent | " + ", ".join(f"{a:,}→{b:,}" for a, b in steps) + " | "
                     + " | ".join(", ".join(f"{math.log(m[j + 1] / m[j]) / math.log(b / a):.2f}"
                                            for j, (a, b) in enumerate(steps)) for m in medians) + " |")
    if len(reps) != 1:
        raise SystemExit(f"render_results: the shared-key benchmarks ran {sorted(reps)} times, want one count")
    ids = ", ".join(f"`{r['dir'].name}`" for r in chosen)
    return lines + ["", f"  Median time per call over {reps.pop()} repetitions; a growth exponent k means the time grows "
                        f"as workers^k between the two sizes. Runs {ids}."]


RUN_ID = re.compile(r"`(\d{8}T\d{6}Z-[0-9a-f]{7}(?:-[0-9a-z]+)*)`")


def unresolved(texts: dict, results: Path) -> list:
    """(file, run id) for every run id cited in texts with no directory
    results/<experiment>/<run id>/."""
    have = {d.name for d in results.glob("*/*") if d.is_dir()}
    return [(f, i) for f, text in texts.items() for i in sorted(set(RUN_ID.findall(text))) if i not in have]


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--results", default=str(ROOT / "results"))
    p.add_argument("--cairn-sim", default=str(ROOT / "bin" / "cairn-sim"))
    p.add_argument("--check", action="store_true")
    p.add_argument("--from-summaries", action="store_true",
                   help="read runs exported by analysis/export_reference.py, trusting their summaries")
    args = p.parse_args()
    cairn_sim = None if args.from_summaries else args.cairn_sim
    if cairn_sim is not None and not Path(cairn_sim).is_file():
        print(f"render_results: {cairn_sim} not found; run `make build` first", file=sys.stderr)
        return 1
    rows = render(Path(args.results), cairn_sim)
    detail = render(Path(args.results), cairn_sim, DETAIL) + scaling_rows(Path(args.results), cairn_sim, None)
    stale = []
    readme = ROOT / "README.md"
    text = fill(readme.read_text(), HEADLINE_BEGIN, HEADLINE_END, headline([line for _, line in rows + detail]), "README.md")
    text = fill(text, SHARED_KEY_BEGIN, SHARED_KEY_END, shared_key_block(Path(args.results), cairn_sim), "README.md",
                header=[])
    files = {readme: fill(text, RERUN_LIVE_BEGIN, RERUN_LIVE_END, rerun_sentence(Path(args.results), cairn_sim), "README.md",
                          header=[])}
    doc = ROOT / "docs" / "results.md"
    if doc.exists():
        text = fill(doc.read_text(), BEGIN, END, [line for _, line in rows], "docs/results.md")
        if SCORE_BEGIN in text:
            text = fill(text, SCORE_BEGIN, SCORE_END, score_rows(Path(args.results), cairn_sim), "docs/results.md",
                        header=[])
        for begin, end, rows_of in ((DESIGN_BEGIN, DESIGN_END, design_rows),
                                    (STALE_SCORE_BEGIN, STALE_SCORE_END, staleness_score_rows),
                                    (FLEET_BEGIN, FLEET_END, fleet_rows), (TWIN_BEGIN, TWIN_END, twin_rows)):
            if begin in text:
                text = fill(text, begin, end, rows_of(Path(args.results), cairn_sim), "docs/results.md", header=[])
        for experiment in sorted({e for e, _ in rows}):
            b, e = f"<!-- results:{experiment}:begin -->", f"<!-- results:{experiment}:end -->"
            if b in text:
                text = fill(text, b, e, [line for x, line in rows if x == experiment], "docs/results.md")
        for experiment in sorted({e for e, _ in detail}):
            b, e = f"<!-- results:{experiment}:all:begin -->", f"<!-- results:{experiment}:all:end -->"
            if b in text:
                text = fill(text, b, e, [line for x, line in detail if x == experiment], "docs/results.md")
        files[doc] = text
    if LIVE_DOC.exists():
        text = LIVE_DOC.read_text()
        for name, rows_of in LIVE_TABLES.items():
            b, e = f"<!-- table:{name}:begin -->", f"<!-- table:{name}:end -->"
            if b in text:
                head, rest = text.split(b)
                _, tail = rest.split(e)
                text = head + b + "\n" + "\n".join(rows_of(Path(args.results), cairn_sim)) + "\n" + e + tail
        files[LIVE_DOC] = text
    for f, text in files.items():
        if f.read_text() != text:
            stale.append(f)
            if not args.check:
                f.write_text(text)
    if args.check:
        for f in stale:
            print(f"render_results: {f.relative_to(ROOT)} is not what the runs produce", file=sys.stderr)
        missing = unresolved({f: text for f, text in files.items()}, Path(args.results))
        for f, i in missing:
            print(f"render_results: {f.relative_to(ROOT)} cites run {i}, which has no directory under "
                  f"{args.results}", file=sys.stderr)
        return 1 if stale or missing else 0
    print("wrote " + (", ".join(str(f.relative_to(ROOT)) for f in stale) or "nothing (already up to date)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
