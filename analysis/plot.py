#!/usr/bin/env python3
"""Regenerate an experiment's figures from its run directories.

Reads results/<experiment>/<run-id>/ (manifest.json, invariants.json,
summary.json) and writes results/<experiment>/figures/. A figure uses only
complete runs that pass `cairn-sim check` (which recomputes each summary
from the raw records), were built from a clean source tree and whose
invariants all passed; every other run is listed as excluded. Each figure
has a sidecar JSON file naming the runs it was drawn from.

Usage:
    python analysis/plot.py <experiment> [--results DIR] [--cairn-sim BIN] [--include-dirty]
"""

from __future__ import annotations

import argparse
import gzip
import json
import re
import statistics
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402  (the backend must be chosen first)

from runs import (FALLS_BEHIND, GENERATOR_BOUND, KEEPS_UP, OVERLOADED, batch_limits, dispatch_shortfall,  # noqa: E402
                  hot_shards, load_runs, load_state, lookup_load, only_lost_requests, unrouted_fraction,
                  worst_segment_len)

POLICY_ORDER = ["random", "least_loaded", "approximate", "full_replica", "cells", "cairn", "oracle"]


def by_policy(runs):
    groups = {}
    for r in runs:
        groups.setdefault(r["summary"]["extra"]["policy"], []).append(r)
    order = [p for p in POLICY_ORDER if p in groups] + sorted(set(groups) - set(POLICY_ORDER))
    return order, groups


def plot_policy_comparison(experiment: str, runs, excluded, out_dir: Path) -> Path:
    order, groups = by_policy(runs)
    modes = {r["manifest"]["mode"] for r in runs}
    synthetic = any(r["manifest"]["cost_model_provenance"] == "synthetic" for r in runs)
    dirty = any(r["manifest"]["git_dirty"] for r in runs)
    time_label = "virtual time" if modes == {"des"} else "wall time"

    fig, (ax_reuse, ax_ttft) = plt.subplots(1, 2, figsize=(11, 4.2))
    for i, policy in enumerate(order):
        rs = groups[policy]
        reuse = [r["summary"]["reuse_ratio"] for r in rs if r["summary"]["reuse_ratio"] is not None]
        p50 = [r["summary"]["ttft_ns"]["p50"] / 1e6 for r in rs if r["summary"]["ttft_ns"]["p50"] is not None]
        p99 = [r["summary"]["ttft_ns"]["p99"] / 1e6 for r in rs if r["summary"]["ttft_ns"]["p99"] is not None]
        # Individual runs as points, the median across runs as a bar.
        ax_reuse.scatter([i] * len(reuse), reuse, color="tab:blue", zorder=3, s=18)
        if reuse:
            ax_reuse.hlines(statistics.median(reuse), i - 0.3, i + 0.3, color="tab:blue")
        ax_ttft.scatter([i - 0.1] * len(p50), p50, color="tab:green", zorder=3, s=18,
                        label="p50" if i == 0 else None)
        ax_ttft.scatter([i + 0.1] * len(p99), p99, color="tab:red", zorder=3, s=18,
                        label="p99" if i == 0 else None)
    for ax in (ax_reuse, ax_ttft):
        ax.set_xticks(range(len(order)), order, rotation=20)
        ax.grid(axis="y", alpha=0.3)
    ax_reuse.set_ylabel("reuse ratio (prefill tokens served from cache)")
    ax_reuse.set_ylim(0, 1)
    ax_ttft.set_ylabel(f"simulated time to first token (ms, {time_label})")
    ax_ttft.set_yscale("log")
    ax_ttft.legend()

    notes = [f"{len(runs)} runs"]
    if modes == {"des"}:
        notes.append("simulation: virtual time")
    if synthetic:
        notes.append("synthetic cost model")
    if dirty:
        notes.append("INCLUDES DIRTY RUNS - NOT CITABLE")
    fig.suptitle(f"{experiment}: routing policies ({'; '.join(notes)})", fontsize=11)
    fig.tight_layout()

    out_dir.mkdir(parents=True, exist_ok=True)
    png = out_dir / f"{experiment}_by_policy.png"
    fig.savefig(png, dpi=150)
    plt.close(fig)
    sidecar = {
        "figure": png.name,
        "script": "analysis/plot.py",
        "experiment": experiment,
        "runs": [r["manifest"]["run_id"] for r in runs],
        "excluded": excluded,
        "labels": notes,
    }
    png.with_suffix(".json").write_text(json.dumps(sidecar, indent=2) + "\n")
    return png


def plot_segment_length(experiment: str, runs, excluded, out_dir: Path) -> Path:
    """Fan-out, imbalance, reuse and lookup time against segment length g."""
    by_g = {}
    for r in runs:
        by_g.setdefault(r["summary"]["extra"]["labels"]["segment_len"], []).append(r)
    gs = sorted(by_g)
    modes = {r["manifest"]["mode"] for r in runs}
    synthetic = any(r["manifest"]["cost_model_provenance"] == "synthetic" for r in runs)
    dirty = any(r["manifest"]["git_dirty"] for r in runs)
    time_label = "virtual time" if modes == {"des"} else "wall time"

    def series(metric):
        return [[metric(r["summary"]) for r in by_g[g]] for g in gs]

    panels = [
        ("segments queried per request", lambda s: s["segments_per_request"], False),
        ("shard imbalance (max/mean applied mutations)", lambda s: s["extra"]["imbalance"]["applied"], False),
        ("reuse ratio", lambda s: s["reuse_ratio"], False),
        (f"lookup time p99 (ms, {time_label})", lambda s: s["lookup_ns"]["p99"] / 1e6, True),
    ]
    fig, axes = plt.subplots(1, len(panels), figsize=(16, 4))
    for ax, (label, metric, logy) in zip(axes, panels):
        values = series(metric)
        for g, vs in zip(gs, values):
            ax.scatter([g] * len(vs), vs, color="tab:blue", s=16, zorder=3)
        ax.plot(gs, [statistics.median(vs) for vs in values], color="tab:blue")
        ax.set_xscale("log", base=2)
        ax.set_xticks(gs, [str(g) for g in gs])
        ax.set_xlabel("segment length g (blocks per segment)")
        ax.set_ylabel(label)
        if logy:
            ax.set_yscale("log")
        ax.grid(alpha=0.3)

    seeds = sorted({r["manifest"]["seed"] for r in runs})
    notes = [f"{len(runs)} runs", f"seeds {seeds[0]}-{seeds[-1]}", "points: runs; line: median"]
    if modes == {"des"}:
        notes.append("simulation: virtual time, replicas answer instantly")
    if synthetic:
        notes.append("synthetic cost model")
    if dirty:
        notes.append("INCLUDES DIRTY RUNS - NOT CITABLE")
    fig.suptitle(f"{experiment} ({'; '.join(notes)})", fontsize=10)
    fig.tight_layout()
    out_dir.mkdir(parents=True, exist_ok=True)
    png = out_dir / f"{experiment}_by_segment_len.png"
    fig.savefig(png, dpi=150)
    plt.close(fig)
    sidecar = {"figure": png.name, "script": "analysis/plot.py", "experiment": experiment,
               "runs": [r["manifest"]["run_id"] for r in runs], "excluded": excluded, "labels": notes}
    png.with_suffix(".json").write_text(json.dumps(sidecar, indent=2) + "\n")
    return png


def plot_segment_length_live(experiment: str, runs, excluded, out_dir: Path) -> Path:
    """Live segment-length runs: lookup time, replica imbalance and fan-out
    against g, one row per workload and one line per lookup parallelism.
    Also chooses the segment length and hot shards for the hot-segment
    runs, by the rules in runs.py, and records them in the sidecar."""
    usable = []
    for r in runs:
        why = dispatch_shortfall(r["summary"])
        if why:
            excluded.append({"run_id": r["manifest"]["run_id"], "reason": "did not offer its load: " + why})
        elif r["failed"] and not only_lost_requests(r["dir"]):
            excluded.append({"run_id": r["manifest"]["run_id"], "reason": "failed invariants: " + ", ".join(r["failed"])})
        else:
            usable.append(r)
    runs = usable
    if not runs:
        raise SystemExit("plot: every run fell short of its configured load")

    def workload(r):
        l = r["summary"]["extra"]["labels"]
        return "Mooncake trace" if l["workload"] == "mooncake" else f"synthetic, system prompts Zipf s={l['system_prompt_zipf']}"

    rows = sorted({workload(r) for r in runs}, key=lambda w: (not w.startswith("Mooncake"), w))
    ps = sorted({r["summary"]["extra"]["labels"]["parallelism"] for r in runs})
    gs = sorted({r["summary"]["extra"]["labels"]["segment_len"] for r in runs})
    panels = [
        ("lookup time p99 (ms, routed requests)", lambda r: r["summary"]["lookup_ns"]["p99"] / 1e6, True),
        ("lookup time p50 (ms, routed requests)", lambda r: r["summary"]["lookup_ns"]["p50"] / 1e6, True),
        ("replica imbalance (max/mean lookups/s)", lambda r: lookup_load(r)["imbalance"], False),
        ("segments looked up per request", lambda r: r["summary"]["segments_per_request"], True),
        ("requests lost (never routed or unfinished)", lambda r: unrouted_fraction(r["summary"]), False),
    ]
    colors = ["tab:blue", "tab:orange", "tab:green", "tab:red"]
    fig, axes = plt.subplots(len(rows), len(panels), figsize=(4.2 * len(panels), 3.2 * len(rows)), squeeze=False)
    for i, w in enumerate(rows):
        for j, (label, metric, logy) in enumerate(panels):
            ax = axes[i][j]
            for p, color in zip(ps, colors):
                xs, meds = [], []
                for g in gs:
                    vs = [metric(r) for r in runs if workload(r) == w and r["summary"]["extra"]["labels"]["parallelism"] == p
                          and r["summary"]["extra"]["labels"]["segment_len"] == g]
                    lost = [unrouted_fraction(r["summary"]) for r in runs if workload(r) == w
                            and r["summary"]["extra"]["labels"]["parallelism"] == p
                            and r["summary"]["extra"]["labels"]["segment_len"] == g]
                    vs = [v for v in vs if v is not None]
                    if vs:
                        # Hollow: overloaded, so lookup times cover only the requests that got through.
                        over = statistics.median(lost) > OVERLOADED
                        ax.scatter([g] * len(vs), vs, s=12, zorder=3, edgecolors=color,
                                   facecolors="none" if over else color)
                        xs.append(g)
                        meds.append(statistics.median(vs))
                ax.plot(xs, meds, color=color, label=f"parallelism {'all' if p >= 1000 else p}")
            ax.set_xscale("log", base=2)
            ax.set_xticks(gs, [str(g) for g in gs])
            if logy:
                ax.set_yscale("log")
            ax.grid(alpha=0.3)
            ax.set_title(w if j == 0 else "", fontsize=9, loc="left")
            if i == len(rows) - 1:
                ax.set_xlabel("segment length g (blocks per segment)")
            ax.set_ylabel(label, fontsize=8)
    axes[0][0].legend(fontsize=8)
    notes = common_notes(runs) + ["live: real replicas and routers, wall time", "points: runs; line: median",
                                  f"hollow: over {OVERLOADED:.0%} of requests lost (lookup times are of the rest)"]
    fig.suptitle(f"{experiment} ({'; '.join(notes)})", fontsize=10)
    png = save(fig, experiment, "by_segment_len", runs, excluded, notes, out_dir)

    choice = worst_segment_len(runs)
    at_worst = [r for r in runs if r["summary"]["extra"]["labels"]["workload"] == "mooncake"
                and r["summary"]["extra"]["labels"]["parallelism"] == 4
                and r["summary"]["extra"]["labels"]["segment_len"] == choice["segment_len"]]
    choice["hot_shards"] = hot_shards(at_worst)
    choice["hot_shard_runs"] = [r["manifest"]["run_id"] for r in at_worst]
    sidecar = json.loads(png.with_suffix(".json").read_text())
    sidecar["hot_segment_choice"] = choice
    png.with_suffix(".json").write_text(json.dumps(sidecar, indent=2) + "\n")
    print(f"worst segment length {choice['segment_len']} ({choice['rule']}); hot shards {choice['hot_shards']}")
    return png


HOT_SETUPS = ["baseline", "replicas-fastest", "replicas-two-choices", "cache-100ms", "cache-1s", "both"]


def hot_setup(run) -> str:
    """Which hot-segment setup a run used, from its resolved configuration."""
    cfg = (run["dir"] / "config.resolved.yaml").read_text()
    hot, two = "hot_shards:" in cfg, "replica_choice: two_choices" in cfg
    ttl = re.search(r"cache_ttl_ms: (\d+)", cfg)
    if hot and ttl:
        return "both"
    if hot:
        return "replicas-two-choices" if two else "replicas-fastest"
    if ttl:
        return "cache-1s" if ttl.group(1) == "1000" else f"cache-{ttl.group(1)}ms"
    return "baseline"


def plot_hot_segments(experiment: str, runs, excluded, out_dir: Path) -> Path:
    """Lookup p99 and p50 of each hot-segment setup, one panel pair per
    segment length; each run a point, the median a bar."""
    usable = []
    for r in runs:
        why = dispatch_shortfall(r["summary"])
        if why:
            excluded.append({"run_id": r["manifest"]["run_id"], "reason": "did not offer its load: " + why})
        elif r["failed"] and not only_lost_requests(r["dir"]):
            excluded.append({"run_id": r["manifest"]["run_id"], "reason": "failed invariants: " + ", ".join(r["failed"])})
        else:
            usable.append(r)
    runs = usable
    gs = sorted({r["summary"]["extra"]["labels"]["segment_len"] for r in runs})
    fig, axes = plt.subplots(len(gs), 2, figsize=(13, 3.6 * len(gs)), squeeze=False)
    medians = {}
    for i, g in enumerate(gs):
        for j, (q, label) in enumerate([("p99", "lookup time p99 (ms)"), ("p50", "lookup time p50 (ms)")]):
            ax = axes[i][j]
            for x, s in enumerate(HOT_SETUPS):
                vs = [r["summary"]["lookup_ns"][q] / 1e6 for r in runs
                      if r["summary"]["extra"]["labels"]["segment_len"] == g and hot_setup(r) == s]
                if not vs:
                    continue
                m = statistics.median(vs)
                medians.setdefault(f"g{g}", {}).setdefault(s, {})[q + "_ms"] = m
                medians[f"g{g}"][s]["runs"] = len(vs)
                ax.bar(x, m, color="tab:blue" if s == "baseline" else "tab:gray", alpha=0.5)
                ax.scatter([x] * len(vs), vs, color="black", s=12, zorder=3)
            ax.set_xticks(range(len(HOT_SETUPS)), HOT_SETUPS, rotation=20, fontsize=8)
            ax.set_ylabel(label, fontsize=8)
            ax.set_title(f"segment length {g}", fontsize=9, loc="left")
            ax.grid(alpha=0.3, axis="y")
    notes = common_notes(runs) + ["live, Mooncake trace, lookup parallelism 4", "bars: median; points: runs",
                                  "lookups time out at 50 ms, which caps p99 at segment length 256"]
    fig.suptitle(f"{experiment} ({'; '.join(notes)})", fontsize=10)
    png = save(fig, experiment, "by_setup", runs, excluded, notes, out_dir)
    sidecar = json.loads(png.with_suffix(".json").read_text())
    sidecar["medians"] = medians
    png.with_suffix(".json").write_text(json.dumps(sidecar, indent=2) + "\n")
    return png


def plot_index_scaling(experiment: str, runs, excluded, out_dir: Path) -> Path:
    """Load-generator runs: the rate the index applied against shards, one
    line (the median over seeds) per offered load and batch setting, and
    each replica's rate and memory."""
    def shards(r):
        return r["summary"]["extra"]["labels"]["shards"]

    def load_of(r):
        return r["summary"]["extra"]["labels"]["workers"], r["summary"]["extra"]["configured_per_s"], batch_limits(r["dir"])

    loads = sorted({load_of(r) for r in runs})
    batches = sorted({load[2] for load in loads})
    cmap = plt.get_cmap("viridis")
    colors = {load: cmap(0.9 * i / max(1, len(loads) - 1)) for i, load in enumerate(loads)}
    ss = sorted({shards(r) for r in runs})
    dirty = any(r["manifest"]["git_dirty"] for r in runs)
    fig, axes = plt.subplots(1, 3, figsize=(16, 5.6))

    def marker(r, color):
        return {KEEPS_UP: dict(marker="o", color=color), FALLS_BEHIND: dict(marker="o", facecolors="none", edgecolors=color),
                GENERATOR_BOUND: dict(marker="x", color=color)}[load_state(r["summary"])]

    def label(load):
        workers, configured, (most, delay) = load
        text = f"{workers:,} workers x {configured // workers:,}/s each"
        return text + (f", batches of up to {most:,} or {delay} ms" if len(batches) > 1 else "")

    ax = axes[0]
    for load in loads:
        rs = [r for r in runs if load_of(r) == load]
        xs = sorted({shards(r) for r in rs})
        ax.plot(xs, [statistics.median(r["summary"]["applied_per_s"] for r in rs if shards(r) == s) / 1e3 for s in xs],
                color=colors[load], linewidth=1, label=label(load))
        for r in rs:
            ax.scatter([shards(r)], [r["summary"]["applied_per_s"] / 1e3], s=30, zorder=3, **marker(r, colors[load]))
        ax.axhline(load[1] / 1e3, color=colors[load], linestyle=":", linewidth=1)
    ax.set_yscale("log")
    ax.set_ylabel("mutations applied per second, all replicas (thousands)")
    fig.legend(*ax.get_legend_handles_labels(), loc="lower center", ncol=4, fontsize=7, title="offered load",
               title_fontsize=7)

    def per_replica(ax, key, scale, ylabel):
        for load in loads:
            vals = {s: [rep[key] / scale for r in runs if load_of(r) == load and shards(r) == s
                        for rep in r["summary"]["replicas"] if rep[key] is not None] for s in ss}
            measured = [s for s in ss if vals[s]]
            for s in measured:
                ax.scatter([s] * len(vals[s]), vals[s], color=colors[load], s=10, zorder=3)
            ax.plot(measured, [statistics.median(vals[s]) for s in measured], color=colors[load], linewidth=1)
        ax.set_ylabel(ylabel)
        ax.set_ylim(bottom=0)

    per_replica(axes[1], "applied_per_s", 1e3, "applied per replica (thousands/s)")
    per_replica(axes[2], "max_rss_bytes", 1e9, "peak resident memory per replica (GB)")
    for ax in axes:
        ax.set_xscale("log", base=2)
        ax.set_xticks(ss, [str(s) for s in ss])
        ax.set_xlabel("shards (one replica each)")
        ax.grid(alpha=0.3)

    host = runs[0]["manifest"]["host"]
    seeds = sorted({r["manifest"]["seed"] for r in runs})
    notes = [f"{len(runs)} runs", f"seed{'s' if len(seeds) > 1 else ''} {', '.join(map(str, seeds))}",
             f"live: every process on one machine ({host['cores']} cores, {host['memory_gb']:.0f} GB), loopback",
             "filled: keeps up; hollow: falls behind; x: generator-bound; dotted: offered rate; lines: median"]
    if len(batches) == 1:
        notes.insert(3, f"batches of up to {batches[0][0]:,} mutations or {batches[0][1]} ms")
    if dirty:
        notes.append("INCLUDES DIRTY RUNS - NOT CITABLE")
    fig.suptitle(f"{experiment} ({'; '.join(notes[:-1] if not dirty else notes[:-2])})\n"
                 f"{notes[-1] if not dirty else '; '.join(notes[-2:])}", fontsize=10)
    fig.tight_layout(rect=(0, 0.13, 1, 1))
    out_dir.mkdir(parents=True, exist_ok=True)
    png = out_dir / f"{experiment}_by_shards.png"
    fig.savefig(png, dpi=150)
    plt.close(fig)
    sidecar = {"figure": png.name, "script": "analysis/plot.py", "experiment": experiment,
               "runs": [r["manifest"]["run_id"] for r in runs], "excluded": excluded, "labels": notes,
               "load_state": {r["manifest"]["run_id"]: load_state(r["summary"]) for r in runs}}
    png.with_suffix(".json").write_text(json.dumps(sidecar, indent=2) + "\n")
    return png


def fault_of(run):
    """The run's injected fault (the first), or None."""
    faults = run["summary"]["extra"]["labels"].get("faults") or []
    return faults[0] if faults else None


def save(fig, experiment, name, runs, excluded, notes, out_dir: Path) -> Path:
    fig.tight_layout()
    out_dir.mkdir(parents=True, exist_ok=True)
    png = out_dir / f"{experiment}_{name}.png"
    fig.savefig(png, dpi=150)
    plt.close(fig)
    sidecar = {"figure": png.name, "script": "analysis/plot.py", "experiment": experiment,
               "runs": [r["manifest"]["run_id"] for r in runs], "excluded": excluded, "labels": notes}
    png.with_suffix(".json").write_text(json.dumps(sidecar, indent=2) + "\n")
    return png


def common_notes(runs):
    notes = [f"{len(runs)} runs", f"seeds {', '.join(map(str, sorted({r['manifest']['seed'] for r in runs})))}"]
    if {r["manifest"]["mode"] for r in runs} == {"des"}:
        notes.append("simulation: virtual time")
    if any(r["manifest"]["cost_model_provenance"] == "synthetic" for r in runs):
        notes.append("synthetic cost model")
    if any(r["manifest"]["git_dirty"] for r in runs):
        notes.append("INCLUDES DIRTY RUNS - NOT CITABLE")
    return notes


def plot_staleness(experiment: str, runs, excluded, out_dir: Path) -> Path:
    """Reuse and false matches against injected lag; reuse against loss, and index false negatives against loss
    bursts, with and without anti-entropy."""
    lag = [r for r in runs if (fault_of(r) or {}).get("kind") == "link_delay"]
    loss = [r for r in runs if (fault_of(r) or {}).get("kind") == "link_loss"]
    burst = [r for r in runs if (fault_of(r) or {}).get("kind") == "partition"]
    fig, axes = plt.subplots(1, 4 if burst else 3, figsize=(21 if burst else 16, 4.4))

    def xpos(v, zero):
        return v if v > 0 else zero

    if lag:
        delays = sorted({fault_of(r)["delay_ms"] for r in lag})
        zero = min([d for d in delays if d > 0] or [1]) / 10
        for ax, key, label, color in [(axes[0], "reuse_ratio", "reuse ratio", "tab:blue"),
                                      (axes[1], "false_positive_reuse", "false-positive reuse", "tab:red"),
                                      (axes[1], "index_false_negative", "index false negatives", "tab:orange")]:
            pts = {d: [r["summary"][key] for r in lag if fault_of(r)["delay_ms"] == d and r["summary"][key] is not None] for d in delays}
            xs = [xpos(d, zero) for d in delays if pts[d]]
            ax.plot(xs, [statistics.median(pts[d]) for d in delays if pts[d]], marker="o", label=label, color=color)
            for r in lag:
                if r["summary"][key] is not None:
                    ax.scatter([xpos(fault_of(r)["delay_ms"], zero)], [r["summary"][key]], s=14, alpha=0.6, zorder=3,
                               facecolors="none" if r["failed"] else color,
                               edgecolors="tab:red" if r["failed"] else color)
        for ax in axes[:2]:
            ax.set_xscale("log")
            ax.set_xlabel(f"injected ingest lag (ms, log; 0 drawn at {zero:g})")
            ax.grid(alpha=0.3)
            ax.legend(fontsize=8)
        axes[0].set_ylabel("reuse ratio")
        axes[1].set_ylabel("fraction")
    if loss:
        ax = axes[2]
        probs = sorted({fault_of(r)["probability"] for r in loss})
        zero = min([p for p in probs if p > 0] or [1e-3]) / 10
        for ae, color in zip(sorted({r["summary"]["extra"]["labels"]["anti_entropy_interval_s"] for r in loss}), ["tab:blue", "tab:orange", "tab:green"]):
            sub = [r for r in loss if r["summary"]["extra"]["labels"]["anti_entropy_interval_s"] == ae]
            label = "anti-entropy off" if ae == 0 else f"anti-entropy every {ae:g} s"
            med = []
            for p in probs:
                rs = [r for r in sub if fault_of(r)["probability"] == p and r["summary"]["reuse_ratio"] is not None]
                for r in rs:
                    ax.scatter([xpos(p, zero)], [r["summary"]["reuse_ratio"]], s=22, zorder=3,
                               facecolors="none" if r["failed"] else color,
                               edgecolors="tab:red" if r["failed"] else color)
                if rs:
                    med.append((xpos(p, zero), statistics.median(r["summary"]["reuse_ratio"] for r in rs)))
            ax.plot([m[0] for m in med], [m[1] for m in med], marker="o", label=label, color=color)
        ax.set_xscale("log")
        ax.set_xlabel(f"fraction of batches lost (log; 0 drawn at {zero:g})")
        ax.set_ylabel("reuse ratio")
        ax.grid(alpha=0.3)
        ax.legend(fontsize=8)
    if burst:
        ax = axes[3]
        lengths = sorted({fault_of(r)["until_s"] - fault_of(r)["at_s"] for r in burst})
        for ae, color in zip(sorted({r["summary"]["extra"]["labels"]["anti_entropy_interval_s"] for r in burst}), ["tab:blue", "tab:orange"]):
            sub = [r for r in burst if r["summary"]["extra"]["labels"]["anti_entropy_interval_s"] == ae]
            med = []
            for d in lengths:
                rs = [r for r in sub if fault_of(r)["until_s"] - fault_of(r)["at_s"] == d and r["summary"]["index_false_negative"] is not None]
                for r in rs:
                    ax.scatter([d], [r["summary"]["index_false_negative"]], s=22, zorder=3,
                               facecolors="none" if r["failed"] else color, edgecolors="tab:red" if r["failed"] else color)
                if rs:
                    med.append((d, statistics.median(r["summary"]["index_false_negative"] for r in rs)))
            ax.plot([m[0] for m in med], [m[1] for m in med], marker="o", color=color,
                    label="anti-entropy off" if ae == 0 else f"anti-entropy every {ae:g} s")
        ax.set_xlabel("every agent cut off from every replica for (s)")
        ax.set_ylabel("index false negatives")
        ax.grid(alpha=0.3)
        ax.legend(fontsize=8)
    notes = common_notes(runs) + ["line: median", "hollow red: the index never converged (run's invariants failed)"]
    fig.suptitle(f"{experiment} ({'; '.join(notes)})", fontsize=9)
    return save(fig, experiment, "lag_and_loss", runs, excluded, notes, out_dir)


def per_second(run, block_size):
    """Per-second reuse ratio, failed-segment fraction and lookup p99 from a run's request records."""
    buckets = {}
    with gzip.open(run["dir"] / "requests.jsonl.gz", "rt") as f:
        for line in f:
            r = json.loads(line)
            b = buckets.setdefault(r["decide_ns"] // 10**9, {"true": 0, "input": 0, "q": 0, "failed": 0, "lookup": []})
            b["true"] += r["true_blocks"] * block_size
            b["input"] += r["input_tokens"]
            b["q"] += r["segments_queried"]
            b["failed"] += r["segments_failed"]
            b["lookup"].append(r["lookup_ns"])
    out = {}
    for s, b in buckets.items():
        lk = sorted(b["lookup"])
        out[s] = (b["true"] / b["input"] if b["input"] else None, b["failed"] / b["q"] if b["q"] else 0.0,
                  lk[max(0, -(-99 * len(lk) // 100) - 1)] / 1e6)
    return out


def smooth(series, window=5):
    xs = sorted(series)
    out = []
    for i, x in enumerate(xs):
        vals = [series[y] for y in xs[max(0, i - window + 1):i + 1] if series[y] is not None]
        out.append((x, statistics.fmean(vals) if vals else None))
    return out


def plot_fault_recovery(experiment: str, runs, excluded, out_dir: Path) -> Path:
    """One column per fault: reuse ratio, failed segments and lookup p99 over time, with fault and heal marked."""
    bs = runs[0]["summary"]["block_size"]
    faulty = [r for r in runs if fault_of(r)]
    reference = [r for r in runs if not fault_of(r)]
    def key_of(r):
        return json.dumps(fault_of(r), sort_keys=True)

    def title_of(f):
        where = f.get("node") or (f"{f['from']} - {f['to']}" if f.get("from") else "")
        return f"{f['kind']} {where}".strip()

    kinds = []
    for r in faulty:
        if key_of(r) not in kinds:
            kinds.append(key_of(r))
    fig, axes = plt.subplots(3, max(1, len(kinds)), figsize=(3.4 * max(1, len(kinds)), 8.5), squeeze=False)

    def median_series(rs, idx):
        series = [dict((s, v[idx]) for s, v in per_second(r, bs).items()) for r in rs]
        seconds = sorted(set().union(*series)) if series else []
        med = {s: statistics.median([x[s] for x in series if x.get(s) is not None]) if any(x.get(s) is not None for x in series) else None for s in seconds}
        return smooth(med)

    ref_lines = {}
    for policy in sorted({r["summary"]["extra"]["policy"] for r in reference}):
        ref_lines[policy] = median_series([r for r in reference if r["summary"]["extra"]["policy"] == policy], 0)
    for col, key in enumerate(kinds):
        rs = [r for r in faulty if key_of(r) == key]
        f = json.loads(key)
        at, until = f["at_s"], f["until_s"]
        for row, (idx, label) in enumerate([(0, "reuse ratio (5 s mean)"), (1, "failed segments (fraction)"), (2, "lookup p99 (ms)")]):
            ax = axes[row][col]
            line = median_series(rs, idx)
            ax.plot([p[0] for p in line], [p[1] for p in line], color="tab:blue", label="with the fault")
            if row == 0:
                for policy, ref in ref_lines.items():
                    ax.plot([p[0] for p in ref], [p[1] for p in ref], linestyle=":", label=f"{policy}, no fault")
            ax.axvline(at, color="tab:red", linewidth=1)
            if until:
                ax.axvline(until, color="tab:green", linewidth=1)
            ax.set_ylabel(label, fontsize=8)
            ax.grid(alpha=0.3)
            if row == 0:
                ax.set_title(f"{title_of(f)} ({len(rs)} runs)", fontsize=8)
                ax.legend(fontsize=6)
            if row == 2:
                ax.set_xlabel("time (s); red: fault, green: heal")
    notes = common_notes(runs) + ["lines: median over seeds"]
    fig.suptitle(f"{experiment} ({'; '.join(notes)})", fontsize=9)
    return save(fig, experiment, "over_time", runs, excluded, notes, out_dir)


def goodput(run, slo_ns):
    """Requests in the summary's window (arrival in [start, end], as the
    summary counts them) with simulated TTFT within slo_ns: per second of
    window, and as a fraction of the window's requests."""
    s = run["summary"]
    start, end = s["window_start_ns"], s["window_end_ns"]
    n = ok = 0
    with gzip.open(run["dir"] / "requests.jsonl.gz", "rt") as f:
        for line in f:
            r = json.loads(line)
            if start <= r["arrive_ns"] <= end:
                n += 1
                ok += r["first_token_ns"] - r["arrive_ns"] <= slo_ns
    if n != s["requests"]:
        raise SystemExit(f"plot: {run['dir'].name}: {n} requests in the window, summary says {s['requests']}")
    return ok / ((end - start) / 1e9), ok / n if n else None


def plot_routing_quality(experiment: str, runs, excluded, out_dir: Path) -> Path:
    """Per policy and fleet size: reuse ratio, oracle gap, simulated TTFT p50/p99, goodput at the TTFT target."""
    slo = json.loads((Path(__file__).resolve().parent.parent / "bench/configs" / experiment / "slo.json").read_text())
    slo_ns = slo["ttft_slo_ms"] * 1e6
    sizes = sorted({r["summary"]["extra"]["labels"]["workers"] for r in runs})
    fig, axes = plt.subplots(len(sizes), 4, figsize=(18, 3.6 * len(sizes)), squeeze=False)
    for row, n in zip(axes, sizes):
        order, groups = by_policy([r for r in runs if r["summary"]["extra"]["labels"]["workers"] == n])
        panels = [("reuse ratio", lambda r: r["summary"]["reuse_ratio"]),
                  ("oracle gap", lambda r: r["summary"]["oracle_gap"]),
                  ("simulated TTFT (s), p50 dots / p99 crosses", None),
                  (f"fraction within the {slo['ttft_slo_ms']:.0f} ms TTFT target", lambda r: goodput(r, slo_ns)[1])]
        for ax, (title, value) in zip(row, panels):
            for x, pol in enumerate(order):
                rs = groups[pol]
                if value is None:
                    ax.scatter([x] * len(rs), [r["summary"]["ttft_ns"]["p50"] / 1e9 for r in rs], color="tab:blue", s=14)
                    ax.scatter([x] * len(rs), [r["summary"]["ttft_ns"]["p99"] / 1e9 for r in rs], color="tab:red", marker="x", s=18)
                    continue
                vals = [value(r) for r in rs if value(r) is not None]
                ax.bar(x, statistics.median(vals), color="lightgray")
                ax.scatter([x] * len(vals), vals, color="black", s=10, zorder=3)
            ax.set_xticks(range(len(order)), order, rotation=30, ha="right", fontsize=8)
            ax.set_title(f"{n} workers: {title}", fontsize=9)
            ax.grid(alpha=0.3, axis="y")
            if value is None:
                ax.set_yscale("log")
    notes = common_notes(runs) + ["bars: median over seeds", f"cost model {slo['cost_model']['provenance']}"]
    fig.suptitle(f"{experiment} ({'; '.join(notes)})", fontsize=9)
    return save(fig, experiment, "by_policy", runs, excluded, notes, out_dir)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("experiment")
    parser.add_argument("--results", default="results", help="directory holding <experiment>/<run-id>/")
    parser.add_argument("--cairn-sim", default="bin/cairn-sim", help="the cairn-sim binary used to validate runs")
    parser.add_argument("--include-dirty", action="store_true",
                        help="also plot runs built from a modified tree (the figure is marked not citable)")
    args = parser.parse_args()

    experiment_dir = Path(args.results) / args.experiment
    if not experiment_dir.is_dir():
        print(f"plot: no results for {args.experiment!r} under {args.results}", file=sys.stderr)
        return 1
    if not Path(args.cairn_sim).is_file():
        print(f"plot: {args.cairn_sim} not found; run `make build` first", file=sys.stderr)
        return 1
    # Staleness runs whose index never converged are results, not mistakes:
    # they are kept and drawn marked. Any other failed invariant excludes a run.
    keep = frozenset({"settled", "convergence"}) if args.experiment == "staleness" else frozenset()
    if args.experiment in ("segment-length-live", "hot-segments"):
        # Requests lost to an overloaded index fail worker-accounting; such
        # runs are results, checked run by run in plot_segment_length_live.
        keep = frozenset({"worker-accounting"})
    runs, excluded = load_runs(experiment_dir, args.include_dirty, args.cairn_sim, keep_failed=keep)
    for e in excluded:
        print(f"plot: excluded {e['run_id']}: {e['reason']}", file=sys.stderr)
    if not runs:
        print("plot: no usable runs", file=sys.stderr)
        return 1
    segment_lens = {r["summary"]["extra"].get("labels", {}).get("segment_len") for r in runs}
    if args.experiment == "staleness":
        png = plot_staleness(args.experiment, runs, excluded, experiment_dir / "figures")
    elif args.experiment in ("routing-quality", "routing-quality-sensitivity", "routing-quality-conversations"):
        png = plot_routing_quality(args.experiment, runs, excluded, experiment_dir / "figures")
    elif args.experiment == "hot-segments":
        png = plot_hot_segments(args.experiment, runs, excluded, experiment_dir / "figures")
    elif args.experiment == "segment-length-live":
        png = plot_segment_length_live(args.experiment, runs, excluded, experiment_dir / "figures")
    elif args.experiment == "fault-recovery":
        png = plot_fault_recovery(args.experiment, runs, excluded, experiment_dir / "figures")
    elif all("offered_per_s" in r["summary"] for r in runs):
        png = plot_index_scaling(args.experiment, runs, excluded, experiment_dir / "figures")
    elif len(segment_lens) > 1:
        png = plot_segment_length(args.experiment, runs, excluded, experiment_dir / "figures")
    else:
        png = plot_policy_comparison(args.experiment, runs, excluded, experiment_dir / "figures")
    print(f"wrote {png} and {png.with_suffix('.json').name} from {len(runs)} runs")
    return 0


if __name__ == "__main__":
    sys.exit(main())
