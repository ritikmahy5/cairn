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
import json
import statistics
import subprocess
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402  (the backend must be chosen first)

POLICY_ORDER = ["random", "least_loaded", "approximate", "full_replica", "cells", "cairn", "oracle"]


def load_runs(experiment_dir: Path, include_dirty: bool, cairn_sim: str):
    runs, excluded = [], []
    for d in sorted(p for p in experiment_dir.iterdir() if p.is_dir() and p.name != "figures"):
        if not (d / "summary.json").exists():
            excluded.append({"run_id": d.name, "reason": "incomplete: no summary.json"})
            continue
        check = subprocess.run([cairn_sim, "check", str(d)], capture_output=True, text=True)
        if check.returncode != 0:
            excluded.append({"run_id": d.name, "reason": "fails cairn-sim check: " + check.stderr.strip()})
            continue
        manifest = json.loads((d / "manifest.json").read_text())
        invariants = json.loads((d / "invariants.json").read_text())
        failed = [i["name"] for i in invariants if not i["passed"]]
        if failed:
            excluded.append({"run_id": d.name, "reason": "failed invariants: " + ", ".join(failed)})
            continue
        if manifest["git_dirty"] and not include_dirty:
            excluded.append({"run_id": d.name, "reason": "built from a modified source tree"})
            continue
        runs.append({"dir": d, "manifest": manifest, "summary": json.loads((d / "summary.json").read_text())})
    return runs, excluded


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


def plot_index_scaling(experiment: str, runs, excluded, out_dir: Path) -> Path:
    """Load-generator runs: ingest rate, per-replica load and memory against shards."""
    by_s = {}
    for r in runs:
        by_s.setdefault(r["summary"]["extra"]["labels"]["shards"], []).append(r)
    ss = sorted(by_s)
    dirty = any(r["manifest"]["git_dirty"] for r in runs)
    fig, axes = plt.subplots(1, 4, figsize=(17, 4))

    ax = axes[0]
    for key, label, color in [("offered_per_s", "offered", "tab:gray"), ("applied_per_s", "applied by the replicas", "tab:blue")]:
        vals = [[r["summary"][key] / 1e3 for r in by_s[s]] for s in ss]
        for s, vs in zip(ss, vals):
            ax.scatter([s] * len(vs), vs, color=color, s=16, zorder=3)
        ax.plot(ss, [statistics.median(vs) for vs in vals], color=color, label=label)
    configured = {r["summary"]["extra"]["configured_per_s"] for r in runs}
    for c in configured:
        ax.axhline(c / 1e3, color="tab:gray", linestyle=":", linewidth=1)
    ax.set_ylabel("mutations per second (thousands)")
    top = max(max(r["summary"]["offered_per_s"], r["summary"]["applied_per_s"]) for r in runs)
    ax.set_ylim(0, 1.15 * max(top, *configured) / 1e3)
    ax.legend(fontsize=8)

    def per_replica(ax, key, scale, ylabel):
        for s in ss:
            vs = [rep[key] / scale for r in by_s[s] for rep in r["summary"]["replicas"] if rep[key] is not None]
            ax.scatter([s] * len(vs), vs, color="tab:blue", s=16, zorder=3)
        ax.plot(ss, [statistics.median([rep[key] / scale for r in by_s[s] for rep in r["summary"]["replicas"]]) for s in ss],
                color="tab:blue")
        ax.set_ylabel(ylabel)
        ax.set_ylim(bottom=0)

    per_replica(axes[1], "applied_per_s", 1e3, "applied per replica (thousands/s)")
    per_replica(axes[2], "max_rss_bytes", 1e6, "peak resident memory per replica (MB)")
    per_replica(axes[3], "entries_end", 1e6, "entries per replica at the end (millions)")
    for ax in axes:
        ax.set_xscale("log", base=2)
        ax.set_xticks(ss, [str(s) for s in ss])
        ax.set_xlabel("shards (one replica each)")
        ax.grid(alpha=0.3)

    labels = runs[0]["summary"]["extra"]["labels"]
    host = runs[0]["manifest"]["host"]
    seeds = sorted({r["manifest"]["seed"] for r in runs})
    notes = [f"{len(runs)} runs", f"seed{'s' if len(seeds) > 1 else ''} {', '.join(map(str, seeds))}",
             f"{labels['workers']} agents fed synthetic cache events",
             f"live: every process on one machine ({host['cores']} cores, {host['memory_gb']:.0f} GB)",
             "points: replicas or runs; line: median; dotted: configured rate"]
    if dirty:
        notes.append("INCLUDES DIRTY RUNS - NOT CITABLE")
    fig.suptitle(f"{experiment} ({'; '.join(notes)})", fontsize=10)
    fig.tight_layout()
    out_dir.mkdir(parents=True, exist_ok=True)
    png = out_dir / f"{experiment}_by_shards.png"
    fig.savefig(png, dpi=150)
    plt.close(fig)
    sidecar = {"figure": png.name, "script": "analysis/plot.py", "experiment": experiment,
               "runs": [r["manifest"]["run_id"] for r in runs], "excluded": excluded, "labels": notes}
    png.with_suffix(".json").write_text(json.dumps(sidecar, indent=2) + "\n")
    return png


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
    runs, excluded = load_runs(experiment_dir, args.include_dirty, args.cairn_sim)
    for e in excluded:
        print(f"plot: excluded {e['run_id']}: {e['reason']}", file=sys.stderr)
    if not runs:
        print("plot: no usable runs", file=sys.stderr)
        return 1
    segment_lens = {r["summary"]["extra"].get("labels", {}).get("segment_len") for r in runs}
    if all("offered_per_s" in r["summary"] for r in runs):
        png = plot_index_scaling(args.experiment, runs, excluded, experiment_dir / "figures")
    elif len(segment_lens) > 1:
        png = plot_segment_length(args.experiment, runs, excluded, experiment_dir / "figures")
    else:
        png = plot_policy_comparison(args.experiment, runs, excluded, experiment_dir / "figures")
    print(f"wrote {png} and {png.with_suffix('.json').name} from {len(runs)} runs")
    return 0


if __name__ == "__main__":
    sys.exit(main())
