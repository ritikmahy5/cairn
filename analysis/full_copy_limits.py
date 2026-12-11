#!/usr/bin/env python3
"""Estimates where one full copy of the index per router stops being enough.

    python analysis/full_copy_limits.py --runs results/index-scaling-ec2 \\
        [--runs DIR ...] [--engine-replay DIR] [--router-gib 128,512] \\
        [--blocks 30000,250000] [--cpus 4,16,64] [--rates 2500] [--cairn-sim BIN]

A full copy of the index in every router must hold every worker's cached
blocks and apply every update in the fleet: adding routers adds copies, not
capacity. A sharded index splits both. This script reads live ingest runs
(each --runs directory holds one experiment's runs; only runs that pass
`cairn-sim check` and every invariant are read, see analysis/runs.py) and
prints three things.

Per run: the CPUs the index processes used over the measurement window, the
mutations in each batch they applied, the share of the batches they received
that were resends of a batch already applied, and the CPU time per million
mutations applied. Full copies are recognised by the policy full_replica.

What one copy costs, measured:
  * memory: the larger copy's peak resident memory per cached block, in runs
    where every worker's cache was full by the start of the measurement
    window (the load generator stores blocks_per_worker blocks at
    rate_per_worker a second before it evicts any). Deletes leave tombstones
    for a while and the Go heap grows ahead of what it holds, so this grows
    with the update rate; the estimates below use the largest;
  * ingest: the slowest copy's applied rate per CPU it could use, in runs
    where the copies fell behind (by the rules in analysis/runs.py), which
    is the rate a copy cannot exceed on those CPUs.

Where a copy stops, estimated (a model, not a measurement):
  * memory: the number of workers at which a copy's memory reaches a
    router's whole memory, for each --router-gib and --blocks (cached blocks
    per worker), from the largest measured memory per cached block; a router
    needs memory for more than its copy, so these are upper bounds;
  * ingest: the number of workers at which the fleet's updates reach what a
    copy can apply on --cpus CPUs, from the median measured rate per CPU,
    for each per-worker update rate in --rates and the engine's estimated
    rate. Scaling linearly with CPUs is an assumption beyond the CPUs the
    runs had.

--engine-replay reads a replay of the trace through real vLLM engines (a
directory written by `cairnctl replay`, with requests.jsonl and meta.json)
and estimates one engine's index updates per second: the blocks it filled
(the prompt tokens it computed plus the tokens it generated, over the block
size) per second of the replay, times two, since an engine whose cache is
full evicts a block for every block it fills. That is an estimate from the
engine's token counts, not a count of its events.
"""

import argparse
import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from runs import FALLS_BEHIND, copy_load_state, load_runs  # noqa: E402

COUNTERS = ("process_cpu_seconds_total", "cairn_replica_batches_total",
            "cairn_replica_duplicate_batches_total", "cairn_replica_mutations_applied_total")
GIB = 1 << 30


def config_number(run_dir: Path, key: str) -> float:
    """The first `key: <number>` in the run's resolved configuration."""
    text = (run_dir / "config.resolved.yaml").read_text()
    m = re.search(rf"^\s+{key}: ([0-9.]+)$", text, re.M)
    if not m:
        raise SystemExit(f"full_copy_limits: no {key} in {run_dir / 'config.resolved.yaml'}")
    return float(m.group(1))


def scrape(path: Path):
    """(unix ns, {counter: value}) of one metrics scrape, for COUNTERS only."""
    lines = path.read_text().splitlines()
    at = int(lines[0].split()[4])
    values = {}
    for line in lines[1:]:
        if line and not line.startswith("#"):
            name = line.split("{")[0].split(" ")[0]
            if name in COUNTERS:
                values[name] = float(line.rsplit(" ", 1)[1])
    return at, values


def window_rates(run: dict) -> dict:
    """Each counter's rate per second over the measurement window, summed
    over every index process (first and last scrape of each process in the
    window), with the number of processes counted."""
    s = run["summary"]
    start, ws, we = s["start_unix_ns"], s["window_start_ns"], s["window_end_ns"]
    by_node = {}
    for f in (run["dir"] / "metrics").glob("*.prom"):
        at, values = scrape(f)
        if ws <= at - start <= we and all(c in values for c in COUNTERS):
            by_node.setdefault(f.name.rsplit(".", 2)[0], []).append((at, values))
    rates = dict.fromkeys(COUNTERS, 0.0)
    processes = 0
    for points in by_node.values():
        points.sort(key=lambda p: p[0])
        (t0, v0), (t1, v1) = points[0], points[-1]
        if t1 <= t0:
            continue
        processes += 1
        for c in COUNTERS:
            rates[c] += (v1[c] - v0[c]) / ((t1 - t0) / 1e9)
    if not processes:
        raise SystemExit(f"full_copy_limits: {run['dir']} has no two scrapes of one process in its window")
    rates["processes"] = processes
    return rates


def engine_updates_per_s(replay: Path):
    """(updates per second per engine, engines, seconds, blocks filled) of a
    cairnctl replay, estimated as described in the module doc."""
    meta = json.loads((replay / "meta.json").read_text())
    rows = [json.loads(line) for line in (replay / "requests.jsonl").read_text().splitlines() if line.strip()]
    start = min(r["sent_ms"] for r in rows)
    end = max(r["sent_ms"] + r["e2e_ms"] for r in rows)
    filled = sum(r["engine_prompt_tokens"] - r["cached_tokens"] + r["completion_tokens"] for r in rows) / meta["block_size"]
    engines = len(meta["engines"])
    seconds = (end - start) / 1000
    return 2 * filled / seconds / engines, engines, seconds, filled


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--runs", type=Path, action="append", required=True, help="an experiment's directory of live ingest runs")
    p.add_argument("--engine-replay", type=Path, help="a cairnctl replay directory of real vLLM engines")
    p.add_argument("--router-gib", default="128,512", help="router memory sizes, GiB")
    p.add_argument("--blocks", default="30000,250000", help="cached blocks per worker")
    p.add_argument("--cpus", default="4,16,64", help="CPUs a copy could use")
    p.add_argument("--rates", default="2500", help="index updates per second per worker")
    p.add_argument("--cairn-sim", default=str(Path(__file__).resolve().parent.parent / "bin" / "cairn-sim"))
    a = p.parse_args()

    runs = []
    for d in a.runs:
        usable, excluded = load_runs(d, False, a.cairn_sim)
        runs += usable
        for e in excluded:
            print(f"left out {e['run_id']}: {e['reason']}")
    if not runs:
        raise SystemExit("full_copy_limits: no usable runs")

    print("\nPer run, over the measurement window (CPU and batches summed over the index processes):")
    memory, limits = [], []
    for run in sorted(runs, key=lambda r: r["manifest"]["run_id"]):
        s, labels = run["summary"], run["summary"]["extra"]["labels"]
        copies = labels["policy"] == "full_replica"
        r = window_rates(run)
        applied, batches, dup = (r["cairn_replica_mutations_applied_total"], r["cairn_replica_batches_total"],
                                 r["cairn_replica_duplicate_batches_total"])
        design = f"{r['processes']} full copies" if copies else f"{labels['shards']} shards"
        print(f"  {run['manifest']['run_id']}  {design:>13} on {len(s['extra'].get('index_hosts') or [])} index "
              f"host(s), each process allowed {labels['parallelism']} CPUs: offered {s['offered_per_s']:,.0f}/s, "
              f"CPUs used {r['process_cpu_seconds_total']:.2f}, mutations per applied batch "
              f"{applied / (batches - dup):.1f}, resent {dup / batches:.1%} of batches, "
              f"{r['process_cpu_seconds_total'] / applied * 1e6:.2f} CPU-s per million applied")
        if not copies:
            continue
        workers = config_number(run["dir"], "workers")
        blocks = config_number(run["dir"], "blocks_per_worker")
        if config_number(run["dir"], "rate_per_worker") * s["window_start_ns"] / 1e9 >= blocks:
            larger = max(c["max_rss_bytes"] for c in s["replicas"])
            memory.append((larger / (workers * blocks), run["manifest"]["run_id"]))
        if copy_load_state(s) == FALLS_BEHIND:
            slowest = min(c["applied_per_s"] for c in s["replicas"])
            limits.append((slowest / labels["parallelism"], run["manifest"]["run_id"], labels["parallelism"]))

    print("\nWhat one full copy costs, measured:")
    if memory:
        for b, rid in sorted(memory):
            print(f"  memory: {b:.0f} bytes of peak resident memory per cached block ({rid})")
    else:
        print("  memory: no run whose copies ended with every worker's cache full")
    if limits:
        for lim, rid, cpus in sorted(limits):
            print(f"  ingest: {lim:,.0f} mutations/s per CPU, {cpus} CPUs ({rid})")
    else:
        print("  ingest: no run in which the copies fell behind")

    rates = [float(x) for x in a.rates.split(",")]
    labels_for = [f"{x:,.0f} per worker" for x in rates]
    if a.engine_replay:
        u, engines, seconds, filled = engine_updates_per_s(a.engine_replay)
        print(f"\nEngine (estimate): {filled:,.0f} blocks filled by {engines} engine(s) in {seconds:.0f} s of "
              f"{a.engine_replay}: about {u:,.0f} index updates/s per engine once its cache is full")
        rates.append(u)
        labels_for.append(f"{u:,.0f} per worker (the engine above)")

    print("\nWhere one full copy per router stops (a model extrapolated from the measurements above):")
    if memory:
        per_block, rid = max(memory)
        for gib in (float(x) for x in a.router_gib.split(",")):
            for blocks in (int(x) for x in a.blocks.split(",")):
                n = gib * GIB / (blocks * per_block)
                print(f"  memory: a {gib:,.0f} GiB router fills at about {n:,.0f} workers caching {blocks:,} blocks "
                      f"each ({per_block:.0f} bytes per block, {rid}; an upper bound)")
    if limits:
        per_cpu = statistics.median(lim for lim, _, _ in limits)
        for cpus in (int(x) for x in a.cpus.split(",")):
            for rate, label in zip(rates, labels_for):
                print(f"  ingest: {cpus} CPUs apply about {per_cpu * cpus:,.0f} mutations/s, reached at about "
                      f"{per_cpu * cpus / rate:,.0f} workers at {label} (median of {len(limits)} run(s)"
                      f"{'; linear in CPUs assumed' if cpus not in {c for _, _, c in limits} else ''})")


if __name__ == "__main__":
    main()
