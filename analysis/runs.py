"""Loading run directories for the analysis scripts.

A run is usable if it is complete, passes `cairn-sim check` (which recomputes
its summary from the raw records) and passed every invariant; a run built
from a modified source tree is usable only for debugging (include_dirty).

Runs can also be read from summaries alone (results/reference/, written by
analysis/export_reference.py): pass cairn_sim=None. Such a run has no raw
records to check, so its summary is trusted as written, and the few values
the tables compute from raw records (DERIVED) are read from the derived.json
the export computed from them.
"""

import json
import re
import statistics
import subprocess
from pathlib import Path


DERIVED = "derived.json"


def derived(run: dict, name: str):
    """The value the export computed as name for a run read from summaries
    alone, or None for a run with its raw records."""
    if "derived" not in run:
        return None
    if name not in run["derived"]:
        raise SystemExit(f"runs: {run['dir']} has no {name} in its {DERIVED}; export it again")
    return run["derived"][name]


def load_runs(experiment_dir: Path, include_dirty: bool, cairn_sim, keep_failed=frozenset()):
    """Loads usable runs. A run failing only invariants named in keep_failed is kept, marked as failed.
    With cairn_sim None, runs are read from summaries alone (see the module doc)."""
    runs, excluded = [], []
    for d in sorted(p for p in experiment_dir.iterdir() if p.is_dir() and p.name != "figures"):
        if not (d / "summary.json").exists():
            excluded.append({"run_id": d.name, "reason": "incomplete: no summary.json"})
            continue
        if cairn_sim is None:
            if not (d / DERIVED).exists():
                raise SystemExit(f"runs: {d} has no {DERIVED}; it was not written by analysis/export_reference.py")
            checked = json.loads((d / DERIVED).read_text())["check"]
            if checked != "ok":
                excluded.append({"run_id": d.name, "reason": "fails cairn-sim check: " + checked})
                continue
        else:
            check = subprocess.run([cairn_sim, "check", str(d)], capture_output=True, text=True)
            if check.returncode != 0:
                excluded.append({"run_id": d.name, "reason": "fails cairn-sim check: " + check.stderr.strip()})
                continue
        manifest = json.loads((d / "manifest.json").read_text())
        invariants = json.loads((d / "invariants.json").read_text())
        failed = [i["name"] for i in invariants if not i["passed"]]
        if failed and not set(failed) <= keep_failed:
            excluded.append({"run_id": d.name, "reason": "failed invariants: " + ", ".join(failed)})
            continue
        if manifest["git_dirty"] and not include_dirty:
            excluded.append({"run_id": d.name, "reason": "built from a modified source tree"})
            continue
        run = {"dir": d, "manifest": manifest, "summary": json.loads((d / "summary.json").read_text()),
               "failed": failed}
        if cairn_sim is None:
            run["derived"] = json.loads((d / DERIVED).read_text())
        runs.append(run)
    return runs, excluded


# How a load-generator run ended, by rules fixed before the index-scaling
# runs were made. The generator falling short of the configured rate means
# the run measured the generator, not the index, so that is checked first.
KEEPS_UP, FALLS_BEHIND, GENERATOR_BOUND = "keeps up", "falls behind", "generator-bound"


def load_state(summary: dict) -> str:
    """keeps up, falls behind (the index applied under 95% of what was
    offered, or ended the window with more than 5% of it still queued), or
    generator-bound (offered under 95% of the configured rate)."""
    offered, applied = summary["offered_per_s"], summary["applied_per_s"]
    if offered is None or applied is None:
        raise ValueError("load_state: the run has no measured rate")
    if offered < 0.95 * summary["extra"]["configured_per_s"]:
        return GENERATOR_BOUND
    window_s = (summary["window_end_ns"] - summary["window_start_ns"]) / 1e9
    if applied < 0.95 * offered or summary["backlog_end"] > 0.05 * offered * window_s:
        return FALLS_BEHIND
    return KEEPS_UP


def copy_load_state(summary: dict) -> str:
    """load_state for an index kept as full copies (one per router): every
    copy must apply every mutation, so each copy's applied rate is compared
    with the offered rate, where shards' rates add up to it."""
    offered = summary["offered_per_s"]
    copies = [r["applied_per_s"] for r in summary.get("replicas") or []]
    if offered is None or not copies or None in copies:
        raise ValueError("copy_load_state: the run has no measured rate for every copy")
    if offered < 0.95 * summary["extra"]["configured_per_s"]:
        return GENERATOR_BOUND
    window_s = (summary["window_end_ns"] - summary["window_start_ns"]) / 1e9
    if min(copies) < 0.95 * offered or summary["backlog_end"] > 0.05 * offered * window_s:
        return FALLS_BEHIND
    return KEEPS_UP


def batch_limits(run_dir: Path) -> tuple:
    """The agents' batch limits in a run, (most mutations, longest delay in
    ms), from the config.resolved.yaml cairn-sim writes into every run."""
    path = run_dir / "config.resolved.yaml"
    m = re.search(r"^index:\n(?:    .*\n)*?    batch:\n        max_mutations: (\d+)\n        max_delay_ms: (\d+)\n",
                  path.read_text(), re.M)
    if not m:
        raise ValueError(f"batch_limits: no index.batch.max_mutations and max_delay_ms in {path}")
    return int(m.group(1)), int(m.group(2))


# Rules for live segment-length runs, fixed before those runs were made.


def dispatch_shortfall(summary: dict):
    """Why a live request run did not offer its configured load, or None:
    the simulator issued fewer than 95% of the requests due in the
    measurement window. Requests that were issued but never routed or never
    finished are the system's doing, not the generator's: see
    unrouted_fraction."""
    d = summary["extra"].get("dispatch")
    if d is None:
        return "no dispatch record (run made before it existed)"
    if d["issued_in_window"] < 0.95 * d["due_in_window"]:
        return f"issued {d['issued_in_window']} of {d['due_in_window']} requests due in the window"
    return None


def unrouted_fraction(summary: dict) -> float:
    """Requests issued but never routed (the router call gave up) or still
    unfinished at the end, as a fraction of all requests issued."""
    extra = summary["extra"]
    lost = extra.get("route_errors", 0) + extra.get("unfinished", 0)
    issued = summary["all_requests"] + lost + extra.get("rejected", 0)
    return lost / issued if issued else 0.0


# A point whose runs lose more than this fraction of requests is overloaded:
# its lookup times cover only the requests that got through.
OVERLOADED = 0.01

_LOST_REQUESTS = re.compile(r"^\d+ requests (could not be routed|still in flight when the drain period ended)$")


def only_lost_requests(run_dir: Path) -> bool:
    """Whether every failed invariant of a run is worker-accounting failing
    only because requests were never routed or never finished."""
    for inv in json.loads((run_dir / "invariants.json").read_text()):
        if inv["passed"]:
            continue
        if inv["name"] != "worker-accounting":
            return False
        if not all(_LOST_REQUESTS.match(part.strip()) for part in inv["detail"].split(";")):
            return False
    return True


def lookup_load(run: dict) -> dict:
    """The run's lookups.json (how lookups spread over the replicas)."""
    return json.loads((run["dir"] / "lookups.json").read_text())


def median_or_none(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def worst_segment_len(runs) -> dict:
    """The segment length at which hot-segment mitigations are tested: among
    Mooncake runs at lookup parallelism 4, and among segment lengths that
    are not overloaded (median unrouted fraction at most OVERLOADED, whose
    p99 would cover only the requests that got through), the g with the
    largest median lookup p99 among those whose median replica lookup
    imbalance exceeds 1.5; if none exceeds 1.5, the g with the largest
    median imbalance. Returns the choice with the per-g medians it was
    made from."""
    by_g = {}
    for r in runs:
        labels = r["summary"]["extra"]["labels"]
        if labels["workload"] == "mooncake" and labels["parallelism"] == 4:
            by_g.setdefault(labels["segment_len"], []).append(r)
    if not by_g:
        raise ValueError("worst_segment_len: no Mooncake runs at parallelism 4")
    medians = {g: {"runs": len(rs),
                   "lookup_p99_ns": median_or_none([r["summary"]["lookup_ns"]["p99"] for r in rs]),
                   "imbalance": median_or_none([lookup_load(r)["imbalance"] for r in rs]),
                   "unrouted": median_or_none([unrouted_fraction(r["summary"]) for r in rs])}
               for g, rs in sorted(by_g.items())}
    for m in medians.values():
        m["overloaded"] = m["unrouted"] is not None and m["unrouted"] > OVERLOADED
    usable = {g: m for g, m in medians.items() if not m["overloaded"]}
    if not usable:
        raise ValueError("worst_segment_len: every segment length is overloaded")
    hot = [g for g, m in usable.items() if m["imbalance"] is not None and m["imbalance"] > 1.5]
    if hot:
        worst, rule = max(hot, key=lambda g: medians[g]["lookup_p99_ns"]), "largest p99 among imbalance > 1.5"
    else:
        worst, rule = max((g for g in usable if usable[g]["imbalance"] is not None),
                          key=lambda g: usable[g]["imbalance"]), "no g with imbalance > 1.5: largest imbalance"
    skipped = [g for g, m in medians.items() if m["overloaded"]]
    if skipped:
        rule += f"; overloaded, not considered: g = {skipped}"
    return {"segment_len": worst, "rule": rule, "per_segment_len": medians}


def hot_shards(runs) -> list:
    """Shards whose median share of lookups (over the runs, each normally
    a seed of one point) exceeds 1.5 times the mean shard's."""
    shares = {}
    for r in runs:
        per_shard = {}
        for rep in lookup_load(r)["replicas"]:
            if rep["shard"] is None or rep["lookups_per_s"] is None:
                raise ValueError(f"hot_shards: {r['manifest']['run_id']} lacks a per-shard lookup rate")
            per_shard[rep["shard"]] = per_shard.get(rep["shard"], 0.0) + rep["lookups_per_s"]
        total = sum(per_shard.values())
        for s, v in per_shard.items():
            shares.setdefault(s, []).append(v / total * len(per_shard))  # share relative to the mean shard
    return sorted(s for s, rel in shares.items() if statistics.median(rel) > 1.5)


def _scrape(path: Path):
    """(unix ns, {metric name: value}) of one scrape file; labels dropped."""
    lines = path.read_text().splitlines()
    at = int(lines[0].split()[4])
    values = {}
    for line in lines[1:]:
        if line and not line.startswith("#"):
            name = line.split("{")[0].split(" ")[0]
            values[name] = float(line.rsplit(" ", 1)[1])
    return at, values


def applied_per_s(run: dict) -> dict:
    """Mutations each replica applied per second over the measurement
    window, from its metrics scrapes (first and last scrape in the window),
    by node; a replica with fewer than two scrapes there is left out."""
    if (stored := derived(run, "applied_per_s")) is not None:
        return stored
    load = lookup_load(run)
    start, ws, we = load["start_unix_ns"], load["window_start_ns"], load["window_end_ns"]
    by_node = {}
    for f in sorted((run["dir"] / "metrics").glob("replica-*.prom")):
        node = f.name.rsplit(".", 2)[0]
        at, values = _scrape(f)
        if ws <= at - start <= we and "cairn_replica_mutations_applied_total" in values:
            by_node.setdefault(node, []).append((at, values["cairn_replica_mutations_applied_total"]))
    rates = {}
    for node, points in by_node.items():
        points.sort()
        if len(points) >= 2 and points[-1][0] > points[0][0] and points[-1][1] >= points[0][1]:
            rates[node] = (points[-1][1] - points[0][1]) / ((points[-1][0] - points[0][0]) / 1e9)
    return rates


def bootstrap_ci(values, stat=statistics.median, resamples=10000, seed=1):
    """Percentile bootstrap 95% interval of stat over values, or None for
    fewer than five values, where resampling says little more than the
    range does."""
    if len(values) < 5:
        return None
    import random
    rng = random.Random(seed)
    stats = sorted(stat([rng.choice(values) for _ in values]) for _ in range(resamples))
    return stats[int(0.025 * resamples)], stats[int(0.975 * resamples) - 1]


# A point where more than this share of requests had a segment lookup time
# out is timeout-bound: a timed-out segment counts as unmatched and ends
# the request's walk, so its lookup times measure when walks were cut short,
# not what lookups cost.
TIMEOUT_BOUND = 0.10


def timeout_share(run: dict) -> float:
    """Share of the measurement window's requests with at least one segment
    whose lookup timed out, from the request records."""
    if (stored := derived(run, "timeout_share")) is not None:
        return stored
    import gzip
    s = run["summary"]
    ws, we = s["window_start_ns"], s["window_end_ns"]
    n = cut = 0
    with gzip.open(run["dir"] / "requests.jsonl.gz", "rt") as f:
        for line in f:
            r = json.loads(line)
            if ws <= r["arrive_ns"] <= we:
                n += 1
                cut += r["segments_failed"] > 0
    return cut / n if n else 0.0


def wait_split(run: dict) -> dict:
    """The measurement window's mean wait from arrival to the start of
    prefill, split at the routing decision: routing_ns (decision less
    arrival, which includes the index lookups) and queueing_ns (start of
    prefill less decision, the wait at the chosen worker), from the request
    records. The two add up to the summary's queue_ns mean, which is
    checked."""
    if (stored := derived(run, "wait_split")) is not None:
        return stored
    if "wait_split" in run:
        return run["wait_split"]
    import gzip
    s = run["summary"]
    ws, we = s["window_start_ns"], s["window_end_ns"]
    n = routing = queueing = 0
    with gzip.open(run["dir"] / "requests.jsonl.gz", "rt") as f:
        for line in f:
            r = json.loads(line)
            if ws <= r["arrive_ns"] <= we:
                n += 1
                routing += r["decide_ns"] - r["arrive_ns"]
                queueing += r["start_ns"] - r["decide_ns"]
    q = s["queue_ns"]
    if n != q["n"] or n == 0 or abs((routing + queueing) / n - q["mean"]) > 1e-9 * max(1.0, abs(q["mean"])):
        raise SystemExit(f"runs: {run['dir']}: the request records ({n} in the window) do not add up to the "
                         f"summary's queue_ns (n {q['n']}, mean {q['mean']})")
    run["wait_split"] = {"routing_ns": routing / n, "queueing_ns": queueing / n}
    return run["wait_split"]
