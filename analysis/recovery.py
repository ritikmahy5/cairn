#!/usr/bin/env python3
"""Recovery times of the fault-recovery runs.

    python analysis/recovery.py [--results DIR] [--cairn-sim BIN]

For each fault configuration, with R_f(t) and R_0(t) the medians over seeds
of each run's 5 s rolling reuse ratio (reused tokens over input tokens of
the requests decided in the last 5 s) for the faulty runs and for the
fault-free cairn runs:

  * whether reuse dropped measurably at all: R_f(u) < 0.95 R_0(u) for some
    u from the fault to 30 s after the heal (or after the fault, for a
    fault that does not heal);
  * recovery time: the first second t from the heal on (from the fault on,
    for a fault that does not heal) with R_f(u) >= 0.95 R_0(u) for every u
    in [t, t + 30 s]; "never" if there is none before the run's last 30 s;
  * whether R_f stayed at or above the least-loaded fault-free median from
    the fault on;
  * the estimator's resolution: the fraction of seconds from the fault on at
    which single fault-free cairn runs fall below 0.95 R_0 themselves.

Writes results/fault-recovery/figures/recovery.json, naming every run used.
"""

import argparse
import gzip
import json
import statistics
import sys
from pathlib import Path

from runs import load_runs

ROOT = Path(__file__).resolve().parent.parent
WINDOW, HOLD, BAND = 5, 30, 0.95


def rolling(run):
    """Second -> 5 s rolling reuse ratio of a run."""
    bs = run["summary"]["block_size"]
    sums = {}
    with gzip.open(run["dir"] / "requests.jsonl.gz", "rt") as f:
        for line in f:
            r = json.loads(line)
            s = sums.setdefault(r["decide_ns"] // 10**9, [0, 0])
            s[0] += r["true_blocks"] * bs
            s[1] += r["input_tokens"]
    out = {}
    for t in range(min(sums), max(sums) + 1):
        reused = sum(sums.get(u, (0, 0))[0] for u in range(t - WINDOW + 1, t + 1))
        total = sum(sums.get(u, (0, 0))[1] for u in range(t - WINDOW + 1, t + 1))
        out[t] = reused / total if total else None
    return out


def median_curve(curves):
    seconds = sorted(set().union(*curves))
    out = {}
    for t in seconds:
        vals = [c[t] for c in curves if c.get(t) is not None]
        out[t] = statistics.median(vals) if vals else None
    return out


def first_recovered(rf, r0, start, end):
    for t in range(start, end - HOLD + 1):
        if all(rf.get(u) is not None and r0.get(u) is not None and rf[u] >= BAND * r0[u] for u in range(t, t + HOLD + 1)):
            return t
    return None


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--results", default=str(ROOT / "results"))
    p.add_argument("--cairn-sim", default=str(ROOT / "bin" / "cairn-sim"))
    args = p.parse_args()
    exp = Path(args.results) / "fault-recovery"
    runs, excluded = load_runs(exp, False, args.cairn_sim)
    faults = lambda r: r["summary"]["extra"]["labels"].get("faults") or []
    policy = lambda r: r["summary"]["extra"]["policy"]
    ref = [r for r in runs if not faults(r) and policy(r) == "cairn"]
    base = [r for r in runs if not faults(r) and policy(r) == "least_loaded"]
    if not ref or not base:
        print("recovery: needs fault-free cairn and least-loaded runs", file=sys.stderr)
        return 1
    ref_curves = [rolling(r) for r in ref]
    r0, rb = median_curve(ref_curves), median_curve([rolling(r) for r in base])
    end = min(int(r["summary"]["window_end_ns"] // 10**9) for r in runs)
    groups = {}
    for r in runs:
        if faults(r):
            groups.setdefault(json.dumps(faults(r), sort_keys=True), []).append(r)
    rows = []
    for key, rs in sorted(groups.items()):
        f = json.loads(key)[0]
        at, until = int(f["at_s"]), int(f.get("until_s") or 0)
        start = until if until > at else at
        rf = median_curve([rolling(r) for r in rs])
        t = first_recovered(rf, r0, start, end)
        dropped = any(rf.get(u) is not None and r0.get(u) and rf[u] < BAND * r0[u] for u in range(at, min(end, start + HOLD) + 1))
        noise = [sum(1 for u in range(at, end + 1) if c.get(u) is not None and r0.get(u) and c[u] < BAND * r0[u]) / (end - at + 1)
                 for c in ref_curves]
        rows.append({"fault": f, "runs": [r["dir"].name for r in rs], "seeds": len(rs),
                     "dropped": dropped, "recovered_after_s": None if t is None else t - start,
                     "measured_from": "heal" if until > at else "fault",
                     "never_below_least_loaded": all(rf.get(u) is None or rb.get(u) is None or rf[u] >= rb[u] for u in range(at, end + 1)),
                     "min_reuse_from_fault": min(v for u, v in rf.items() if u >= at and v is not None),
                     "reference_seconds_outside_band": statistics.median(noise)})
    out = {"script": "analysis/recovery.py", "band": BAND, "hold_s": HOLD, "window_s": WINDOW,
           "reference_runs": [r["dir"].name for r in ref], "least_loaded_runs": [r["dir"].name for r in base],
           "excluded": excluded, "faults": rows}
    (exp / "figures").mkdir(parents=True, exist_ok=True)
    (exp / "figures" / "recovery.json").write_text(json.dumps(out, indent=2) + "\n")
    for row in rows:
        f = row["fault"]
        rec = "never" if row["recovered_after_s"] is None else f"{row['recovered_after_s']} s after the {row['measured_from']}"
        if not row["dropped"]:
            rec = "no measurable drop"
        where = f.get("node") or (f"{f['from']} -> {f['to']}" if f.get("from") else "")
        print(f"{f['kind'] + ' ' + where:36} {row['seeds']} seeds: {rec if not row['dropped'] else 'recovered ' + rec}; never below least-loaded: {row['never_below_least_loaded']}; "
              f"min reuse {row['min_reuse_from_fault']:.3f}; reference outside band {row['reference_seconds_outside_band']:.1%}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
