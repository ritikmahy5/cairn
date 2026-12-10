#!/usr/bin/env python3
"""Writes results/reference/: the small files of every run the results docs cite.

    python analysis/export_reference.py [--results DIR] [--out DIR] [--cairn-sim BIN]

For each run id cited in README.md, docs/results.md and the live
segment-length page, and for every run of the experiments whose tables
count the runs they set aside (COUNTED), the run's manifest, resolved
configuration, summary, invariants, time series, lookup counts and (for a
microbenchmark run) raw benchmark output are copied, and derived.json
records what the tables compute from raw records the set leaves out
(metrics scrapes, request records): mutations applied per replica, the
share of requests cut short by a lookup timeout, the mean wait before
prefill split into routing and queueing, the CPUs each index process
reported, and the run's `cairn-sim check` result, so a run the docs cite
although it fails the check is left out of the tables as before. The
fault-recovery curves the recovery rows read are copied too.
`render_results.py --results results/reference --from-summaries` then
builds the same tables from this set alone, trusting the summaries.

The copies are redacted as analysis/redact.py describes; derived.json, the
check result included, is computed from the original run directories, which
are never changed.
"""

import argparse
import json
import subprocess
import sys
from pathlib import Path

from redact import redact
from render_results import LIVE_DOC, ROOT, RUN_ID, index_cpus
from runs import DERIVED, applied_per_s, timeout_share, wait_split

KEEP = ["manifest.json", "config.resolved.yaml", "summary.json", "invariants.json", "timeseries.jsonl.gz",
        "lookups.json", "bench.txt"]
FIGURES = [Path("fault-recovery") / "figures" / "recovery.json"]
COUNTED = {"segment-length-live", "hot-segments", "hot-segments-rerun", "batched-lookups"}


def cited() -> set:
    return {i for f in (ROOT / "README.md", ROOT / "docs" / "results.md", LIVE_DOC) for i in RUN_ID.findall(f.read_text())}


def derive(d: Path, cairn_sim: str) -> dict:
    run = {"dir": d, "summary": json.loads((d / "summary.json").read_text())}
    check = subprocess.run([cairn_sim, "check", str(d)], capture_output=True, text=True)
    # The message names the run by its path here; keep only experiment/run.
    message = check.stderr.strip().replace(str(d), f"{d.parent.name}/{d.name}")
    out = {"check": "ok" if check.returncode == 0 else message}
    if check.returncode != 0:
        return out
    if (d / "metrics").is_dir() and (d / "lookups.json").exists():
        out["applied_per_s"] = applied_per_s(run)
    if (d / "requests.jsonl.gz").exists():
        out["timeout_share"] = timeout_share(run)
        out["wait_split"] = wait_split(run)
    if d.parent.name in ("index-scaling-hosts", "index-scaling-ec2"):
        out["index_cpus"] = index_cpus(run)
    return out


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--results", default=str(ROOT / "results"))
    p.add_argument("--out", default=str(ROOT / "results" / "reference"))
    p.add_argument("--cairn-sim", default=str(ROOT / "bin" / "cairn-sim"))
    args = p.parse_args()
    if not Path(args.cairn_sim).is_file():
        print(f"export_reference: {args.cairn_sim} not found; run `make build` first", file=sys.stderr)
        return 1
    results, out = Path(args.results), Path(args.out)
    ids = cited()
    dirs = {d.name: d for d in results.glob("*/*")
            if d.is_dir() and d.parent != out and d.name != "figures" and not d.parent.name.startswith("_")
            and (d.name in ids or d.parent.name in COUNTED)}
    missing = sorted(ids - set(dirs))
    if missing:
        print(f"export_reference: cited runs with no directory under {results}: {', '.join(missing)}", file=sys.stderr)
        return 1
    for name, d in sorted(dirs.items()):
        dst = out / d.parent.name / name
        dst.mkdir(parents=True, exist_ok=True)
        for f in KEEP:
            if (d / f).exists():
                (dst / f).write_bytes(redact(f, (d / f).read_bytes()))
        text = json.dumps(derive(d, args.cairn_sim), indent=1, sort_keys=True) + "\n"
        (dst / DERIVED).write_bytes(redact(DERIVED, text.encode()))
    for f in FIGURES:
        (out / f).parent.mkdir(parents=True, exist_ok=True)
        (out / f).write_bytes(redact(f.name, (results / f).read_bytes()))
    print(f"wrote {len(dirs)} runs to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
