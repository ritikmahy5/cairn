"""Loading run directories for the analysis scripts.

A run is usable if it is complete, passes `cairn-sim check` (which recomputes
its summary from the raw records) and passed every invariant; a run built
from a modified source tree is usable only for debugging (include_dirty).
"""

import json
import subprocess
from pathlib import Path


def load_runs(experiment_dir: Path, include_dirty: bool, cairn_sim: str, keep_failed=frozenset()):
    """Loads usable runs. A run failing only invariants named in keep_failed is kept, marked as failed."""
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
        if failed and not set(failed) <= keep_failed:
            excluded.append({"run_id": d.name, "reason": "failed invariants: " + ", ".join(failed)})
            continue
        if manifest["git_dirty"] and not include_dirty:
            excluded.append({"run_id": d.name, "reason": "built from a modified source tree"})
            continue
        runs.append({"dir": d, "manifest": manifest, "summary": json.loads((d / "summary.json").read_text()),
                     "failed": failed})
    return runs, excluded
