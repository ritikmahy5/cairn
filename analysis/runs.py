"""Loading run directories for the analysis scripts.

A run is usable if it is complete, passes `cairn-sim check` (which recomputes
its summary from the raw records) and passed every invariant; a run built
from a modified source tree is usable only for debugging (include_dirty).
"""

import json
import re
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


def batch_limits(run_dir: Path) -> tuple:
    """The agents' batch limits in a run, (most mutations, longest delay in
    ms), from the config.resolved.yaml cairn-sim writes into every run."""
    path = run_dir / "config.resolved.yaml"
    m = re.search(r"^index:\n(?:    .*\n)*?    batch:\n        max_mutations: (\d+)\n        max_delay_ms: (\d+)\n",
                  path.read_text(), re.M)
    if not m:
        raise ValueError(f"batch_limits: no index.batch.max_mutations and max_delay_ms in {path}")
    return int(m.group(1)), int(m.group(2))
