#!/usr/bin/env python3
"""Fits the simulator's cost model to measurements from scripts/calibrate_vllm.py.

    python analysis/fit_cost_model.py results/cost-calibration/<run-id>

Prefill is modelled as a + b*n_new + c*n_new*n_ctx, where n_new is the
prompt's uncached tokens and n_ctx its length (as the simulator charges it),
fitted by least squares to the measured time to first token; t_decode is the
median gap between output tokens. The time to first token also includes the
server's request handling and one decode step, which the fit folds into a.

Writes fit.json next to the measurements: the coefficients in the units the
configuration uses, the goodness of fit, the relative error at every grid
point, and the cost_model block to paste into a configuration (with
provenance calibrated:<run-id>).
"""

import json
import statistics
import sys
from pathlib import Path

import numpy as np


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    run = Path(sys.argv[1])
    meta = json.loads((run / "meta.json").read_text())
    rows = [json.loads(line) for line in (run / "measurements.jsonl").read_text().splitlines() if line.strip()]
    usable = [r for r in rows if r["ttft_ms"] is not None and r["prompt_tokens"] and r["cached_tokens"] is not None]
    if len(usable) < 10:
        print(f"only {len(usable)} usable measurements of {len(rows)}; was the server started with "
              "--enable-prompt-tokens-details?", file=sys.stderr)
        return 1
    n_new = np.array([r["prompt_tokens"] - r["cached_tokens"] for r in usable], dtype=float)
    n_ctx = np.array([r["prompt_tokens"] for r in usable], dtype=float)
    ttft = np.array([r["ttft_ms"] for r in usable])
    x = np.column_stack([np.ones_like(n_new), n_new, n_new * n_ctx])
    coef, *_ = np.linalg.lstsq(x, ttft, rcond=None)
    pred = x @ coef
    ss_res = float(((ttft - pred) ** 2).sum())
    ss_tot = float(((ttft - ttft.mean()) ** 2).sum())
    itl = [g for r in usable for g in r["itl_ms"]]
    a_ms, b_ms, c_ms = (float(v) for v in coef)

    points = {}
    for r, p in zip(usable, pred):
        points.setdefault((r["cached_target"], r["new_target"]), []).append((r["ttft_ms"], float(p)))
    per_point = [{"cached": c, "new": n, "measured_ms_median": statistics.median(m for m, _ in v),
                  "predicted_ms": v[0][1], "relative_error": statistics.median(m for m, _ in v) / v[0][1] - 1}
                 for (c, n), v in sorted(points.items())]
    fit = {
        "run_id": run.name, "vllm_version": meta.get("vllm_version"), "model": meta.get("model"),
        "measurements": len(rows), "used": len(usable),
        "a_ms": a_ms, "b_us_per_tok": b_ms * 1e3, "c_ns_per_tok2": c_ms * 1e6,
        "t_decode_ms": statistics.median(itl) if itl else None,
        "r_squared": 1 - ss_res / ss_tot if ss_tot else None,
        "max_abs_relative_error": max(abs(p["relative_error"]) for p in per_point),
        "per_point": per_point,
        "negative_coefficients": [k for k, v in (("a", a_ms), ("b", b_ms), ("c", c_ms)) if v < 0],
    }
    fit["cost_model"] = {"kind": "linear_attn", "a_ms": round(max(a_ms, 0), 4),
                         "b_us_per_tok": round(max(b_ms * 1e3, 0), 4), "c_ns_per_tok2": round(max(c_ms * 1e6, 0), 6),
                         "t_decode_ms": round(fit["t_decode_ms"], 4) if itl else None,
                         "provenance": f"calibrated:{run.name}"}
    (run / "fit.json").write_text(json.dumps(fit, indent=2) + "\n")
    print(json.dumps({k: fit[k] for k in ("a_ms", "b_us_per_tok", "c_ns_per_tok2", "t_decode_ms", "r_squared",
                                          "max_abs_relative_error", "negative_coefficients")}, indent=2))
    if fit["negative_coefficients"]:
        print("warning: negative coefficients were clamped to 0 in cost_model; the linear-attention form fits "
              "these measurements poorly", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
