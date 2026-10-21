#!/usr/bin/env python3
"""Fits the simulator's cost model to measurements from scripts/calibrate_vllm.py.

    python analysis/fit_cost_model.py results/cost-calibration/<run-id>

Prefill time is fitted by least squares to the measured time to first token,
with n_new the prompt's uncached tokens and n_ctx its length (as the
simulator charges it), in two forms:

  linear_attn      a + b*n_new + c*n_new*n_ctx
  linear_attn_ctx  a + b*n_new + c*n_new*n_ctx + d*n_ctx

A form is accepted if it explains the measurements (R^2 >= 0.95) and is
within 20% of the median measurement at every grid point; the first form
accepted, in the order above, is adopted. t_decode is the median gap
between output tokens. The time to first token also includes the server's
request handling and one decode step, which the fit folds into a and d.

Writes fit.json next to the measurements: both fits, their errors at every
grid point, which was adopted, and the cost_model block to paste into a
configuration (with provenance calibrated:<run-id>); no block if neither
form is accepted, in which case the script exits non-zero.
"""

import json
import statistics
import sys
from pathlib import Path

import numpy as np

MIN_R2, MAX_ERROR = 0.95, 0.20


def fit(rows, with_context: bool):
    n_new = np.array([r["prompt_tokens"] - r["cached_tokens"] for r in rows], dtype=float)
    n_ctx = np.array([r["prompt_tokens"] for r in rows], dtype=float)
    ttft = np.array([r["ttft_ms"] for r in rows])
    cols = [np.ones_like(n_new), n_new, n_new * n_ctx] + ([n_ctx] if with_context else [])
    x = np.column_stack(cols)
    coef, *_ = np.linalg.lstsq(x, ttft, rcond=None)
    pred = x @ coef
    ss_res, ss_tot = float(((ttft - pred) ** 2).sum()), float(((ttft - ttft.mean()) ** 2).sum())
    points = {}
    for r, p in zip(rows, pred):
        points.setdefault((r["cached_target"], r["new_target"]), []).append((r["ttft_ms"], float(p)))
    per_point = [{"cached": c, "new": n, "measured_ms_median": statistics.median(m for m, _ in v), "predicted_ms": v[0][1],
                  "relative_error": statistics.median(m for m, _ in v) / v[0][1] - 1} for (c, n), v in sorted(points.items())]
    names = ["a_ms", "b_ms_per_tok", "c_ms_per_tok2"] + (["d_ms_per_ctx_tok"] if with_context else [])
    out = {"coefficients": dict(zip(names, (float(v) for v in coef))), "r_squared": 1 - ss_res / ss_tot if ss_tot else None,
           "max_abs_relative_error": max(abs(p["relative_error"]) for p in per_point), "per_point": per_point}
    out["negative_coefficients"] = [k for k, v in out["coefficients"].items() if v < 0]
    out["accepted"] = (out["r_squared"] is not None and out["r_squared"] >= MIN_R2
                       and out["max_abs_relative_error"] <= MAX_ERROR and not out["negative_coefficients"])
    return out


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
    itl = [g for r in usable for g in r["itl_ms"]]
    fits = {"linear_attn": fit(usable, False), "linear_attn_ctx": fit(usable, True)}
    adopted = next((name for name, f in fits.items() if f["accepted"]), None)
    result = {"run_id": run.name, "vllm_version": meta.get("vllm_version"), "model": meta.get("model"),
              "measurements": len(rows), "used": len(usable), "acceptance": {"min_r_squared": MIN_R2, "max_relative_error": MAX_ERROR},
              "t_decode_ms": statistics.median(itl) if itl else None, "fits": fits, "adopted": adopted}
    if adopted:
        k = fits[adopted]["coefficients"]
        result["cost_model"] = {"kind": "linear_attn", "a_ms": round(k["a_ms"], 4), "b_us_per_tok": round(k["b_ms_per_tok"] * 1e3, 4),
                                "c_ns_per_tok2": round(k["c_ms_per_tok2"] * 1e6, 6),
                                "d_us_per_ctx_tok": round(k.get("d_ms_per_ctx_tok", 0.0) * 1e3, 6),
                                "t_decode_ms": round(result["t_decode_ms"], 4), "provenance": f"calibrated:{run.name}"}
    (run / "fit.json").write_text(json.dumps(result, indent=2) + "\n")
    for name, f in fits.items():
        print(f"{name:16} R^2 {f['r_squared']:.4f}, max error {f['max_abs_relative_error']:.1%}, "
              f"negative {f['negative_coefficients'] or 'none'}: {'accepted' if f['accepted'] else 'rejected'}")
    if not adopted:
        print("no form is accepted; fit.json has no cost_model", file=sys.stderr)
        return 1
    print("adopted", adopted, json.dumps(result["cost_model"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
