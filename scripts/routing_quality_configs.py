#!/usr/bin/env python3
"""Writes the routing-quality configurations from the trace and a cost model.

    scripts/routing_quality_configs.py --cost synthetic
    scripts/routing_quality_configs.py --cost results/cost-calibration/<run-id>/fit.json
    scripts/routing_quality_configs.py --cost <fit.json> --workers 8,16,32,64 \
        --experiment routing-quality-sensitivity

Every routing policy runs on the Mooncake trace (traces/mooncake/
mooncake_trace.jsonl, from scripts/fetch_traces.sh) at 256 and 1,024 workers
(or the fleet sizes given), three seeds each. Nothing here is tuned to a result; the load and the
latency target follow from the trace and the cost model:

  * capacity C(N) = N x max_concurrency / S, where S is the mean over the
    trace's requests of prefill(input, input) + decode(output): every request
    served with nothing cached, so reuse can only lower the load;
  * the trace is replayed at 70% of C(N): time_scale = trace rate / (0.7 C(N));
  * the warm-up is the first 20% of the replayed trace, and the run ends with
    it;
  * the time-to-first-token target is twice the prefill of the median prompt
    on an idle worker with nothing cached.

The configurations are written to bench/configs/<experiment>/, with these
numbers in their comments, and the target and cost model to slo.json beside
them for the analysis.
"""

import argparse
import json
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TRACE = "traces/mooncake/mooncake_trace.jsonl"
POLICIES = ["random", "least_loaded", "approximate", "full_replica", "cells", "cairn", "oracle"]
MAX_CONCURRENCY, CAPACITY_BLOCKS, LOAD = 16, 30000, 0.7
# The synthetic placeholder in internal/config (Default), for a pipeline check.
SYNTHETIC = {"a_ms": 5.0, "b_us_per_tok": 60.0, "c_ns_per_tok2": 0.5, "d_us_per_ctx_tok": 0.0, "t_decode_ms": 20.0,
             "provenance": "synthetic"}


def prefill_ms(c, new, ctx):
    return (c["a_ms"] + c["b_us_per_tok"] * 1e-3 * new + c["c_ns_per_tok2"] * 1e-6 * new * ctx
            + c.get("d_us_per_ctx_tok", 0.0) * 1e-3 * ctx)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--cost", required=True, help='"synthetic", or a fit.json from analysis/fit_cost_model.py')
    p.add_argument("--workers", default="256,1024", help="comma-separated fleet sizes")
    p.add_argument("--experiment", default="routing-quality")
    args = p.parse_args()
    cost = SYNTHETIC if args.cost == "synthetic" else json.loads(Path(args.cost).read_text())["cost_model"]

    rows = [json.loads(line) for line in (ROOT / TRACE).read_text().splitlines() if line.strip()]
    ts = [r["timestamp"] for r in rows]
    trace_s = (max(ts) - min(ts)) / 1000
    rate = len(rows) / trace_s
    service_s = statistics.mean(prefill_ms(cost, r["input_length"], r["input_length"]) + cost["t_decode_ms"] * r["output_length"]
                                for r in rows) / 1000
    median_in = statistics.median(r["input_length"] for r in rows)
    slo_ms = 2 * prefill_ms(cost, median_in, median_in)
    out_dir = ROOT / "bench" / "configs" / args.experiment
    out_dir.mkdir(parents=True, exist_ok=True)
    for n in (int(w) for w in args.workers.split(",")):
        capacity = n * MAX_CONCURRENCY / service_s
        scale = rate / (LOAD * capacity)
        duration = trace_s * scale
        text = f"""# Routing quality: every policy on the Mooncake trace, {n} workers.
# Written by scripts/routing_quality_configs.py --cost {args.cost}; do not edit.
#   trace: {len(rows)} requests over {trace_s:.0f} s ({rate:.3f}/s)
#   mean service time with nothing cached: {service_s:.3f} s; capacity {capacity:.1f} requests/s
#   replayed at {LOAD:.0%} of capacity: time_scale {scale:.6g}, {duration:.2f} s of virtual time
#   time-to-first-token target: 2 x prefill of the median prompt ({median_in:.0f} tokens) = {slo_ms:.1f} ms
# Cost model provenance: {cost['provenance']}. Times are virtual.
experiment: {args.experiment}
mode: des
seed: 1
duration_s: {duration:.4f}
warmup_s: {0.2 * duration:.4f}
fleet:
  workers: {n}
  capacity_blocks: {CAPACITY_BLOCKS}
  max_concurrency: {MAX_CONCURRENCY}
  cost_model: {{ kind: linear_attn, a_ms: {cost['a_ms']}, b_us_per_tok: {cost['b_us_per_tok']}, c_ns_per_tok2: {cost['c_ns_per_tok2']}, d_us_per_ctx_tok: {cost.get('d_us_per_ctx_tok', 0.0)}, t_decode_ms: {cost['t_decode_ms']}, provenance: "{cost['provenance']}" }}
namespace: {{ model_id: sim-8b, model_revision: v0, kv_layout: bf16, block_size: 16 }}
workload:
  kind: mooncake
  path: {TRACE}
  time_scale: {scale:.6g}
index:
  shards: 8
  replicas: 2
  segment_len: 16
router:
  replicas: 4
network:
  latency: {{ dist: lognormal, median_us: 200, p99_us: 2000 }}
sweep:
  router.policy: [{", ".join(POLICIES)}]
  seed: [1, 2, 3]
"""
        path = out_dir / f"n{n}.yaml"
        path.write_text(text)
        print(f"wrote {path.relative_to(ROOT)}: time_scale {scale:.6g}, {duration:.1f} s, target {slo_ms:.1f} ms")
    (out_dir / "slo.json").write_text(json.dumps({"ttft_slo_ms": slo_ms, "cost_model": cost, "load": LOAD,
                                                  "median_input_tokens": median_in}, indent=2) + "\n")


if __name__ == "__main__":
    main()
