#!/usr/bin/env python3
"""Writes the routing-quality configurations from the trace and a cost model.

    scripts/routing_quality_configs.py --cost synthetic
    scripts/routing_quality_configs.py --cost results/cost-calibration/<run-id>/fit.json
    scripts/routing_quality_configs.py --cost <fit.json> --workers 8,16,32,64 \
        --experiment routing-quality-sensitivity
    scripts/routing_quality_configs.py --cost <fit.json> --workload conversations \
        --workers 16,64,256 --experiment routing-quality-conversations
    scripts/routing_quality_configs.py --cost <fit.json> --workers 16 \
        --experiment routing-quality-cache-size --policies random,cairn,oracle \
        --capacities 30000,300000,6000000 --queue-weights 1,0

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

--trace replays another trace of the same format (the conversation trace
of the Mooncake release, say). --policies, --capacities (blocks of cache per
worker) and --queue-weights (the routing score's weight on a worker's queued
tokens) and --epsilons (the score's load cap: a worker more than 1 + epsilon
times the mean load is not chosen) choose what the configurations sweep;
left out, every policy at 30,000 blocks with the default weight and cap. --suffix is added to the file names,
so differently swept configurations of one fleet size can sit side by side.

With --workload conversations the generated conversations workload (many
long conversations over private contexts) replaces the trace, with the same
rules: the start rate is chosen so the offered load with nothing cached is
within half a percent of 70% of C(N), as measured by `cairn-sim workload` on
the configuration itself (rescaling the rate until it is), and the target
uses the median prompt it reports. Its
warm-up and length are fixed (CONVERSATION_WARMUP_S, CONVERSATION_DURATION_S)
because conversations, unlike the trace, have no natural end.

The configurations are written to bench/configs/<experiment>/, with these
numbers in their comments, and the target and cost model to slo.json beside
them for the analysis.
"""

import argparse
import json
import statistics
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TRACE = "traces/mooncake/mooncake_trace.jsonl"
POLICIES = ["random", "least_loaded", "approximate", "full_replica", "cells", "cairn", "oracle"]
MAX_CONCURRENCY, CAPACITY_BLOCKS, LOAD = 16, 30000, 0.7
# The synthetic placeholder in internal/config (Default), for a pipeline check.
SYNTHETIC = {"a_ms": 5.0, "b_us_per_tok": 60.0, "c_ns_per_tok2": 0.5, "d_us_per_ctx_tok": 0.0, "t_decode_ms": 20.0,
             "provenance": "synthetic"}


# The conversations workload, written out in full so later changes to the
# defaults in internal/config cannot change the experiment.
CONVERSATIONS = {"system_prompts": "{ count: 4, zipf_s: 1.0, tokens: 256 }", "context_tokens_min": 2048,
                 "context_tokens_max": 8192, "mean_turns": 8, "user_tokens_min": 32, "user_tokens_max": 256,
                 "output_tokens_min": 64, "output_tokens_max": 512, "think_time_s": 5, "max_context_tokens": 16384}
CONVERSATION_WARMUP_S, CONVERSATION_DURATION_S = 120, 360


def prefill_ms(c, new, ctx):
    return (c["a_ms"] + c["b_us_per_tok"] * 1e-3 * new + c["c_ns_per_tok2"] * 1e-6 * new * ctx
            + c.get("d_us_per_ctx_tok", 0.0) * 1e-3 * ctx)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--cost", required=True, help='"synthetic", or a fit.json from analysis/fit_cost_model.py')
    p.add_argument("--workers", default="256,1024", help="comma-separated fleet sizes")
    p.add_argument("--experiment", default="routing-quality")
    p.add_argument("--workload", choices=["mooncake", "conversations"], default="mooncake")
    p.add_argument("--cairn-sim", default=str(ROOT / "bin" / "cairn-sim"), help="measures the conversations workload")
    p.add_argument("--trace", default=TRACE, help="a Mooncake-format trace, relative to the repository")
    p.add_argument("--policies", default=",".join(POLICIES), help="comma-separated routing policies")
    p.add_argument("--capacities", default=str(CAPACITY_BLOCKS), help="comma-separated cache sizes per worker, in blocks")
    p.add_argument("--queue-weights", default="", help="comma-separated routing-score weights on queued tokens")
    p.add_argument("--epsilons", default="", help="comma-separated routing-score load caps (epsilon)")
    p.add_argument("--suffix", default="", help="added to each file name, before .yaml")
    args = p.parse_args()
    if args.workload == "conversations" and (args.trace != TRACE or args.policies != ",".join(POLICIES)
                                             or args.capacities != str(CAPACITY_BLOCKS) or args.queue_weights
                                             or args.epsilons or args.suffix):
        p.error("--trace, --policies, --capacities, --queue-weights, --epsilons and --suffix apply to the Mooncake "
                "workload only")
    cost = SYNTHETIC if args.cost == "synthetic" else json.loads(Path(args.cost).read_text())["cost_model"]
    if args.workload == "conversations":
        write_conversations(args, cost)
        return

    rows = [json.loads(line) for line in (ROOT / args.trace).read_text().splitlines() if line.strip()]
    policies = args.policies.split(",")
    capacities = [int(c) for c in args.capacities.split(",")]
    # Only what differs from the defaults is named, so the configurations
    # written before these options existed come out unchanged.
    command = f"--cost {args.cost}" + "".join(
        f" --{flag}={value}" for flag, value, default in [
            ("trace", args.trace, TRACE), ("policies", args.policies, ",".join(POLICIES)),
            ("capacities", args.capacities, str(CAPACITY_BLOCKS)), ("queue-weights", args.queue_weights, ""),
            ("epsilons", args.epsilons, ""), ("suffix", args.suffix, "")] if value != default)
    what = "every policy" if policies == POLICIES else "policies " + ", ".join(policies)
    trace_name = "the Mooncake trace" if args.trace == TRACE else f"the trace {args.trace}"
    sweep = "".join(f"  {field}: [{', '.join(values)}]\n" for field, values in [
        ("fleet.capacity_blocks", [str(c) for c in capacities] if len(capacities) > 1 else []),
        ("router.score.beta", args.queue_weights.split(",") if args.queue_weights else []),
        ("router.score.epsilon", args.epsilons.split(",") if args.epsilons else [])] if values)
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
        text = f"""# Routing quality: {what} on {trace_name}, {n} workers.
# Written by scripts/routing_quality_configs.py {command}; do not edit.
#   trace: {len(rows)} requests over {trace_s:.0f} s ({rate:.3f}/s)
#   mean service time with nothing cached: {service_s:.3f} s; capacity {capacity:.1f} requests/s
#   replayed at {LOAD:.0%} of capacity: time_scale {scale:.6g}, {duration:.2f} s of virtual time
#   time-to-first-token target: 2 x prefill of the median prompt ({median_in:.0f} tokens) = {slo_ms:.1f} ms
# Cost model provenance: {cost['provenance']}. Times are virtual.
{common_yaml(args.experiment, n, duration, 0.2 * duration, cost, capacities[0])}workload:
  kind: mooncake
  path: {args.trace}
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
{sweep}  router.policy: [{", ".join(policies)}]
  seed: [1, 2, 3]
"""
        path = out_dir / f"n{n}{args.suffix}.yaml"
        path.write_text(text)
        print(f"wrote {path.relative_to(ROOT)}: time_scale {scale:.6g}, {duration:.1f} s, target {slo_ms:.1f} ms")
    (out_dir / "slo.json").write_text(json.dumps({"ttft_slo_ms": slo_ms, "cost_model": cost, "load": LOAD,
                                                  "median_input_tokens": median_in}, indent=2) + "\n")


def common_yaml(experiment, n, duration, warmup, cost, capacity_blocks=CAPACITY_BLOCKS):
    """The parts of a routing-quality configuration that do not depend on the workload."""
    return f"""experiment: {experiment}
mode: des
seed: 1
duration_s: {duration:.4f}
warmup_s: {warmup:.4f}
fleet:
  workers: {n}
  capacity_blocks: {capacity_blocks}
  max_concurrency: {MAX_CONCURRENCY}
  cost_model: {{ kind: linear_attn, a_ms: {cost['a_ms']}, b_us_per_tok: {cost['b_us_per_tok']}, c_ns_per_tok2: {cost['c_ns_per_tok2']}, d_us_per_ctx_tok: {cost.get('d_us_per_ctx_tok', 0.0)}, t_decode_ms: {cost['t_decode_ms']}, provenance: "{cost['provenance']}" }}
namespace: {{ model_id: sim-8b, model_revision: v0, kv_layout: bf16, block_size: 16 }}
"""


def conversations_yaml(experiment, n, rate, cost, header=""):
    fields = "\n".join(f"    {k}: {v}" for k, v in CONVERSATIONS.items())
    return header + common_yaml(experiment, n, CONVERSATION_DURATION_S, CONVERSATION_WARMUP_S, cost) + f"""workload:
  kind: conversations
  conversations:
    rate_per_s: {rate:.6g}
{fields}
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


def measure(cairn_sim, text):
    """Runs `cairn-sim workload` on the first point of a configuration."""
    with tempfile.NamedTemporaryFile("w", suffix=".yaml") as f:
        f.write(text)
        f.flush()
        out = subprocess.run([cairn_sim, "workload", f.name], check=True, capture_output=True, text=True).stdout
    return json.loads(out)


def write_conversations(args, cost):
    out_dir = ROOT / "bench" / "configs" / args.experiment
    out_dir.mkdir(parents=True, exist_ok=True)
    median_in = None
    for n in (int(w) for w in args.workers.split(",")):
        # The offered load is close to proportional to the start rate:
        # measure it, rescale, and repeat until within half a percent.
        rate = 1.0
        for _ in range(4):
            st = measure(args.cairn_sim, conversations_yaml(args.experiment, n, rate, cost))
            if abs(st["offered_load_nothing_cached"] - LOAD) < 0.005:
                break
            rate *= LOAD / st["offered_load_nothing_cached"]
        else:
            raise SystemExit(f"{n} workers: offered load {st['offered_load_nothing_cached']:.3f} after 4 rescales")
        median_in = st["median_prompt_tokens"]
        slo_ms = 2 * prefill_ms(cost, median_in, median_in)
        header = f"""# Routing quality: every policy on the conversations workload, {n} workers.
# Written by scripts/routing_quality_configs.py --workload conversations --cost {args.cost}; do not edit.
#   measured by cairn-sim workload (seed 1, window {st['window_s']:.0f} s): {st['conversations']} conversations,
#   {st['turns_per_conversation']:.2f} turns each; {st['requests_per_s']:.1f} requests/s, median prompt
#   {median_in:.0f} tokens, mean output {st['mean_output_tokens']:.0f} tokens
#   mean service time with nothing cached: {st['mean_service_s_nothing_cached']:.3f} s; offered load with nothing
#   cached {st['offered_load_nothing_cached']:.1%} of {n} x {MAX_CONCURRENCY} slots (target {LOAD:.0%})
#   time-to-first-token target: 2 x prefill of the median prompt ({median_in:.0f} tokens) = {slo_ms:.1f} ms
# Cost model provenance: {cost['provenance']}. Times are virtual.
"""
        path = out_dir / f"n{n}.yaml"
        path.write_text(conversations_yaml(args.experiment, n, rate, cost, header))
        print(f"wrote {path.relative_to(ROOT)}: {rate:.4g} conversations/s, offered load "
              f"{st['offered_load_nothing_cached']:.3f}, median prompt {median_in:.0f}, target {slo_ms:.1f} ms")
    # The target uses the largest fleet's median prompt, the one measured
    # over the most requests.
    (out_dir / "slo.json").write_text(json.dumps({"ttft_slo_ms": 2 * prefill_ms(cost, median_in, median_in),
                                                  "cost_model": cost, "load": LOAD, "median_input_tokens": median_in},
                                                 indent=2) + "\n")


if __name__ == "__main__":
    main()
