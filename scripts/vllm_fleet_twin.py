#!/usr/bin/env python3
"""Writes a simulation of one vllm-fleet replay: the requests it sent, as it sent them.

    python3 scripts/vllm_fleet_twin.py --run results/vllm-fleet/<run>/<policy> --cost <fit.json> \\
        [--seeds 1,2,3] [--config <policy config>] [--kv-tokens N]

deploy/vllm-fleet.sh replays a slice of a trace through Cairn to real vLLM
engines, after an optional warm-up replay, and records what the engines
report. This script writes the same replay for cairn-sim in DES mode, so
that the simulator's prediction can be set beside what the engines did:

  * traces/vllm-fleet-twin/<run>-<policy>.jsonl: every request the replay
    and its warm-up sent, in the Mooncake format, built from the replays'
    own records (requests.jsonl): the trace line's hash_ids cut to the
    prompt tokens actually sent, output_length the tokens asked for, and the
    timestamp at which the request was due. The warm-up's requests come
    first; the slice's follow, offset by the time that passed in the run
    between the starts of the two replays;
  * bench/configs/vllm-fleet-twin/<run>-<policy>.yaml: that trace on as many
    simulated workers as there were engines, each caching the KV cache size
    the engines logged (kv-cache.txt, or --kv-tokens for a run made before
    the fleet script wrote it), with the namespace, index and router of the
    replay's configuration (or --config) and the cost model of --cost (a
    fit.json from analysis/fit_cost_model.py). The measurement window is the
    slice, so the warm-up is not scored, as in the replay.

Each record is checked against the trace and against the cut and cap the
replay applies (internal/replay: outputs capped at -max-output and at
-max-model-len - 1, a prompt cut to fit -max-model-len with its output,
keeping its first tokens), and the script stops if one differs. The trace's
SHA-256 must be the one the replay recorded.

Simulated workers are independent machines; real engines that shared a GPU
slowed each other down. Compare reuse, not times.
"""

import argparse
import hashlib
import json
import math
import re
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TRACE_BLOCK = 512  # tokens per hash_id in the Mooncake format
UNITS = {"ms": 1e-3, "s": 1.0, "m": 60.0, "h": 3600.0}


def seconds(go_duration: str) -> float:
    """Seconds in a Go duration such as 1200s, 2m30s or 150ms."""
    parts = re.findall(r"(\d+(?:\.\d+)?)(ms|s|m|h)", go_duration)
    if not parts or "".join(n + u for n, u in parts) != go_duration:
        raise SystemExit(f"vllm_fleet_twin: cannot read the duration {go_duration!r}")
    return sum(float(n) * UNITS[u] for n, u in parts)


def flag(command: list, name: str) -> str:
    if name not in command:
        raise SystemExit(f"vllm_fleet_twin: the replay's command has no {name}")
    return command[command.index(name) + 1]


def started(meta: dict) -> datetime:
    """The replay's start; Go writes nanoseconds, which Python's parser does not take."""
    s = re.sub(r"\.(\d+)", lambda m: "." + (m.group(1) + "00000")[:6], meta["started_at"]).replace("Z", "+00:00")
    return datetime.fromisoformat(s)


def derive(replay: Path, trace: list, offset_ms: float):
    """The Mooncake records of one replay's requests, due offset_ms later,
    and the replay's (start, duration, time scale)."""
    meta = json.loads((replay / "meta.json").read_text())
    cmd = meta["command"]
    start, duration = seconds(flag(cmd, "-start")), seconds(flag(cmd, "-duration"))
    scale = float(flag(cmd, "-time-scale"))
    max_out, max_len = int(flag(cmd, "-max-output")), int(flag(cmd, "-max-model-len"))
    out = []
    for line in (replay / "requests.jsonl").read_text().splitlines():
        if not line.strip():
            continue
        rec = json.loads(line)
        t = trace[rec["request"] - 1]
        if not start * 1000 <= t["timestamp"] < (start + duration) * 1000:
            raise SystemExit(f"vllm_fleet_twin: {replay}: request {rec['request']} lies outside the slice")
        if abs(rec["due_ms"] - (t["timestamp"] - start * 1000) * scale) > 1:
            raise SystemExit(f"vllm_fleet_twin: {replay}: request {rec['request']} was due at {rec['due_ms']} ms, "
                             f"not where the trace and time scale put it")
        want = max(t["output_length"], 1)
        if max_out > 0:
            want = min(want, max_out)
        want = min(want, max_len - 1)
        n = min(t["input_length"], max_len - want)
        if (rec["trace_tokens"], rec["prompt_tokens"], rec["max_tokens"]) != (t["input_length"], n, want):
            raise SystemExit(f"vllm_fleet_twin: {replay}: request {rec['request']} sent {rec['prompt_tokens']} of "
                             f"{rec['trace_tokens']} prompt tokens asking for {rec['max_tokens']}; the replay's rules "
                             f"give {n} of {t['input_length']} asking for {want}")
        out.append({"timestamp": round(offset_ms + rec["due_ms"]), "input_length": n, "output_length": want,
                    "hash_ids": t["hash_ids"][:math.ceil(n / TRACE_BLOCK)], "_line": rec["request"]})
    return meta, out, (start, duration, scale)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run", type=Path, required=True, help="a policy's directory of a vllm-fleet run")
    p.add_argument("--cost", type=Path, required=True, help="fit.json from analysis/fit_cost_model.py")
    p.add_argument("--seeds", default="1,2,3")
    p.add_argument("--config", type=Path, help="the policy's configuration, if not the one the replay names")
    p.add_argument("--kv-tokens", type=int, help="each engine's KV cache in tokens, if the run has no kv-cache.txt")
    a = p.parse_args()
    try:
        seeds = [int(s) for s in a.seeds.split(",")]
    except ValueError:
        raise SystemExit(f"vllm_fleet_twin: --seeds {a.seeds!r} should be integers separated by commas")

    replay, warmup = a.run / "replay", a.run / "warmup"
    meta = json.loads((replay / "meta.json").read_text())
    trace_path = ROOT / meta["trace"]
    data = trace_path.read_bytes()
    if hashlib.sha256(data).hexdigest() != meta["trace_sha256"]:
        raise SystemExit(f"vllm_fleet_twin: {trace_path} is not the trace the replay read")
    trace = [json.loads(line) for line in data.decode().splitlines() if line.strip()]

    records, warm_ms = [], 0.0
    if warmup.is_dir():
        wmeta, records, _ = derive(warmup, trace, 0)
        warm_ms = (started(meta) - started(wmeta)).total_seconds() * 1000
        if records and warm_ms < max(r["timestamp"] for r in records):
            raise SystemExit("vllm_fleet_twin: the slice started before the warm-up's last request was due")
    _, sliced, (_, duration, scale) = derive(replay, trace, warm_ms)
    records += sliced
    records.sort(key=lambda r: (r["timestamp"], r["_line"]))

    if a.kv_tokens:
        tokens = a.kv_tokens
    else:
        rows = [line.split() for line in (a.run / "kv-cache.txt").read_text().splitlines() if line.strip()]
        sizes = {row[1] for row in rows if len(row) == 2 and row[1].isdigit()}
        if len(rows) != len(meta["engines"]) or len(sizes) != 1 or any(len(row) != 2 for row in rows):
            raise SystemExit(f"vllm_fleet_twin: {a.run / 'kv-cache.txt'} should give every engine "
                             f"({len(meta['engines'])}) the same KV cache size, one 'engine tokens' line each")
        tokens = int(sizes.pop())
    block = int(meta["block_size"])
    config = a.config or ROOT / flag(meta["command"], "-config")
    if not config.is_file():
        raise SystemExit(f"vllm_fleet_twin: the replay's configuration {config} is not here; name it with --config")
    sections = {}
    for line in config.read_text().splitlines():
        if line.startswith("sweep:"):
            raise SystemExit(f"vllm_fleet_twin: {config} has a sweep; the twin needs the one setting the replay used")
        for key in ("namespace", "index", "router"):
            if line.startswith(key + ":"):
                sections[key] = line
    if len(sections) != 3:
        raise SystemExit(f"vllm_fleet_twin: {config} needs one-line namespace, index and router sections")
    cost = json.loads(a.cost.read_text())["cost_model"]

    run_id, policy = a.run.parent.name, a.run.name
    name = f"{run_id}-{policy}"
    trace_out = ROOT / "traces" / "vllm-fleet-twin" / f"{name}.jsonl"
    trace_out.parent.mkdir(parents=True, exist_ok=True)
    trace_out.write_text("".join(json.dumps({k: r[k] for k in ("timestamp", "input_length", "output_length", "hash_ids")})
                                 + "\n" for r in records))
    end_s = (warm_ms + duration * scale * 1000) / 1000
    cost_yaml = ", ".join(f'{k}: "{v}"' if isinstance(v, str) and k == "provenance" else f"{k}: {v}"
                          for k, v in cost.items())
    cfg_out = ROOT / "bench" / "configs" / "vllm-fleet-twin" / f"{name}.yaml"
    cfg_out.parent.mkdir(parents=True, exist_ok=True)
    n = len(meta["engines"])

    def shown(path: Path) -> str:
        path = path.resolve()
        return str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else "/".join(path.parts[-2:])

    how = f"--run {shown(a.run)} --cost {shown(a.cost)}"
    if a.config:
        how += f" --config {shown(a.config)}"
    if a.kv_tokens:
        how += f" --kv-tokens {a.kv_tokens}"
    cfg_out.write_text(f"""# Simulator twin of the vllm-fleet replay {run_id}/{policy}: the {len(sliced)} requests of its slice
# (after {len(records) - len(sliced)} warm-up requests, not scored), as the replay sent them, on {n}
# simulated worker{'s' if n != 1 else ''} caching {tokens // block} blocks each ({tokens} tokens, the engines' logged KV cache).
# Written by scripts/vllm_fleet_twin.py {how}; do not edit.
# Simulated workers are independent machines: compare reuse, not times.
experiment: vllm-fleet-twin
mode: des
seed: 1
duration_s: {end_s:.3f}
warmup_s: {warm_ms / 1000:.3f}
fleet:
  workers: {n}
  capacity_blocks: {tokens // block}
  max_concurrency: 16
  cost_model: {{ {cost_yaml} }}
{sections['namespace']}
workload:
  kind: mooncake
  path: {trace_out.relative_to(ROOT)}
  time_scale: 1
{sections['index']}
{sections['router']}
sweep:
  seed: [{', '.join(map(str, seeds))}]
""")
    print(f"wrote {trace_out.relative_to(ROOT)} ({len(records)} requests, {len(sliced)} in the slice) and "
          f"{cfg_out.relative_to(ROOT)} (window {warm_ms / 1000:.1f}-{end_s:.1f} s)")


if __name__ == "__main__":
    main()
