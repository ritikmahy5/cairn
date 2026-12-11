"""Real-engine fleet replays and their simulator twins.

A fleet replay (results/vllm-fleet/<replay>/) is one launch of
deploy/vllm-fleet.sh: real vLLM engines behind Cairn, one directory per
routing policy, each started with fresh engines and holding an unscored
warm-up (warmup/) and the measured slice (replay/) as `cairnctl replay`
wrote them (meta.json, summary.json, requests.jsonl), plus the engines' KV
cache sizes (kv-cache.txt). A simulator twin (results/vllm-fleet-twin/)
replays the same requests in cairn-sim from a trace written by
scripts/vllm_fleet_twin.py, which lists them in the order the replay logged
them, warm-up first. Twins under results/vllm-fleet-twin-slowed/ have every
cost coefficient multiplied by one factor.

The reuse ceiling of a run is the share of its scored prompt tokens that an
unlimited cache could have served on the workers the run chose: for each
request, the longest run of its trace blocks (the trace's hash ids, 512
tokens each) already sent to the same worker since the warm-up began,
capped at the blocks an engine may reuse ((tokens - 1) // 16 blocks of 16
tokens). What a run reached divided by its ceiling separates what its cache
kept from where its requests went.

Runs read from summaries alone (results/reference/) carry the ceiling and
the replay's check result in derived.json, computed by
analysis/export_reference.py from the raw records.
"""

import gzip
import hashlib
import json
import math
import re
from pathlib import Path

from runs import DERIVED, derived

TRACE_BLOCK = 512  # tokens per block of the Mooncake trace (one hash id)
COST_FIELDS = ("a_ms", "b_us_per_tok", "c_ns_per_tok2", "d_us_per_ctx_tok", "t_decode_ms")
REPLAY_FILES = ["meta.json", "summary.json"]
POLICY_FILES = ["kv-cache.txt"]


def _ceiling(requests, block_size: int) -> dict:
    """requests: (order, worker, hash ids, prompt tokens, scored, tokens reached), in any order."""
    seen, reached, ceiling, tokens = {}, 0, 0, 0
    for _, worker, ids, n, scored, got in sorted(requests, key=lambda r: r[0]):
        prefixes = seen.setdefault(worker, set())
        run = 0
        while run < len(ids) and tuple(ids[:run + 1]) in prefixes:
            run += 1
        if scored:
            reached += got
            tokens += n
            ceiling += min(run * TRACE_BLOCK, (n - 1) // block_size * block_size)
        for i in range(1, len(ids) + 1):
            prefixes.add(tuple(ids[:i]))
    if not tokens or not ceiling:
        raise SystemExit("fleet: no scored tokens, or a ceiling of zero")
    return {"ceiling": ceiling / tokens, "reached": reached / ceiling, "share": reached / tokens}


def _trace(path: Path, sha256: str) -> list:
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != sha256:
        raise SystemExit(f"fleet: {path} is not the trace the run recorded (sha256 {sha256})")
    return [json.loads(line) for line in data.decode().splitlines() if line.strip()]


def replay_records(policy_dir: Path, phase: str) -> list:
    return [json.loads(line) for line in (policy_dir / phase / "requests.jsonl").read_text().splitlines() if line.strip()]


def replay_check(policy_dir: Path) -> str:
    """ok, or why the policy's replay may not be cited: built from a modified
    tree, interrupted, a failed request, or a summary the records do not give."""
    meta = json.loads((policy_dir / "replay" / "meta.json").read_text())
    s = json.loads((policy_dir / "replay" / "summary.json").read_text())
    if meta["git_dirty"]:
        return "built from a modified source tree"
    if meta["interrupted"]:
        return "interrupted"
    if s["failed"]:
        return f"{s['failed']} requests failed"
    recs = replay_records(policy_dir, "replay")
    prompt = sum(r["engine_prompt_tokens"] for r in recs)
    cached = sum(r["cached_tokens"] for r in recs)
    if (len(recs), prompt, cached) != (s["requests"], s["prompt_tokens"], s["cached_tokens"]):
        return (f"the records ({len(recs)} requests, {prompt} prompt and {cached} cached tokens) do not give the "
                f"summary ({s['requests']}, {s['prompt_tokens']}, {s['cached_tokens']})")
    return "ok"


def replay_ceiling(policy_dir: Path, root: Path) -> dict:
    """The ceiling of a real replay: its warm-up and slice in the order sent,
    each request's hash ids from the trace line it replayed."""
    meta = json.loads((policy_dir / "replay" / "meta.json").read_text())
    trace = _trace(root / meta["trace"], meta["trace_sha256"])
    reqs = []
    for i, phase in enumerate(("warmup", "replay")):
        for r in replay_records(policy_dir, phase):
            if r.get("error"):
                raise SystemExit(f"fleet: {policy_dir}/{phase} has a failed request; its ceiling is not defined")
            ids = trace[r["request"] - 1]["hash_ids"][:math.ceil(r["prompt_tokens"] / TRACE_BLOCK)]
            reqs.append(((i, r["sent_ms"]), r["worker"], ids, r["engine_prompt_tokens"], phase == "replay",
                         r["cached_tokens"]))
    return _ceiling(reqs, meta["block_size"])


def twin_ceiling(run: dict, root: Path) -> dict:
    """The ceiling of a simulator twin over its measurement window."""
    if (stored := derived(run, "reuse_ceiling")) is not None:
        return stored
    w = run["manifest"]["workload"]
    trace = _trace(root / w["path"], w["sha256"])
    s = run["summary"]
    reqs = []
    with gzip.open(run["dir"] / "requests.jsonl.gz", "rt") as f:
        for line in f:
            r = json.loads(line)
            t = trace[r["req"] - 1]
            if t["input_length"] != r["input_tokens"]:
                raise SystemExit(f"fleet: {run['dir'].name}: request {r['req']} has {r['input_tokens']} tokens, "
                                 f"its trace line {t['input_length']}")
            scored = s["window_start_ns"] <= r["arrive_ns"] <= s["window_end_ns"]
            reqs.append(((r["arrive_ns"], r["req"]), r["worker"], t["hash_ids"], r["input_tokens"], scored,
                         r["true_blocks"] * s["block_size"]))
    out = _ceiling(reqs, s["block_size"])
    if abs(out["share"] - s["reuse_ratio"]) > 1e-12:
        raise SystemExit(f"fleet: {run['dir'].name}: the records give reuse {out['share']}, the summary "
                         f"{s['reuse_ratio']}")
    return out


def replays(results: Path, from_summaries: bool, root: Path) -> list:
    """Every policy of every fleet replay: dict(replay, policy, dir, meta,
    summary, kv_tokens, check, ceiling), ceiling None unless check is ok."""
    out = []
    base = results / "vllm-fleet"
    if not base.is_dir():
        return out
    for d in sorted(p for p in base.iterdir() if p.is_dir()):
        for p in sorted(x for x in d.iterdir() if (x / "replay" / "summary.json").exists()):
            item = {"replay": d.name, "policy": p.name, "dir": p,
                    "meta": json.loads((p / "replay" / "meta.json").read_text()),
                    "summary": json.loads((p / "replay" / "summary.json").read_text()),
                    "kv_tokens": [int(line.split()[1]) for line in (p / "kv-cache.txt").read_text().splitlines()
                                  if line.strip()]}
            if from_summaries:
                stored = json.loads((p / DERIVED).read_text())
                item["check"], item["ceiling"] = stored["check"], stored.get("reuse_ceiling")
            else:
                item["check"] = replay_check(p)
                item["ceiling"] = replay_ceiling(p, root) if item["check"] == "ok" else None
            out.append(item)
    return out


def twin_of(run: dict) -> tuple:
    """(replay, policy) a twin run replays, from its trace's name."""
    stem = Path(run["manifest"]["workload"]["path"]).stem
    m = re.fullmatch(r"(\d{8}T\d{6}Z-[0-9a-f]{7})-(.+)", stem)
    if not m:
        raise SystemExit(f"fleet: {run['dir'].name}: {stem} does not name a replay and a policy")
    return m.group(1), m.group(2)


def cost(run: dict) -> dict:
    text = (run["dir"] / "config.resolved.yaml").read_text()
    return {f: float(re.search(rf"^\s+{f}: ([0-9.e+-]+)$", text, re.M).group(1)) for f in COST_FIELDS}
