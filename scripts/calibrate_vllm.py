#!/usr/bin/env python3
"""Measures a vLLM server's prefill and decode times for the simulator's
cost model. Only measures: analysis/fit_cost_model.py fits the model.

The simulator models prefill of n_new new tokens in a prompt of n_ctx tokens
as a + b*n_new + c*n_new*n_ctx + d*n_ctx, and each output token as t_decode. This
script sends prompts of exact token counts (as token IDs) to a vLLM server,
one at a time: for each point of a grid of cached-prefix and new-token
lengths, a warm-up request caches a random prefix, then a request with that
prefix plus new tokens is streamed and its time to first token and the gaps
between later tokens are recorded, with the prompt and cached token counts
vLLM reports.

Start the server with prefix caching (the default) and prompt-token details:

    vllm serve Qwen/Qwen3-0.6B --enable-prompt-tokens-details

then

    python scripts/calibrate_vllm.py --server http://127.0.0.1:8000 \\
        --out results/cost-calibration/<yyyymmddThhmmssZ>-vllm-calibration

It writes measurements.jsonl (one line per measured request) and meta.json
(server version, model, grid, host, GPU) to --out. It needs only Python's
standard library.
"""

import argparse
import datetime
import json
import os
import platform
import random
import socket
import subprocess
import time
import urllib.request


def gpus():
    """The GPUs nvidia-smi reports on this host, or None without it."""
    try:
        out = subprocess.run(["nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader"],
                             capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return [line.strip() for line in out.stdout.splitlines() if line.strip()] or None


def get_json(url):
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.load(r)


def complete(server, model, prompt, max_tokens, stream):
    body = {"model": model, "prompt": prompt, "max_tokens": max_tokens, "temperature": 0, "ignore_eos": True}
    if stream:
        body.update(stream=True, stream_options={"include_usage": True})
    req = urllib.request.Request(server + "/v1/completions", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    sent = time.perf_counter()
    token_times, usage = [], None
    with urllib.request.urlopen(req, timeout=600) as r:
        if not stream:
            return sent, [], json.load(r).get("usage")
        for raw in r:
            line = raw.decode().strip()
            if not line.startswith("data: ") or line == "data: [DONE]":
                continue
            chunk = json.loads(line[6:])
            if chunk.get("usage"):
                usage = chunk["usage"]
            if chunk.get("choices") and chunk["choices"][0].get("text"):
                token_times.append(time.perf_counter())
    return sent, token_times, usage


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--server", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--cached", default="0,512,2048,8192", help="cached prefix lengths, in tokens")
    p.add_argument("--new", default="16,64,256,1024,4096", help="new token counts")
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--output-tokens", type=int, default=32, help="tokens generated per measured request")
    p.add_argument("--token-range", default="1000,30000", help="token IDs are drawn from this range")
    p.add_argument("--seed", type=int, default=1)
    args = p.parse_args()

    models = get_json(args.server + "/v1/models")["data"]
    model = models[0]["id"]
    max_len = models[0].get("max_model_len")
    lo, hi = (int(x) for x in args.token_range.split(","))
    rng = random.Random(args.seed)
    grid = [(c, n) for c in map(int, args.cached.split(",")) for n in map(int, args.new.split(","))
            if max_len is None or c + n + args.output_tokens <= max_len]
    os.makedirs(args.out, exist_ok=True)
    meta = {"script": "scripts/calibrate_vllm.py", "vllm_version": get_json(args.server + "/version").get("version"),
            "model": model, "max_model_len": max_len, "grid": grid, "repeats": args.repeats,
            "output_tokens": args.output_tokens, "seed": args.seed, "host": socket.gethostname(), "gpus": gpus(),
            "python": platform.python_version(),
            "started_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")}
    with open(os.path.join(args.out, "measurements.jsonl"), "w") as out:
        # One untimed request first, so start-up costs (CUDA graphs, warm
        # caches) do not land in the first measurement.
        complete(args.server, model, [rng.randrange(lo, hi) for _ in range(64)], 4, False)
        for rep in range(args.repeats):
            for cached, new in rng.sample(grid, len(grid)):
                prefix = [rng.randrange(lo, hi) for _ in range(cached)]
                suffix = [rng.randrange(lo, hi) for _ in range(new)]
                if cached:
                    complete(args.server, model, prefix, 1, False)
                sent, times, usage = complete(args.server, model, prefix + suffix, args.output_tokens, True)
                details = (usage or {}).get("prompt_tokens_details") or {}
                rec = {"repeat": rep, "cached_target": cached, "new_target": new,
                       "prompt_tokens": (usage or {}).get("prompt_tokens"), "cached_tokens": details.get("cached_tokens"),
                       "ttft_ms": (times[0] - sent) * 1e3 if times else None,
                       "itl_ms": [(b - a) * 1e3 for a, b in zip(times, times[1:])]}
                out.write(json.dumps(rec) + "\n")
                out.flush()
    meta["finished_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    with open(os.path.join(args.out, "meta.json"), "w") as f:
        json.dump(meta, f, indent=2)
        f.write("\n")
    print(f"wrote {len(grid) * args.repeats} measurements to {args.out}")


if __name__ == "__main__":
    main()
