#!/usr/bin/env python3
"""Check, request by request, that a router's view of one real vLLM engine
matches the engine.

For every request the router is asked first (with `cairnctl route`) how
many leading blocks of the prompt it believes the engine holds; then the
prompt is sent to the engine, whose answer says how many prompt tokens it
found in its prefix cache (usage.prompt_tokens_details.cached_tokens, which
vLLM reports when started with --enable-prompt-tokens-details). The two
should agree: the router's claim times the block size equals the engine's
cached tokens.

The requests mix new prompts (nothing should match), repeats of earlier
prompts, and prompts that share a prefix with an earlier one but go on
differently. With the engine's cache made small (vLLM's
--num-gpu-blocks-override), later prompts evict earlier ones, so repeats
also test that evictions reach the index. Prompt lengths are kept off
multiples of the block size: vLLM always computes a prompt's last token, so
a prompt that fills its last block exactly cannot reuse that block, while
the router would claim it.

For each new prompt it also measures how soon after the engine answered the
router first claims the prompt's full blocks (polled; the poll interval and
the start-up of each cairnctl call bound its resolution).

Writes checks.jsonl (one line per request), summary.json and meta.json to
--out. Standard library only.
"""

import argparse
import json
import random
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

WORDS = (
    "river stone lantern harbor meadow copper signal winter orchard canyon ledger velvet thunder "
    "compass glacier ember quarry falcon willow mosaic beacon cedar prairie anchor summit cobalt "
    "lattice marble tundra saffron harvest crimson island vapor granite meridian echo timber "
    "cascade sparrow nebula pillar delta frontier garnet hollow ivory jasmine kettle lagoon "
    "monsoon nectar oasis pebble quiver rapids sable thistle umber valley wharf yonder zephyr"
).split()


def post(url, body, timeout=120):
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.load(resp)


def tokenize(server, model, prompt):
    ans = post(f"{server}/tokenize", {"model": model, "prompt": prompt})
    if not isinstance(ans.get("tokens"), list):
        sys.exit(f"vllm_route_check: {server}/tokenize answered without a 'tokens' list: {str(ans)[:200]}")
    return ans["tokens"]


def complete(server, model, prompt):
    t0 = time.monotonic()
    ans = post(f"{server}/v1/completions", {"model": model, "prompt": prompt, "max_tokens": 1, "temperature": 0})
    ms = (time.monotonic() - t0) * 1000
    usage = ans.get("usage") or {}
    details = usage.get("prompt_tokens_details")
    if not isinstance(details, dict) or "cached_tokens" not in details:
        sys.exit("vllm_route_check: the completion's usage has no prompt_tokens_details.cached_tokens; "
                 "start vLLM with --enable-prompt-tokens-details")
    return details["cached_tokens"] or 0, usage.get("prompt_tokens"), ms


def route(args, tokens):
    p = subprocess.run([args.cairnctl, "route", "-config", args.config, "-router", args.router, "-tokens", "-"],
                       input=json.dumps(tokens), capture_output=True, text=True, timeout=30)
    if p.returncode != 0:
        raise RuntimeError(f"cairnctl route exited {p.returncode}: {p.stderr.strip()}")
    return json.loads(p.stdout)


def make_text(rng, ident, words):
    return f"Document {ident}: " + " ".join(rng.choice(WORDS) for _ in range(words))


def off_block(server, model, text, rng, bs):
    """Append words until the prompt's length is not a multiple of bs."""
    toks = tokenize(server, model, text)
    while len(toks) % bs == 0:
        text += " " + rng.choice(WORDS)
        toks = tokenize(server, model, text)
    return text, toks


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--server", default="http://127.0.0.1:8000", help="the vLLM server")
    ap.add_argument("--model", required=True, help="the model name the server serves")
    ap.add_argument("--cairnctl", default="bin/cairnctl")
    ap.add_argument("--config", required=True, help="the run configuration the router and agent were started with")
    ap.add_argument("--router", default="127.0.0.1:7100")
    ap.add_argument("--block-size", type=int, default=16, help="the engine's block size (vLLM --block-size)")
    ap.add_argument("--new", type=int, default=24, help="new prompts before the mixed phase")
    ap.add_argument("--mixed", type=int, default=120, help="requests in the mixed phase")
    ap.add_argument("--min-words", type=int, default=110)
    ap.add_argument("--max-words", type=int, default=1200)
    ap.add_argument("--settle", type=float, default=1.0, help="seconds to wait after each request before the next")
    ap.add_argument("--poll", type=float, default=0.025, help="seconds between polls while timing a new prompt")
    ap.add_argument("--visible-timeout", type=float, default=10.0)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", required=True, type=Path)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(args.seed)
    bs = args.block_size

    # The router must answer before anything is sent: a live worker lease
    # and a matching namespace.
    deadline = time.monotonic() + 120
    while True:
        try:
            first = route(args, [1, 2, 3])
            break
        except RuntimeError as e:
            if time.monotonic() > deadline:
                sys.exit(f"vllm_route_check: the router never answered: {e}")
            time.sleep(1)
    if first["block_size"] != bs:
        sys.exit(f"vllm_route_check: the configuration's block size is {first['block_size']}, the engine's {bs}; "
                 "the agent would leave every block out")

    prompts = []  # (text, tokens)
    rows = []

    def new_prompt():
        text = make_text(rng, len(prompts) + 1, rng.randint(args.min_words, args.max_words))
        text, toks = off_block(args.server, args.model, text, rng, bs)
        prompts.append((text, toks))
        return len(prompts) - 1

    def variant_of(parent):
        text = prompts[parent][0]
        words = text.split(" ")
        cut = max(4, int(len(words) * rng.uniform(0.3, 0.9)))
        tail = " ".join(rng.choice(WORDS) for _ in range(rng.randint(20, 300)))
        text, toks = off_block(args.server, args.model, " ".join(words[:cut]) + " " + tail, rng, bs)
        prompts.append((text, toks))
        return len(prompts) - 1

    def request(i, phase, kind, pid, parent=None):
        text, toks = prompts[pid]
        d = route(args, toks)
        cached, prompt_tokens, ms = complete(args.server, args.model, text)
        if prompt_tokens is not None and prompt_tokens != len(toks):
            sys.exit(f"vllm_route_check: /tokenize gave {len(toks)} tokens, the completion counted {prompt_tokens}")
        row = {"i": i, "phase": phase, "kind": kind, "prompt": pid, "parent": parent, "tokens": len(toks),
               "full_blocks": len(toks) // bs, "claimed_blocks": d["claimed_blocks"],
               "claimed_tokens": d["claimed_blocks"] * bs, "cached_tokens": cached,
               "agree": d["claimed_blocks"] * bs == cached, "worker_id": d["worker_id"],
               "lookup_ns": d["lookup_ns"], "segments_failed": d["segments_failed"], "completion_ms": round(ms, 1)}
        if kind == "new":
            # Time until the router claims every full block of the prompt.
            t0, want, seen = time.monotonic(), len(toks) // bs, None
            while time.monotonic() - t0 < args.visible_timeout:
                if route(args, toks)["claimed_blocks"] >= want:
                    seen = (time.monotonic() - t0) * 1000
                    break
                time.sleep(args.poll)
            row["visible_ms"] = None if seen is None else round(seen, 1)
        rows.append(row)
        time.sleep(args.settle)
        return row

    i = 0
    for _ in range(args.new):
        request(i, "new", "new", new_prompt())
        i += 1
    for _ in range(args.mixed):
        r = rng.random()
        if r < 0.35:
            request(i, "mixed", "repeat_any", rng.randrange(len(prompts)))
        elif r < 0.60:
            request(i, "mixed", "repeat_recent", rng.randrange(max(0, len(prompts) - 3), len(prompts)))
        elif r < 0.80:
            parent = rng.randrange(len(prompts))
            request(i, "mixed", "variant", variant_of(parent), parent)
        else:
            request(i, "mixed", "new", new_prompt())
        i += 1

    with open(args.out / "checks.jsonl", "w") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")

    def tally(rs):
        return {"requests": len(rs), "agree": sum(r["agree"] for r in rs),
                "router_claimed_more": sum(r["claimed_tokens"] > r["cached_tokens"] for r in rs),
                "router_claimed_less": sum(r["claimed_tokens"] < r["cached_tokens"] for r in rs),
                "claimed_tokens": sum(r["claimed_tokens"] for r in rs),
                "cached_tokens": sum(r["cached_tokens"] for r in rs),
                "prompt_tokens": sum(r["tokens"] for r in rs)}

    vis = sorted(r["visible_ms"] for r in rows if r.get("visible_ms") is not None)
    summary = {"all": tally(rows), "by_kind": {k: tally([r for r in rows if r["kind"] == k])
                                                for k in ("new", "repeat_any", "repeat_recent", "variant")},
               "workers_seen": sorted({r["worker_id"] for r in rows}),
               "segments_failed": sum(r["segments_failed"] for r in rows),
               "visible_ms": {"timed": len(vis), "never": sum(1 for r in rows if r["kind"] == "new" and r.get("visible_ms") is None),
                              "median": vis[len(vis) // 2] if vis else None, "max": vis[-1] if vis else None}}
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    meta = {"server": args.server, "model": args.model, "block_size": bs, "settle_s": args.settle, "poll_s": args.poll,
            "seed": args.seed, "new": args.new, "mixed": args.mixed, "words": [args.min_words, args.max_words],
            "config": args.config}
    (args.out / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")
    print(json.dumps(summary["all"]))


if __name__ == "__main__":
    try:
        main()
    except urllib.error.URLError as e:
        sys.exit(f"vllm_route_check: {e}")
