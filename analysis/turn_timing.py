#!/usr/bin/env python3
"""How much of a trace's turn-to-turn timing survives a replay speed-up.

    python analysis/turn_timing.py bench/configs/routing-quality/n256.yaml [more configs]

For a Mooncake trace, a request's predecessor is the earlier request whose
complete blocks its own prompt extends furthest (the previous turn of a
conversation, or an earlier request sharing a long prefix); among requests
sharing that longest prefix, the most recent. The engine can
only reuse the predecessor's blocks once it has computed them, so the script
reports, for each configuration's replay speed and cost model, the share of
requests with a predecessor that arrive before it has finished: its arrival
plus its prefill with nothing cached plus its decode. Times come from the
configuration's own cost model; nothing is simulated. It reads the
configurations scripts/routing_quality_configs.py writes.

The counts are also given for predecessors sharing at least 4 complete
blocks (2,048 tokens of a Mooncake trace), which leaves out requests that
share little more than a common system prompt.
"""

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def prefill_ms(c, new, ctx):
    return (c["a_ms"] + c["b_us_per_tok"] * 1e-3 * new + c["c_ns_per_tok2"] * 1e-6 * new * ctx
            + c.get("d_us_per_ctx_tok", 0.0) * 1e-3 * ctx)


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__, file=sys.stderr)
        return 2
    for path in sys.argv[1:]:
        text = Path(path).read_text()
        field = lambda name: re.search(rf"^\s*{name}: *([^\s,}}]+)", text, re.M).group(1)
        cm = re.search(r"cost_model: \{([^}]*)\}", text).group(1)
        cost = {k.strip(): float(v) for k, v in (kv.split(":", 1) for kv in cm.split(",")) if k.strip() not in ("kind", "provenance")}
        scale, workers = float(field("time_scale")), int(field("workers"))
        rows = [json.loads(line) for line in (ROOT / field("path")).read_text().splitlines() if line.strip()]
        last = {}  # complete-block prefix -> index of the most recent request ending there
        with_pred = early = long_pred = long_early = 0
        for i, r in enumerate(rows):
            ids = tuple(r["hash_ids"])
            pred, shared = None, 0
            for k in range(len(ids) - 1, 0, -1):
                if ids[:k] in last:
                    pred, shared = last[ids[:k]], k
                    break
            if pred is not None:
                with_pred += 1
                p = rows[pred]
                done = p["timestamp"] * scale + prefill_ms(cost, p["input_length"], p["input_length"]) \
                    + cost["t_decode_ms"] * p["output_length"]
                arrives_early = r["timestamp"] * scale < done
                early += arrives_early
                if shared >= 4:
                    long_pred += 1
                    long_early += arrives_early
            if len(ids) > 1:
                last[ids[:-1]] = i  # the last block may be partial
        print(f"{path}: {workers} workers, time_scale {scale:g}: {with_pred / len(rows):.1%} of requests "
              f"have a predecessor; {early / max(1, with_pred):.1%} of those arrive before it has finished; "
              f"sharing >= 4 blocks: {long_pred / len(rows):.1%} of requests, {long_early / max(1, long_pred):.1%} early")
    return 0


if __name__ == "__main__":
    sys.exit(main())
