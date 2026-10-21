#!/usr/bin/env python3
"""Records a running vLLM engine's KV-cache event stream, frame for frame.

Run it next to a vLLM server started with KV events enabled, e.g.

    vllm serve Qwen/Qwen3-0.6B --kv-events-config \\
      '{"enable_kv_cache_events": true, "publisher": "zmq",
        "endpoint": "tcp://*:5557", "replay_endpoint": "tcp://*:5558"}'

then

    python scripts/record_vllm_events.py --endpoint tcp://127.0.0.1:5557 \\
        --replay tcp://127.0.0.1:5558 --server http://127.0.0.1:8000 \\
        --drive 40 --out testdata/real_vllm_<yyyymmdd>_<model>.msgpack

It writes every message exactly as received (topic, sequence number and
payload, undecoded) as one msgpack array of three bin frames, appended to
--out, and a JSON sidecar (--out + ".json") saying what was recorded: the
vLLM version and model the server reports, the time, and the counts. With
--replay it first asks the engine for its replay buffer from 0, so events
published before the recorder started are included (written first, marked
in the sidecar). With --drive N it sends N chat requests that share
prefixes, some with a cache salt, so the stream holds stores, prefix reuse
and (once the cache fills) evictions. It needs only pyzmq, which vLLM
installs; it decodes nothing, so the recording is what vLLM sent.
"""

import argparse
import datetime
import json
import platform
import socket
import sys
import threading
import time
import urllib.request

import zmq

END_SEQ = (-1).to_bytes(8, "big", signed=True)


def bin_frame(b: bytes) -> bytes:
    """A msgpack bin of b."""
    n = len(b)
    if n < 1 << 8:
        return b"\xc4" + n.to_bytes(1, "big") + b
    if n < 1 << 16:
        return b"\xc5" + n.to_bytes(2, "big") + b
    return b"\xc6" + n.to_bytes(4, "big") + b


def record(out, frames) -> None:
    out.write(b"\x93" + b"".join(bin_frame(f) for f in frames))


def get_json(url: str):
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.load(r)


def drive(server: str, model: str, n: int, errors: list) -> None:
    """Sends n chat requests: four system prompts, each shared by many
    requests, with a few user turns; every third request carries a cache
    salt, so the same prefix is cached once per tenant."""
    systems = [f"You are assistant number {i}. " + "Answer briefly and precisely. " * 40 for i in range(4)]
    for i in range(n):
        body = {"model": model, "max_tokens": 16, "temperature": 0,
                "messages": [{"role": "system", "content": systems[i % 4]},
                             {"role": "user", "content": f"Question {i}: what is {i} times {i + 1}?"}]}
        if i % 3 == 0:
            body["cache_salt"] = f"tenant-{i % 2}"
        req = urllib.request.Request(server + "/v1/chat/completions", data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                r.read()
        except Exception as e:  # recorded in the sidecar, not fatal
            errors.append(f"request {i}: {e}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--endpoint", required=True, help="the engine's PUB endpoint")
    p.add_argument("--replay", help="the engine's replay (ROUTER) endpoint")
    p.add_argument("--topic", default="")
    p.add_argument("--server", help="the vLLM server's base URL, for its version and model (and --drive)")
    p.add_argument("--drive", type=int, default=0, help="send this many chat requests while recording")
    p.add_argument("--seconds", type=float, default=60, help="how long to record after the requests end")
    p.add_argument("--out", required=True)
    args = p.parse_args()

    meta = {"recorded_by": "scripts/record_vllm_events.py", "host": socket.gethostname(),
            "python": platform.python_version(), "pyzmq": zmq.__version__, "libzmq": zmq.zmq_version(),
            "endpoint": args.endpoint, "replay_endpoint": args.replay, "topic": args.topic,
            "started_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")}
    model = None
    if args.server:
        meta["vllm_version"] = get_json(args.server + "/version").get("version")
        models = get_json(args.server + "/v1/models").get("data", [])
        meta["models"] = [m.get("id") for m in models]
        model = models[0]["id"] if models else None
    if args.drive and not model:
        sys.exit("--drive needs --server reporting a model")

    ctx = zmq.Context.instance()
    sub = ctx.socket(zmq.SUB)
    sub.connect(args.endpoint)
    sub.setsockopt(zmq.SUBSCRIBE, args.topic.encode())
    time.sleep(0.5)  # let the subscription reach the publisher
    counts = {"replayed": 0, "published": 0}
    with open(args.out, "wb") as out:
        if args.replay:
            dealer = ctx.socket(zmq.DEALER)
            dealer.connect(args.replay)
            dealer.send_multipart((b"", (0).to_bytes(8, "big")))
            while dealer.poll(10_000):
                frames = dealer.recv_multipart()
                if len(frames) == 4 and frames[2] == END_SEQ:
                    break
                record(out, frames[1:])  # without the empty delimiter
                counts["replayed"] += 1
            dealer.close()
        errors: list = []
        driver = None
        if args.drive:
            driver = threading.Thread(target=drive, args=(args.server, model, args.drive, errors))
            driver.start()
        deadline = None
        while True:
            if driver is not None and not driver.is_alive() and deadline is None:
                deadline = time.monotonic() + args.seconds
            if driver is None and deadline is None:
                deadline = time.monotonic() + args.seconds
            if deadline is not None and time.monotonic() >= deadline:
                break
            if sub.poll(200):
                record(out, sub.recv_multipart())
                counts["published"] += 1
        meta["request_errors"] = errors
    meta.update(counts, finished_at=datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                note="the first `replayed` messages came from the engine's replay buffer; the rest were published live")
    with open(args.out + ".json", "w") as f:
        json.dump(meta, f, indent=2)
        f.write("\n")
    print(f"recorded {counts['replayed']} replayed and {counts['published']} live messages to {args.out}")


if __name__ == "__main__":
    main()
