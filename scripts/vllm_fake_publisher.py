#!/usr/bin/env python3
"""A stand-in for a vLLM engine's KV-event publisher, for tests.

It publishes the batches of a recording the way vLLM v0.32.0's
ZmqEventPublisher does (vllm/distributed/kv_events.py): a PUB socket sending
(topic, 8-byte big-endian sequence number, payload), numbering batches from 0,
and a ROUTER socket that answers a replay request (an 8-byte start sequence
number) with every buffered batch from there on, then (b"", -1, b"").

It is not vLLM: the events come from the recording, and --drop withholds
chosen batches from the PUB socket (they stay in the replay buffer), as a
subscriber that fell behind would miss them. --restart then starts over as a
restarted engine would: numbering from 0 again, with an empty buffer.

    scripts/vllm_fake_publisher.py --pub tcp://127.0.0.1:5557 \\
        --replay tcp://127.0.0.1:5558 --recording testdata/synthetic_vllm_v0.32.0_events.msgpack
"""

import argparse
import collections
import sys
import time

import zmq

END_SEQ = (-1).to_bytes(8, "big", signed=True)


def read_recording(path):
    """Yields the payload of every message of a recording: msgpack arrays of
    the three frames as bin, concatenated (see record_vllm_events.py)."""
    data = open(path, "rb").read()
    pos = 0

    def take(n):
        nonlocal pos
        if pos + n > len(data):
            raise SystemExit(f"{path}: truncated at byte {pos}")
        out = data[pos:pos + n]
        pos += n
        return out

    while pos < len(data):
        if take(1) != b"\x93":
            raise SystemExit(f"{path}: byte {pos - 1}: want an array of 3 frames")
        frames = []
        for _ in range(3):
            code = take(1)[0]
            width = {0xC4: 1, 0xC5: 2, 0xC6: 4}.get(code)
            if width is None:
                raise SystemExit(f"{path}: byte {pos - 1}: want a bin frame, got 0x{code:02x}")
            frames.append(take(int.from_bytes(take(width), "big")))
        yield frames[2]


class Publisher:
    def __init__(self, ctx, pub, replay, buffer_steps, topic):
        self.pub = ctx.socket(zmq.PUB)
        self.pub.bind(pub)
        self.replay = ctx.socket(zmq.ROUTER)
        self.replay.bind(replay)
        self.topic = topic
        self.buffer = collections.deque(maxlen=buffer_steps)
        self.seq = 0

    def restart(self):
        self.buffer.clear()
        self.seq = 0

    def publish(self, payload, send=True):
        seq = self.seq
        self.seq += 1
        if send:
            self.pub.send_multipart((self.topic, seq.to_bytes(8, "big"), payload))
        self.buffer.append((seq, payload))

    def serve(self, duration_ms):
        """Answers replay requests for duration_ms. (vLLM checks for one
        between batches without waiting; a fixed time keeps frequent
        requests from holding up publishing.)"""
        deadline = time.monotonic() + duration_ms / 1000
        while (left := deadline - time.monotonic()) > 0:
            if not self.replay.poll(int(left * 1000) + 1):
                continue
            frame = self.replay.recv_multipart()
            if len(frame) != 3:
                print(f"invalid replay request: {frame}", file=sys.stderr)
                continue
            client_id, _, start = frame
            start_seq = int.from_bytes(start, "big")
            for seq, buf in self.buffer:
                if seq >= start_seq:
                    self.replay.send_multipart((client_id, b"", self.topic, seq.to_bytes(8, "big"), buf))
            self.replay.send_multipart((client_id, b"", b"", END_SEQ, b""))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--pub", required=True)
    p.add_argument("--replay", required=True)
    p.add_argument("--recording", required=True)
    p.add_argument("--topic", default="")
    p.add_argument("--buffer", type=int, default=10_000, help="replay buffer, in batches (vLLM's buffer_steps)")
    p.add_argument("--skip-last", type=int, default=0, help="leave out the recording's last N batches")
    p.add_argument("--drop", default="", help="comma-separated sequence numbers not sent on the PUB socket")
    p.add_argument("--restart", action="store_true", help="after the recording, restart and publish its first batch again")
    p.add_argument("--warmup", type=float, default=1.0, help="seconds to wait before publishing, for subscribers to join")
    p.add_argument("--linger", type=float, default=10.0, help="seconds to keep answering replays at the end")
    args = p.parse_args()

    payloads = list(read_recording(args.recording))
    if args.skip_last:
        payloads = payloads[: -args.skip_last]
    drop = {int(s) for s in args.drop.split(",") if s}
    ctx = zmq.Context.instance()
    pub = Publisher(ctx, args.pub, args.replay, args.buffer, args.topic.encode())
    print("ready", flush=True)
    pub.serve(int(args.warmup * 1000))
    for payload in payloads:
        pub.publish(payload, send=pub.seq not in drop)
        pub.serve(20)
    if args.restart:
        pub.serve(1000)
        pub.restart()
        pub.publish(payloads[0])
    deadline = time.monotonic() + args.linger
    while time.monotonic() < deadline:
        pub.serve(100)
    print("done", flush=True)


if __name__ == "__main__":
    main()
