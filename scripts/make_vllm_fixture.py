#!/usr/bin/env python3
"""Writes testdata/synthetic_vllm_v0.32.0_events.msgpack.

A synthetic recording of vLLM's KV-event stream, encoded with vLLM v0.32.0's
own event types (vllm_events.py), with one batch per case the decoder and the
translation to agent events must handle. The events are invented; only the
encoding is vLLM's. A recording of a real vLLM is a separate fixture
(testdata/real_vllm_<date>_<model>.msgpack, written by record_vllm_events.py).

    .venv/bin/python scripts/make_vllm_fixture.py
"""

import hashlib
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from vllm_events import AllBlocksCleared, BlockRemoved, BlockStored, KVEventBatch, encode, recording_record  # noqa: E402

BLOCK = 16
OUT = Path(__file__).resolve().parent.parent / "testdata" / "synthetic_vllm_v0.32.0_events.msgpack"


def h(name: str) -> int:
    """A 64-bit block hash as vLLM publishes it by default: the low 64 bits
    of a SHA-256 digest, as an int."""
    return int.from_bytes(hashlib.sha256(name.encode()).digest(), "big") & ((1 << 64) - 1)


def toks(start: int, blocks: int) -> list[int]:
    return list(range(start, start + blocks * BLOCK))


def stored(hashes, parent, tokens, **kw):
    fields = dict(lora_id=None, medium="GPU", lora_name=None, group_idx=0, kv_cache_spec_kind="full_attention")
    fields.update(kw)
    return BlockStored(block_hashes=hashes, parent_block_hash=parent, token_ids=tokens,
                       block_size=fields.pop("block_size", BLOCK), **fields)


batches = [
    # Two blocks starting a sequence, then one more under the second.
    [stored([h("a0"), h("a1")], None, toks(1000, 2))],
    [stored([h("a2")], h("a1"), toks(1032, 1), session_id="session-1")],
    # A sequence stored for a cache salt: the salt is the bare string in the
    # first block's extra keys only.
    [stored([h("s0"), h("s1")], None, toks(2000, 2), extra_keys=[("tenant-acme",), None])],
    # A LoRA adapter and a salt: the adapter's name comes first in every
    # block's extra keys, the salt after it in the first block's.
    [stored([h("l0"), h("l1")], None, toks(3000, 2), lora_id=1, lora_name="sql-adapter",
            extra_keys=[("sql-adapter", "tenant-acme"), ("sql-adapter",)])],
    # A multimodal input: (identifier, offset) pairs. Not indexable by token
    # IDs, and neither is the block stored under it.
    [stored([h("m0")], None, toks(4000, 1), extra_keys=[(("img-3f2a", 0),)])],
    [stored([h("m1")], h("m0"), toks(4016, 1))],
    # Prompt embeddings: a bare digest (bin).
    [stored([h("e0")], None, toks(5000, 1), extra_keys=[(hashlib.sha256(b"embeds").digest(),)])],
    # The same tokens in a sliding-window group of a hybrid model.
    [stored([h("a0")], None, toks(1000, 1), group_idx=1, kv_cache_spec_kind="sliding_window",
            kv_cache_spec_sliding_window=4096)],
    # A block offloaded to CPU memory, and one a remote tier reports.
    [stored([h("c0")], None, toks(6000, 1), medium="CPU")],
    [stored([h("r0")], None, toks(7000, 1), locality="REMOTE", ownership="tier-2")],
    # A partial block: a block smaller than the group's (hybrid hashing).
    [stored([h("p0")], None, toks(8000, 1)[:8], block_size=8)],
    # Hashes as 32-byte digests (VLLM_KV_EVENTS_USE_INT_BLOCK_HASHES=0).
    [stored([hashlib.sha256(b"b0").digest()], None, toks(9000, 1))],
    # A block reused from the prefix cache is announced again.
    [stored([h("a0"), h("a1")], None, toks(1000, 2))],
    # Evictions: one from the full-attention group, one from the sliding
    # window group, and two blocks in one event.
    [BlockRemoved(block_hashes=[h("a2")], medium="GPU", group_idx=0),
     BlockRemoved(block_hashes=[h("a0")], medium="GPU", group_idx=1),
     BlockRemoved(block_hashes=[h("s1"), h("s0")], medium="GPU", group_idx=0)],
    [AllBlocksCleared()],
]


def main() -> None:
    out = bytearray()
    for seq, events in enumerate(batches):
        batch = KVEventBatch(ts=1792500000.0 + seq / 10, events=events, data_parallel_rank=0)
        out += recording_record(b"", seq, encode(batch))
    OUT.write_bytes(out)
    print(f"wrote {OUT} ({len(batches)} batches, {len(out)} bytes)")


if __name__ == "__main__":
    main()
