"""vLLM's KV-cache event types, as published by vLLM v0.32.0.

The classes below copy the msgspec definitions from vLLM's
vllm/distributed/kv_events.py at tag v0.32.0 (commit 5df63a7203cd,
Apache-2.0, Copyright contributors to the vLLM project), without the
methods, so that synthetic event streams are encoded exactly as vLLM encodes
them: a batch is a msgpack array [ts, events, data_parallel_rank]; each event
is a map tagged with its class name under "type"; fields left at their
default value are omitted.

Used by make_vllm_fixture.py and vllm_fake_publisher.py. A stream recorded
from a real vLLM needs none of this: record_vllm_events.py saves the raw
frames.
"""

from typing import Any

import msgspec

ExternalBlockHash = bytes | int


class EventBatch(msgspec.Struct, array_like=True, omit_defaults=True, gc=False):
    ts: float
    events: list[Any]
    data_parallel_rank: int | None = None


class KVCacheEvent(msgspec.Struct, omit_defaults=True, gc=False, tag=True):
    pass


class BlockStored(KVCacheEvent):
    block_hashes: list[ExternalBlockHash]
    parent_block_hash: ExternalBlockHash | None
    token_ids: list[int]
    block_size: int
    lora_id: int | None
    medium: str | None
    lora_name: str | None
    extra_keys: list[tuple[Any, ...] | None] | None = None
    group_idx: int | None = None
    kv_cache_spec_kind: str | None = None
    kv_cache_spec_sliding_window: int | None = None
    locality: str | None = None
    ownership: str | None = None
    session_id: str | None = None


class BlockRemoved(KVCacheEvent):
    block_hashes: list[ExternalBlockHash]
    medium: str | None
    group_idx: int | None = None
    locality: str | None = None
    ownership: str | None = None


class AllBlocksCleared(KVCacheEvent):
    pass


class KVEventBatch(EventBatch):
    events: list[BlockStored | BlockRemoved | AllBlocksCleared]


def encode(batch: KVEventBatch) -> bytes:
    """Encodes a batch the way vLLM's ZmqEventPublisher does."""
    return msgspec.msgpack.Encoder().encode(batch)


def recording_record(topic: bytes, seq: int, payload: bytes) -> bytes:
    """One message of a recording: a msgpack array of the three frames vLLM
    sends (topic, 8-byte big-endian sequence number, payload), all as bin."""
    return msgspec.msgpack.encode([topic, seq.to_bytes(8, "big"), payload])
