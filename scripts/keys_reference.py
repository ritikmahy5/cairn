#!/usr/bin/env python3
"""Reference implementation of Cairn's namespace IDs and block keys.

This is a second, independent implementation of the byte layout used by the
Go package internal/keys. It writes golden vectors that the Go tests check, so
a change to the layout in either implementation is caught.

Layout:
    canonical(ns) = for each field in declaration order: LE32(len(b)) || b
                    fields: model_id, model_revision, kv_layout (UTF-8),
                            block_size (LE32), lora_id (UTF-8), tenant_salt (bytes)
    ns_id         = LE64 read of SHA-256(canonical(ns))[0:8]
    key[i]        = SHA-256("cairn/v1/block" || LE64(ns_id) || key[i-1]
                            || LE32(len(tokens)) || LE32(t) for t in tokens
                            || LE32(len(extra)) || extra)[0:16]
    key[-1]       = 16 zero bytes

Only the standard library is used.

Usage:
    keys_reference.py --out testdata/synthetic_key_vectors.json
    keys_reference.py --check testdata/synthetic_key_vectors.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import struct
import sys

BLOCK_DOMAIN = b"cairn/v1/block"
KEY_SIZE = 16


def le32(n: int) -> bytes:
    return struct.pack("<I", n)


def le64(n: int) -> bytes:
    return struct.pack("<Q", n)


def canonical_namespace(ns: dict) -> bytes:
    fields = [
        ns["model_id"].encode("utf-8"),
        ns["model_revision"].encode("utf-8"),
        ns["kv_layout"].encode("utf-8"),
        le32(ns["block_size"]),
        ns["lora_id"].encode("utf-8"),
        bytes.fromhex(ns["tenant_salt_hex"]),
    ]
    return b"".join(le32(len(f)) + f for f in fields)


def namespace_id(ns: dict) -> int:
    digest = hashlib.sha256(canonical_namespace(ns)).digest()
    return struct.unpack("<Q", digest[:8])[0]


def block_key(ns_id: int, parent: bytes, tokens: list[int], extra: bytes) -> bytes:
    assert len(parent) == KEY_SIZE
    h = hashlib.sha256()
    h.update(BLOCK_DOMAIN)
    h.update(le64(ns_id))
    h.update(parent)
    h.update(le32(len(tokens)))
    for t in tokens:
        h.update(le32(t))
    h.update(le32(len(extra)))
    h.update(extra)
    return h.digest()[:KEY_SIZE]


def chain(ns_id: int, block_size: int, tokens: list[int], extras: list[bytes] | None) -> list[bytes]:
    """Keys of every full block; a trailing partial block gets none."""
    n = len(tokens) // block_size
    if extras is not None:
        assert len(extras) == n, "one extra per full block"
    keys = []
    parent = bytes(KEY_SIZE)
    for i in range(n):
        extra = extras[i] if extras is not None else b""
        parent = block_key(ns_id, parent, tokens[i * block_size:(i + 1) * block_size], extra)
        keys.append(parent)
    return keys


def synthetic_tokens(seed: str, n: int) -> list[int]:
    """Deterministic token IDs spread over the full uint32 range."""
    out = []
    for i in range(n):
        digest = hashlib.sha256(f"{seed}/{i}".encode()).digest()
        out.append(struct.unpack("<I", digest[:4])[0])
    return out


NAMESPACES = [
    {"name": "sim", "model_id": "sim-8b", "model_revision": "v0", "kv_layout": "bf16",
     "block_size": 16, "lora_id": "", "tenant_salt_hex": ""},
    {"name": "hf-model", "model_id": "meta-llama/Llama-3.1-8B-Instruct",
     "model_revision": "0e9e39f249a16976918f6564b8830bc894c89659", "kv_layout": "bf16/tp1",
     "block_size": 16, "lora_id": "", "tenant_salt_hex": ""},
    # Non-ASCII adapter name and a salt containing zero bytes.
    {"name": "tenant-lora", "model_id": "sim-8b", "model_revision": "v0", "kv_layout": "fp8_e4m3/tp2",
     "block_size": 16, "lora_id": "adapter-λ", "tenant_salt_hex": "00ff10000001"},
    # Field-boundary pair: must not collide thanks to the length prefixes.
    {"name": "boundary-a", "model_id": "ab", "model_revision": "c", "kv_layout": "bf16",
     "block_size": 4, "lora_id": "", "tenant_salt_hex": ""},
    {"name": "boundary-b", "model_id": "a", "model_revision": "bc", "kv_layout": "bf16",
     "block_size": 4, "lora_id": "", "tenant_salt_hex": ""},
    # Every string empty; block size 1.
    {"name": "empty-strings", "model_id": "", "model_revision": "", "kv_layout": "",
     "block_size": 1, "lora_id": "", "tenant_salt_hex": ""},
]

EDGE_TOKENS = [0, 1, 2, 0x7FFFFFFF, 0x80000000, 0xFFFFFFFE, 0xFFFFFFFF, 0, 0xFFFFFFFF,
               12345, 0, 0, 0, 0, 0, 0]


def chain_cases() -> list[dict]:
    cases = []

    def add(name, ns_name, toks, extras=None):
        cases.append({"name": name, "namespace": ns_name, "tokens": toks,
                      "extras_hex": None if extras is None else [e.hex() for e in extras]})

    add("empty", "sim", [])
    add("shorter-than-a-block", "sim", synthetic_tokens("short", 15))
    add("one-block", "sim", synthetic_tokens("one", 16))
    add("three-blocks-and-partial", "sim", synthetic_tokens("three", 3 * 16 + 7))
    add("edge-token-values", "sim", EDGE_TOKENS * 2)
    add("long-64-blocks", "sim", synthetic_tokens("long", 64 * 16))
    add("same-tokens-hf-model", "hf-model", synthetic_tokens("three", 3 * 16 + 7))
    add("same-tokens-tenant-lora", "tenant-lora", synthetic_tokens("three", 3 * 16 + 7))
    add("multimodal-extras", "sim", synthetic_tokens("mm", 3 * 16),
        [b"", bytes.fromhex("aa" * 32), b"image:0001"])
    add("boundary-a", "boundary-a", synthetic_tokens("boundary", 8))
    add("boundary-b", "boundary-b", synthetic_tokens("boundary", 8))
    add("block-size-one", "empty-strings", synthetic_tokens("unit", 5))
    return cases


def build_vectors() -> dict:
    namespaces = []
    by_name = {}
    for ns in NAMESPACES:
        entry = dict(ns)
        entry["canonical_hex"] = canonical_namespace(ns).hex()
        # Decimal string: JSON numbers above 2^53 are not portable.
        entry["namespace_id"] = str(namespace_id(ns))
        namespaces.append(entry)
        by_name[ns["name"]] = ns

    chains = []
    for case in chain_cases():
        ns = by_name[case["namespace"]]
        extras = None if case["extras_hex"] is None else [bytes.fromhex(e) for e in case["extras_hex"]]
        keys = chain(namespace_id(ns), ns["block_size"], case["tokens"], extras)
        chains.append({**case, "keys": [k.hex() for k in keys]})

    return {
        "description": "Golden vectors for Cairn namespace IDs and block keys. "
                       "Generated by scripts/keys_reference.py; do not edit by hand.",
        "hash": "sha256",
        "block_domain": BLOCK_DOMAIN.decode(),
        "namespaces": namespaces,
        "chains": chains,
    }


def render(vectors: dict) -> str:
    return json.dumps(vectors, indent=1, ensure_ascii=True) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--out", help="write the vectors to this path")
    group.add_argument("--check", help="fail if this file differs from freshly generated vectors")
    args = parser.parse_args()

    text = render(build_vectors())
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(text)
        return 0
    try:
        with open(args.check, encoding="utf-8") as f:
            current = f.read()
    except FileNotFoundError:
        print(f"keys_reference: {args.check} does not exist; generate it with --out", file=sys.stderr)
        return 1
    if current != text:
        print(f"keys_reference: {args.check} is out of date with scripts/keys_reference.py; "
              f"regenerate it with --out", file=sys.stderr)
        return 1
    print(f"keys_reference: {args.check} matches the reference implementation")
    return 0


if __name__ == "__main__":
    sys.exit(main())
