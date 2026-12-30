"""Synthetic prefix-cache workload. Only opaque test tensors, never model or user data."""

import hashlib
import json


BLOCK_TOKENS = 64
BLOCK_BYTES = 1024 * 1024
MAX_BLOCKS = 8
PROFILE = {
    "tenant": "tenant-a", "model_revision": "fixture@1", "tokenizer_revision": "fixture@2",
    "adapter": "base", "kv_layout": "layer-major-v1", "dtype": "bf16",
    "tp_world": 2, "tp_rank": 0, "position_scheme": "rope-default",
    "tokens_per_block": BLOCK_TOKENS, "bytes_per_block": BLOCK_BYTES,
}


def identity(value):
    encoded = json.dumps(value, separators=(",", ":"), sort_keys=True).encode()
    return hashlib.sha256(encoded).hexdigest()


def block_keys(profile, tokens):
    """A changed prefix invalidates every dependent block, even if later tokens match."""
    count = len(tokens) // BLOCK_TOKENS
    if count > MAX_BLOCKS:
        raise ValueError("fixture exceeds the bounded prefix window")
    parent = identity(profile)
    keys = []
    for index in range(count):
        start = index * BLOCK_TOKENS
        parent = identity([parent, index, tokens[start:start + BLOCK_TOKENS]])
        keys.append("kv/" + parent)
    return keys


def tensor(key):
    return hashlib.shake_256(("fixture:" + key).encode()).digest(BLOCK_BYTES)


def reuse(profile, tokens, manifest, fetch):
    """Return verified contiguous blocks only. An I/O or integrity failure is not a hit."""
    if manifest.get("profile") != identity(profile):
        return []
    entries = manifest["blocks"]
    if not isinstance(entries, list) or len(entries) > MAX_BLOCKS:
        raise ValueError("invalid manifest size")
    hits = []
    for key, entry in zip(block_keys(profile, tokens), entries):
        if entry["key"] != key:
            break
        version = entry["version"]
        if not isinstance(version, str) or not version or version == "null" or len(version) > 128:
            raise ValueError("expected an immutable version")
        payload = fetch(key, version)
        if payload is None:
            break
        if len(payload) != BLOCK_BYTES or hashlib.sha256(payload).hexdigest() != entry["sha256"]:
            raise ValueError("invalid cache block")
        hits.append(payload)
    return hits
