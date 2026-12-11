"""Identifier generation and idempotency-key derivation.

Internal identifiers are UUIDv7 (RFC 9562): time-ordered, so B-tree indexes on primary keys
stay append-mostly and identifiers sort roughly by creation time in logs.

Idempotency keys are *derived*, never random: the same semantic operation must always
produce the same key, across process restarts, Temporal activity retries, and workflow
replays. ``derive_key`` is the only sanctioned constructor.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
import uuid
from collections.abc import Mapping, Sequence

_KEY_SEPARATOR = "/"
_MAX_PLAIN_KEY = 200


def new_uuid7(*, unix_ms: int | None = None, rand: bytes | None = None) -> uuid.UUID:
    """Return a UUIDv7. ``unix_ms``/``rand`` exist for deterministic tests."""
    ms = int(time.time() * 1000) if unix_ms is None else unix_ms
    if not 0 <= ms < (1 << 48):
        raise ValueError("unix_ms out of range for UUIDv7")
    tail = os.urandom(10) if rand is None else rand
    if len(tail) != 10:
        raise ValueError("rand must be exactly 10 bytes")
    value = ms << 80
    value |= 0x7 << 76  # version 7
    value |= (int.from_bytes(tail[0:2], "big") & 0x0FFF) << 64  # rand_a (12 bits)
    value |= 0b10 << 62  # RFC 4122 variant
    value |= int.from_bytes(tail[2:10], "big") & ((1 << 62) - 1)  # rand_b (62 bits)
    return uuid.UUID(int=value)


def new_id() -> str:
    """String form of a fresh UUIDv7, the canonical external representation."""
    return str(new_uuid7())


def _canonical_part(part: object) -> str:
    if isinstance(part, str):
        # Escape the separator so ("a/b", "c") and ("a", "b/c") cannot collide.
        return part.replace("%", "%25").replace(_KEY_SEPARATOR, "%2F")
    if isinstance(part, bool | int):
        return str(int(part)) if isinstance(part, bool) else str(part)
    if isinstance(part, uuid.UUID):
        return str(part)
    if isinstance(part, Mapping | Sequence):
        return hashlib.sha256(canonical_json(part).encode()).hexdigest()[:32]
    raise TypeError(f"unsupported idempotency key part type: {type(part).__name__}")


def canonical_json(value: object) -> str:
    """Deterministic JSON: sorted keys, no insignificant whitespace, UTF-8 preserved."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def derive_key(namespace: str, *parts: object) -> str:
    """Derive a stable idempotency key.

    ``namespace`` names the kind of side effect (e.g. ``"outbox.sms"``,
    ``"pms.create_work_order"``, ``"tool.report_issue"``); ``parts`` identify the semantic
    occurrence (e.g. workflow id + step name + vendor ref + attempt ordinal). Keys longer
    than 200 characters are replaced by ``namespace/sha256``; the mapping is stable.
    """
    if not namespace or _KEY_SEPARATOR in namespace:
        raise ValueError("namespace must be non-empty and must not contain '/'")
    if not parts:
        raise ValueError("derive_key requires at least one part")
    plain = _KEY_SEPARATOR.join([namespace, *(_canonical_part(p) for p in parts)])
    if len(plain) <= _MAX_PLAIN_KEY:
        return plain
    digest = hashlib.sha256(plain.encode()).hexdigest()
    return f"{namespace}{_KEY_SEPARATOR}sha256:{digest}"


def request_hash(payload: object) -> str:
    """Hash of a request body, stored next to an idempotency key to detect key reuse."""
    return hashlib.sha256(canonical_json(payload).encode()).hexdigest()
