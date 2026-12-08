"""Deterministic canonical JSON hashing for idempotency keys and loop detection."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from enum import Enum
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Mapping


def _json_default(obj: Any) -> Any:
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, set | frozenset):
        return sorted(obj, key=repr)
    return str(obj)


def canonical_json(data: Any) -> str:
    """Serialize arbitrary JSON-compatible data to a canonical deterministic string."""
    return json.dumps(
        data,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        default=_json_default,
    )


def compute_idempotency_key(
    tx_id: str,
    step_index: int,
    tool_name: str,
    args: Mapping[str, Any],
) -> str:
    """Compute a deterministic SHA-256 idempotency key for a specific transaction step."""
    payload = canonical_json(
        {
            "tx_id": tx_id,
            "step_index": step_index,
            "tool": tool_name,
            "args": dict(args),
        }
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def compute_call_fingerprint(
    tx_id: str,
    tool_name: str,
    args: Mapping[str, Any],
) -> str:
    """Compute a step-index-independent fingerprint for within-transaction loop deduplication."""
    payload = canonical_json(
        {
            "tx_id": tx_id,
            "tool": tool_name,
            "args": dict(args),
        }
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
