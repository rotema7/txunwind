"""Deterministic canonical JSON hashing for idempotency keys and loop detection."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import datetime
from enum import Enum
from typing import Any


def _json_default(obj: Any) -> Any:
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, set | frozenset):
        return sorted(obj, key=repr)
    return str(obj)


def _normalize_for_json(value: Any) -> Any:
    """Normalize mappings with non-string keys so sort_keys=True never raises TypeError."""
    if isinstance(value, Mapping):
        if all(isinstance(k, str) for k in value):
            # Fast path when all keys are already strings; still normalize nested containers.
            out: dict[str, Any] = {}
            changed = False
            for k, v in value.items():
                nv = _normalize_for_json(v)
                if nv is not v:
                    changed = True
                out[k] = nv
            return out if changed or not isinstance(value, dict) else value
        return {str(k): _normalize_for_json(v) for k, v in value.items()}
    if isinstance(value, list):
        items = [_normalize_for_json(item) for item in value]
        return items
    if isinstance(value, tuple):
        return [_normalize_for_json(item) for item in value]
    return value


def canonical_json(data: Any) -> str:
    """Serialize arbitrary JSON-compatible data to a canonical deterministic string.

    Raises:
        ValueError: If data contains non-JSON-compliant floats (NaN, Infinity, -Infinity).
    """
    normalized = _normalize_for_json(data)
    return json.dumps(
        normalized,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
        default=_json_default,
    )


def compute_idempotency_key(
    tx_id: str,
    step_index: int,
    tool_name: str,
    args: Mapping[str, Any],
    *,
    step_key: str | None = None,
) -> str:
    """Compute a deterministic SHA-256 idempotency key for a specific transaction step.

    When ``step_key`` is provided, the key uniquely identifies ``(tx_id, tool_name, step_key)``
    with structured JSON fields (avoiding delimiter collisions and allowing conflict checks
    against ``call_fingerprint`` when the same ``step_key`` is reused with different args).
    """
    if step_key is not None:
        payload = canonical_json(
            {
                "tx_id": tx_id,
                "step_key": step_key,
                "tool": tool_name,
            }
        )
    else:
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


def compute_fingerprint_from_canonical(
    tx_id: str,
    tool_name: str,
    canonical_args: str,
) -> str:
    """Compute call_fingerprint reusing an already-serialized canonical args string."""
    tx_json = json.dumps(tx_id, ensure_ascii=True)
    tool_json = json.dumps(tool_name, ensure_ascii=True)
    fp_payload = f'{{"args":{canonical_args},"tool":{tool_json},"tx_id":{tx_json}}}'
    return hashlib.sha256(fp_payload.encode("utf-8")).hexdigest()


def compute_idempotency_key_from_canonical(
    tx_id: str,
    step_index: int,
    tool_name: str,
    canonical_args: str,
) -> str:
    """Compute step idempotency_key reusing an already-serialized canonical args string."""
    tx_json = json.dumps(tx_id, ensure_ascii=True)
    tool_json = json.dumps(tool_name, ensure_ascii=True)
    ik_payload = f'{{"args":{canonical_args},"step_index":{step_index},"tool":{tool_json},"tx_id":{tx_json}}}'
    return hashlib.sha256(ik_payload.encode("utf-8")).hexdigest()


def compute_step_hashes(
    tx_id: str,
    step_index: int,
    tool_name: str,
    args: Mapping[str, Any],
) -> tuple[str, str]:
    """Compute (call_fingerprint, idempotency_key) serializing ``args`` only once."""
    canonical_args = canonical_json(dict(args))
    return (
        compute_fingerprint_from_canonical(tx_id, tool_name, canonical_args),
        compute_idempotency_key_from_canonical(tx_id, step_index, tool_name, canonical_args),
    )
