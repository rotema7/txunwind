"""Unit tests for deterministic canonical JSON and idempotency hashing."""

from __future__ import annotations

import pytest

from txunwind.idempotency import (
    canonical_json,
    compute_call_fingerprint,
    compute_idempotency_key,
    compute_step_hashes,
)


def test_canonical_json_is_key_order_independent() -> None:
    a = canonical_json({"b": 2, "a": {"y": 1, "x": 0}})
    b = canonical_json({"a": {"x": 0, "y": 1}, "b": 2})
    assert a == b == '{"a":{"x":0,"y":1},"b":2}'


def test_idempotency_key_and_fingerprint_determinism() -> None:
    k1 = compute_idempotency_key("tx_1", 1, "crm.update", {"b": 2, "a": 1})
    k2 = compute_idempotency_key("tx_1", 1, "crm.update", {"a": 1, "b": 2})
    k3 = compute_idempotency_key("tx_1", 2, "crm.update", {"a": 1, "b": 2})

    assert k1 == k2
    assert k1 != k3
    assert len(k1) == 64

    fp1 = compute_call_fingerprint("tx_1", "crm.update", {"b": 2, "a": 1})
    fp2 = compute_call_fingerprint("tx_1", "crm.update", {"a": 1, "b": 2})
    fp3 = compute_call_fingerprint("tx_2", "crm.update", {"a": 1, "b": 2})
    assert fp1 == fp2
    assert fp1 != fp3


def test_canonical_json_rejects_nan_and_handles_mixed_keys() -> None:
    assert canonical_json({1: "a", "b": 2}) == '{"1":"a","b":2}'
    with pytest.raises(ValueError, match="Out of range float"):
        canonical_json({"x": float("nan")})
    with pytest.raises(ValueError, match="Out of range float"):
        canonical_json({"x": float("inf")})


def test_compute_step_hashes_and_structured_step_key() -> None:
    fp, ik = compute_step_hashes("tx_1", 3, "crm.update", {"b": 2, "a": 1})
    assert fp == compute_call_fingerprint("tx_1", "crm.update", {"a": 1, "b": 2})
    assert ik == compute_idempotency_key("tx_1", 3, "crm.update", {"a": 1, "b": 2})

    # Structured step_key avoids delimiter collisions between tool name and step_key
    sk1 = compute_idempotency_key("tx_1", 0, "a#b", {}, step_key="c")
    sk2 = compute_idempotency_key("tx_1", 0, "a", {}, step_key="b#c")
    assert sk1 != sk2
