"""Unit tests for deterministic canonical JSON and idempotency hashing."""

from __future__ import annotations

from txunwind.idempotency import (
    canonical_json,
    compute_call_fingerprint,
    compute_idempotency_key,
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
