"""Unit tests for secret and PII redaction."""

from __future__ import annotations

from txunwind.models import RedactionPolicy
from txunwind.redaction import Redactor


def test_redacts_sensitive_keys_and_preserves_benign_llm_token_counts() -> None:
    redactor = Redactor()
    payload = {
        "deal_id": "deal_1",
        "api_key": "super-secret-value",
        "clientSecret": "also-secret",
        "headers": {"Authorization": "Bearer abcdef123456"},
        "usage": {"prompt_tokens": 120, "completion_tokens": 45, "tokens_used": 165},
    }
    cleaned, paths = redactor.redact_dict(payload)
    assert cleaned["deal_id"] == "deal_1"
    assert cleaned["api_key"] == "[REDACTED]"
    assert cleaned["clientSecret"] == "[REDACTED]"
    assert cleaned["headers"]["Authorization"] == "[REDACTED]"
    # Benign numeric LLM token counts must NOT be falsely redacted
    assert cleaned["usage"] == {"prompt_tokens": 120, "completion_tokens": 45, "tokens_used": 165}
    assert "$.api_key" in paths
    assert "$.clientSecret" in paths
    assert "$.headers.Authorization" in paths


def test_redacts_secret_patterns_embedded_in_strings() -> None:
    redactor = Redactor()
    payload = {
        "body": "Use Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abc123def456 or sk_live_1234567890abcdef1234",
        "note": "ghp_1234567890abcdefghijklmno",
        "llm_key": "sk-or-v1-aaaaaaaaaaaaaaaaaaaaaaaaaaaa and sk-proj-bbbbbbbbbbbbbbbbbbbbbbbb",
    }
    cleaned, paths = redactor.redact_dict(payload)
    assert "sk_live_" not in cleaned["body"]
    assert "eyJhbGci" not in cleaned["body"]
    assert "ghp_" not in cleaned["note"]
    assert "sk-or-v1-" not in cleaned["llm_key"]
    assert "sk-proj-" not in cleaned["llm_key"]
    assert "$.body" in paths
    assert "$.note" in paths
    assert "$.llm_key" in paths


def test_custom_redaction_policy_and_disable_flag() -> None:
    custom = Redactor(
        RedactionPolicy(
            redact_keys=["customer_email"],
            redact_patterns=[r"CUST-\d{6}"],
            replacement="<MASKED>",
        )
    )
    cleaned, paths = custom.redact_dict({"customer_email": "a@b.com", "memo": "Ref CUST-123456"})
    assert cleaned == {"customer_email": "<MASKED>", "memo": "Ref <MASKED>"}
    assert len(paths) == 2

    disabled = Redactor(RedactionPolicy(enabled=False))
    raw = {"api_key": "raw"}
    out, out_paths = disabled.redact_dict(raw)
    assert out == raw
    assert out_paths == []
