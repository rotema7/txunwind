"""Unit tests for secret and PII redaction."""

from __future__ import annotations

from dataclasses import dataclass

import pytest
from pydantic import BaseModel, ValidationError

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
    cleaned, paths = custom.redact_dict(
        {
            "customer_email": "a@b.com",
            "memo": "Ref CUST-123456",
            "page_token": "p2",
            "require_auth": False,
        }
    )
    assert cleaned == {
        "customer_email": "<MASKED>",
        "memo": "Ref <MASKED>",
        "page_token": "p2",
        "require_auth": False,
    }
    assert len(paths) == 2

    disabled = Redactor(RedactionPolicy(enabled=False))
    raw = {"api_key": "raw"}
    out, out_paths = disabled.redact_dict(raw)
    assert out == raw
    assert out_paths == []


def test_redaction_no_false_positives_on_prose_pagination_and_booleans() -> None:
    redactor = Redactor()
    payload = {
        "body": "I am the bearer of good news. Follow the basic setup instructions.",
        "page_token": "cursor_page_2",
        "next_page_token": "np_42",
        "require_auth": False,
        "has_password": True,
        "api_key": "",
    }
    cleaned, paths = redactor.redact_dict(payload)
    assert cleaned == payload
    assert paths == []

    # Embedded secrets inside allowlisted keys must STILL be redacted by pattern!
    leaky, leaky_paths = redactor.redact_dict({"page_token": "sk_live_1234567890abcdef1234"})
    assert leaky["page_token"] == "[REDACTED]"
    assert leaky_paths == ["$.page_token"]


def test_redaction_catches_basic_urls_classic_openai_whsec_hyphen_jwt_and_objects() -> None:
    class CredModel(BaseModel):
        id: str
        api_key: str

    @dataclass
    class CredDC:
        url: str

    class CustomObj:
        def __str__(self) -> str:
            return "secret=sk_live_1234567890abcdef1234"

    redactor = Redactor()
    cases = {
        "basic": "Authorization: Basic dXNlcjpwYXNz",
        "url": "postgres://admin:SuperSecret123@db.internal/prod",
        "openai": "sk-1234567890abcdefghijklmnopqrstuvwxyz123456789012",
        "whsec": "whsec_1234567890abcdefghijklmnop",
        "jwt_hyphen": "eyJaaaaaaaaaa.bbbbbbbbbb.123456789-",
    }
    for name, text in cases.items():
        cleaned, changed = redactor.redact_text(text)
        assert changed is True, f"Expected {name} to be redacted, got {cleaned!r}"
        assert "[REDACTED]" in cleaned

    # Hostname preserved for URL credential redaction
    url_clean, _ = redactor.redact_text(cases["url"])
    assert url_clean == "postgres://[REDACTED]@db.internal/prod"

    # Non-dict / non-str containers (bytes, set, BaseModel, dataclass, arbitrary object)
    structured, paths = redactor.redact_dict(
        {
            "raw_bytes": b"sk_live_1234567890abcdef1234",
            "tag_set": {"sk_live_1234567890abcdef1234"},
            "model": CredModel(id="1", api_key="sk_live_1234567890abcdef1234"),
            "dc": CredDC(url="https://u:p@example.com/v1"),
            "obj": CustomObj(),
        }
    )
    assert "sk_live_" not in str(structured)
    assert "u:p" not in str(structured)
    assert len(paths) == 5


def test_invalid_redact_pattern_rejected_by_policy_validation() -> None:
    with pytest.raises(ValidationError, match="Invalid regex"):
        RedactionPolicy(redact_patterns=["[unclosed"])
