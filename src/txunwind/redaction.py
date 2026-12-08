"""Secret and PII redaction filter applied before writing to WAL or CLI output."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from txunwind.models import RedactionPolicy

_SENSITIVE_SUFFIXES: tuple[str, ...] = (
    "_password",
    "_passwd",
    "_secret",
    "_token",
    "_api_key",
    "_apikey",
    "_private_key",
    "_signing_key",
    "_auth",
    "_cookie",
    "_credential",
    "_credentials",
)


def _normalize_key(key: str) -> str:
    """Convert camelCase / kebab-case keys to lowercase snake_case for matching."""
    step1 = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", key)
    return step1.replace("-", "_").strip().lower()


class Redactor:
    """Configurable recursive redactor for structured tool payloads and free-form text."""

    def __init__(self, policy: RedactionPolicy | None = None) -> None:
        self.policy = policy or RedactionPolicy()
        self._exact_keys = {_normalize_key(k) for k in self.policy.redact_keys}
        self._patterns = [re.compile(pattern) for pattern in self.policy.redact_patterns]

    def is_sensitive_key(self, key: str) -> bool:
        """Return True if a mapping key name matches a configured secret/PII rule."""
        normalized = _normalize_key(key)
        if normalized in self._exact_keys:
            return True
        return any(normalized.endswith(suffix) for suffix in _SENSITIVE_SUFFIXES)

    def redact_text(self, text: str) -> tuple[str, bool]:
        """Apply regex value redaction patterns to a string."""
        if not self.policy.enabled or not text:
            return text, False
        changed = False
        result = text
        for pattern in self._patterns:
            updated, count = pattern.subn(self.policy.replacement, result)
            if count > 0:
                changed = True
                result = updated
        return result, changed

    def redact_value(self, value: Any, path: str = "$") -> tuple[Any, list[str]]:
        """Recursively sanitize dicts, lists, and strings, returning (sanitized, redacted_paths)."""
        if not self.policy.enabled:
            return value, []

        redacted_paths: list[str] = []
        sanitized = self._walk(value, path, redacted_paths)
        return sanitized, redacted_paths

    def redact_dict(
        self, data: Mapping[str, Any], path: str = "$"
    ) -> tuple[dict[str, Any], list[str]]:
        """Sanitize a mapping and return a plain dict plus list of redacted paths."""
        sanitized, paths = self.redact_value(dict(data), path)
        return dict(sanitized), paths

    def _walk(self, value: Any, path: str, redacted_paths: list[str]) -> Any:
        if isinstance(value, Mapping):
            out: dict[str, Any] = {}
            for raw_key, item in value.items():
                key = str(raw_key)
                child_path = f"{path}.{key}"
                if self.is_sensitive_key(key) and item is not None:
                    out[key] = self.policy.replacement
                    redacted_paths.append(child_path)
                else:
                    out[key] = self._walk(item, child_path, redacted_paths)
            return out

        if isinstance(value, list):
            return [
                self._walk(item, f"{path}[{idx}]", redacted_paths) for idx, item in enumerate(value)
            ]

        if isinstance(value, tuple):
            return [
                self._walk(item, f"{path}[{idx}]", redacted_paths) for idx, item in enumerate(value)
            ]

        if isinstance(value, str):
            cleaned, changed = self.redact_text(value)
            if changed:
                redacted_paths.append(path)
            return cleaned

        return value
