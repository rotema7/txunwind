"""Secret and PII redaction filter applied before writing to WAL or CLI output."""

from __future__ import annotations

import dataclasses
import re
from collections.abc import Mapping
from typing import Any

from pydantic import BaseModel

from txunwind.models import DEFAULT_REDACT_PATTERNS, RedactionPolicy

_CAMEL_RE = re.compile(r"([a-z0-9])([A-Z])")
_LEADING_FLAGS_RE = re.compile(r"^\(\?([aiLmsux]+)\)")
_MAX_KEY_CACHE = 4096


def _normalize_key(key: str) -> str:
    """Convert camelCase / kebab-case keys to lowercase snake_case for matching."""
    step1 = _CAMEL_RE.sub(r"\1_\2", key)
    return step1.replace("-", "_").strip().lower()


def _scope_pattern(pattern: str) -> str:
    """Wrap a regex pattern so leading global flags become locally scoped."""
    match = _LEADING_FLAGS_RE.match(pattern)
    if match:
        flags = match.group(1)
        body = pattern[match.end() :]
        return f"(?{flags}:{body})"
    return f"(?:{pattern})"


class Redactor:
    """Configurable recursive redactor for structured tool payloads and free-form text."""

    def __init__(self, policy: RedactionPolicy | None = None) -> None:
        self.policy = policy or RedactionPolicy()
        self._exact_keys = frozenset(_normalize_key(k) for k in self.policy.redact_keys)
        self._allowlist_keys = frozenset(_normalize_key(k) for k in self.policy.allowlist_keys)
        self._suffixes = tuple(_normalize_key(s) for s in self.policy.redact_suffixes)
        self._patterns = [re.compile(pattern) for pattern in self.policy.redact_patterns]
        self._combined_pattern: re.Pattern[str] | None = self._build_combined_pattern(
            self.policy.redact_patterns
        )
        self._key_cache: dict[str, bool] = {}
        # Safe min-length shortcut only when using the built-in default patterns
        # (shortest possible default match is `x://a:b@h` >= 8 chars).
        self._min_pattern_len = (
            8 if tuple(self.policy.redact_patterns) == DEFAULT_REDACT_PATTERNS else 0
        )

    @staticmethod
    def _build_combined_pattern(patterns: list[str]) -> re.Pattern[str] | None:
        if not patterns:
            return None
        try:
            combined = "|".join(_scope_pattern(p) for p in patterns)
            return re.compile(combined)
        except re.error:
            # Fall back to sequential execution if custom patterns contain backreferences
            # or mid-pattern global flags that cannot be safely alternated.
            return None

    def is_sensitive_key(self, key: str) -> bool:
        """Return True if a mapping key name matches a configured secret/PII rule."""
        cached = self._key_cache.get(key)
        if cached is not None:
            return cached

        normalized = _normalize_key(key)
        if normalized in self._exact_keys:
            result = True
        elif normalized in self._allowlist_keys:
            result = False
        elif self._suffixes:
            result = normalized.endswith(self._suffixes)
        else:
            result = False

        if len(self._key_cache) >= _MAX_KEY_CACHE:
            self._key_cache.clear()
        self._key_cache[key] = result
        return result

    def redact_text(self, text: str) -> tuple[str, bool]:
        """Apply regex value redaction patterns to a string."""
        if not self.policy.enabled or not text:
            return text, False
        if self._min_pattern_len and len(text) < self._min_pattern_len:
            return text, False

        if self._combined_pattern is not None:
            updated, count = self._combined_pattern.subn(self.policy.replacement, text)
            return updated, count > 0

        if not self._patterns:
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
                key = raw_key if isinstance(raw_key, str) else str(raw_key)
                child_path = f"{path}.{key}"
                if (
                    self.is_sensitive_key(key)
                    and item is not None
                    and not isinstance(item, bool)
                    and item != ""
                ):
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

        if isinstance(value, (set, frozenset)):
            return [
                self._walk(item, f"{path}[{idx}]", redacted_paths)
                for idx, item in enumerate(sorted(value, key=repr))
            ]

        if isinstance(value, str):
            cleaned, changed = self.redact_text(value)
            if changed:
                redacted_paths.append(path)
            return cleaned

        if isinstance(value, (bytes, bytearray)):
            decoded = bytes(value).decode("utf-8", errors="replace")
            cleaned, changed = self.redact_text(decoded)
            if changed:
                redacted_paths.append(path)
                return cleaned
            return decoded

        if isinstance(value, BaseModel):
            return self._walk(value.model_dump(), path, redacted_paths)

        if dataclasses.is_dataclass(value) and not isinstance(value, type):
            return self._walk(dataclasses.asdict(value), path, redacted_paths)

        if value is None or isinstance(value, (bool, int, float)):
            return value

        # Catch secrets inside string representations of arbitrary objects before JSON serialization.
        text_repr = str(value)
        cleaned, changed = self.redact_text(text_repr)
        if changed:
            redacted_paths.append(path)
            return cleaned
        return value
