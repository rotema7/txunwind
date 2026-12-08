"""Core domain models and state enums for txunwind."""

from __future__ import annotations

import fnmatch
import re
import secrets
import time
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_GLOB_META_CHARS: frozenset[str] = frozenset("*?[")


def is_glob_pattern(pattern: str) -> bool:
    """Return True if pattern contains fnmatch wildcard metacharacters."""
    return any(ch in _GLOB_META_CHARS for ch in pattern)


def validate_tool_pattern(pattern: str, *, context: str = "tool pattern") -> str:
    """Validate a tool name, alias, or glob pattern for manifest safety."""
    if not pattern:
        raise ValueError(f"{context} must be a non-empty string.")
    if any(ch.isspace() for ch in pattern):
        raise ValueError(f"{context} {pattern!r} must not contain whitespace.")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in pattern):
        raise ValueError(f"{context} {pattern!r} must not contain control characters.")

    i = 0
    length = len(pattern)
    while i < length:
        ch = pattern[i]
        if ch == "[":
            j = i + 1
            if j < length and pattern[j] == "!":
                j += 1
            if j >= length:
                raise ValueError(f"Unclosed character class '[' in {context} {pattern!r}.")
            if pattern[j] == "]":
                raise ValueError(f"Empty character class in {context} {pattern!r}.")
            close = pattern.find("]", j)
            if close == -1:
                raise ValueError(f"Unclosed character class '[' in {context} {pattern!r}.")
            chars = pattern[j:close]
            k = 0
            while k < len(chars):
                if k + 2 < len(chars) and chars[k + 1] == "-":
                    if ord(chars[k]) > ord(chars[k + 2]):
                        raise ValueError(
                            f"Invalid character range '{chars[k]}-{chars[k + 2]}' "
                            f"in {context} {pattern!r}."
                        )
                    k += 3
                else:
                    k += 1
            i = close + 1
        elif ch == "]":
            raise ValueError(f"Unmatched ']' in {context} {pattern!r}.")
        else:
            i += 1
    return pattern


def _glob_specificity_rank(
    pattern: str,
    *,
    is_key: bool,
    canonical_tool_name: str,
) -> tuple[int, int, int, int, str, str]:
    """Compute a deterministic sort key (lower is more specific) for a glob pattern."""
    literal_count = 0
    star_count = 0
    question_count = 0
    i = 0
    length = len(pattern)
    while i < length:
        ch = pattern[i]
        if ch == "*":
            star_count += 1
            i += 1
        elif ch == "?":
            question_count += 1
            i += 1
        elif ch == "[":
            j = i + 1
            if j < length and pattern[j] == "!":
                j += 1
            close = pattern.find("]", j)
            if close == -1:
                literal_count += 1
                i += 1
            else:
                i = close + 1
        else:
            literal_count += 1
            i += 1
    return (
        -literal_count,
        star_count,
        question_count,
        0 if is_key else 1,
        pattern,
        canonical_tool_name,
    )


def utc_now() -> datetime:
    """Return a timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def new_id(prefix: str) -> str:
    """Generate a lexicographically time-ordered unique identifier."""
    ts_ms = int(time.time() * 1000)
    rand_hex = secrets.token_hex(6)
    return f"{prefix}_{ts_ms:012x}{rand_hex}"


class ReversibilityTier(StrEnum):
    """Classification of an external tool's side-effect reversibility."""

    READ_ONLY = "read_only"
    REVERSIBLE = "reversible"
    COMPENSATABLE = "compensatable"
    IRREVERSIBLE = "irreversible"


class ExecutionMode(StrEnum):
    """Controls when a tool is executed relative to transaction commit."""

    IMMEDIATE = "immediate"
    DEFER_UNTIL_COMMIT = "defer_until_commit"


class UnclassifiedToolPolicy(StrEnum):
    """Behavior when an agent calls a tool missing from the manifest."""

    DENY = "deny"
    DEFER_IRREVERSIBLE = "defer_irreversible"
    PASSTHROUGH_READ_ONLY = "passthrough_read_only"


class DedupePolicy(StrEnum):
    """Duplicate-call handling within a single transaction."""

    NONE = "none"
    RETURN_CACHED = "return_cached"
    REJECT = "reject"


class TransactionMode(StrEnum):
    """Execution mode for a transaction."""

    NORMAL = "normal"
    DRY_RUN = "dry_run"


class TransactionStatus(StrEnum):
    """Lifecycle states of a transaction."""

    ACTIVE = "active"
    AWAITING_APPROVAL = "awaiting_approval"
    COMMITTING = "committing"
    COMMITTED = "committed"
    COMMIT_FAILED = "commit_failed"
    ROLLING_BACK = "rolling_back"
    ROLLED_BACK = "rolled_back"
    PARTIAL_ROLLBACK = "partial_rollback"


class StepStatus(StrEnum):
    """Lifecycle states of an individual step in the WAL."""

    PENDING = "pending"
    PRE_FETCHING = "pre_fetching"
    EXECUTING = "executing"
    COMPLETED = "completed"
    STAGED = "staged"
    DISCARDED = "discarded"
    FAILED = "failed"
    COMPENSATING = "compensating"
    COMPENSATED = "compensated"
    COMPENSATION_FAILED = "compensation_failed"
    UNKNOWN = "unknown"


class OutboxStatus(StrEnum):
    """Lifecycle states of a deferred irreversible action."""

    STAGED = "staged"
    DISPATCHING = "dispatching"
    DISPATCHED = "dispatched"
    DISCARDED = "discarded"
    FAILED = "failed"


class DLQStatus(StrEnum):
    """Lifecycle states of a Dead Letter Queue item."""

    OPEN = "open"
    RETRIED = "retried"
    RESOLVED = "resolved"
    IGNORED = "ignored"


class TransactionLimits(BaseModel):
    """Guardrail limits enforced per transaction."""

    model_config = ConfigDict(extra="forbid")

    max_steps: int | None = Field(default=50, ge=1)
    max_mutations: int | None = Field(default=25, ge=0)
    max_staged_outbox: int | None = Field(default=20, ge=0)
    timeout_seconds: float | None = Field(default=300.0, gt=0)


class Transaction(BaseModel):
    """Persistent transaction header recorded in the WAL."""

    tx_id: str = Field(default_factory=lambda: new_id("tx"))
    status: TransactionStatus = TransactionStatus.ACTIVE
    mode: TransactionMode = TransactionMode.NORMAL
    session_id: str | None = None
    label: str | None = None
    limits: TransactionLimits = Field(default_factory=TransactionLimits)
    step_count: int = 0
    mutation_count: int = 0
    metadata: dict[str, Any] = Field(default_factory=dict)
    error: str | None = None
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)
    completed_at: datetime | None = None


class Step(BaseModel):
    """Persistent WAL entry for a single tool invocation."""

    step_id: str = Field(default_factory=lambda: new_id("stp"))
    tx_id: str
    step_index: int = Field(ge=1)
    tool_name: str
    tier: ReversibilityTier
    status: StepStatus = StepStatus.PENDING
    idempotency_key: str
    call_fingerprint: str
    input_args: dict[str, Any] = Field(default_factory=dict)
    pre_state: dict[str, Any] | None = None
    output: dict[str, Any] | None = None
    error: str | None = None
    compensation_tool: str | None = None
    compensation_args: dict[str, Any] | None = None
    compensation_output: dict[str, Any] | None = None
    compensation_attempts: int = 0
    redacted_paths: list[str] = Field(default_factory=list)
    started_at: datetime = Field(default_factory=utc_now)
    completed_at: datetime | None = None


class OutboxItem(BaseModel):
    """Deferred irreversible action staged for execution on commit."""

    outbox_id: str = Field(default_factory=lambda: new_id("obx"))
    receipt_id: str = Field(default_factory=lambda: new_id("stg"))
    tx_id: str
    step_id: str
    step_index: int = Field(ge=1)
    tool_name: str
    args: dict[str, Any] = Field(default_factory=dict)
    status: OutboxStatus = OutboxStatus.STAGED
    synthetic_receipt: dict[str, Any] = Field(default_factory=dict)
    execution_output: dict[str, Any] | None = None
    error: str | None = None
    attempts: int = 0
    created_at: datetime = Field(default_factory=utc_now)
    flushed_at: datetime | None = None


class DeadLetterItem(BaseModel):
    """Failed compensating action preserved for alerting and manual recovery."""

    dlq_id: str = Field(default_factory=lambda: new_id("dlq"))
    tx_id: str
    step_id: str
    step_index: int = Field(ge=1)
    original_tool: str
    compensation_tool: str
    compensation_args: dict[str, Any] = Field(default_factory=dict)
    pre_state: dict[str, Any] | None = None
    original_output: dict[str, Any] | None = None
    attempts: int = Field(ge=1)
    last_error: str
    error_history: list[str] = Field(default_factory=list)
    status: DLQStatus = DLQStatus.OPEN
    created_at: datetime = Field(default_factory=utc_now)
    resolved_at: datetime | None = None


class TxEvent(BaseModel):
    """Append-only audit trail event for a transaction."""

    event_id: int | None = None
    tx_id: str
    step_id: str | None = None
    event_type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)


class PreFetchSpec(BaseModel):
    """Hook that fetches pre-mutation state before executing an UPDATE tool."""

    model_config = ConfigDict(extra="forbid")

    tool: str
    arg_mapping: dict[str, Any] = Field(default_factory=dict)
    on_failure: Literal["abort", "continue"] = "abort"

    @field_validator("tool")
    @classmethod
    def _validate_tool(cls, value: str) -> str:
        validate_tool_pattern(value, context="pre_fetch.tool")
        if is_glob_pattern(value):
            raise ValueError(
                f"pre_fetch.tool {value!r} must be a concrete tool name, not a glob pattern."
            )
        return value


class RetryPolicy(BaseModel):
    """Exponential backoff configuration for compensating actions."""

    model_config = ConfigDict(extra="forbid")

    max_attempts: int = Field(default=3, ge=1, le=20)
    base_delay_seconds: float = Field(default=0.25, ge=0.0)
    max_delay_seconds: float = Field(default=10.0, ge=0.0)
    jitter: bool = True


DEFAULT_REDACT_KEYS: tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "token",
    "access_token",
    "refresh_token",
    "id_token",
    "api_key",
    "apikey",
    "client_secret",
    "authorization",
    "auth",
    "cookie",
    "set_cookie",
    "private_key",
    "signing_key",
    "webhook_secret",
    "ssn",
    "card_number",
    "cvv",
    "cvc",
)

DEFAULT_REDACT_SUFFIXES: tuple[str, ...] = (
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

DEFAULT_REDACT_ALLOWLIST_KEYS: tuple[str, ...] = (
    "page_token",
    "next_page_token",
    "prev_page_token",
    "previous_page_token",
    "pagination_token",
    "continuation_token",
    "sync_token",
    "cursor_token",
    "next_token",
    "idempotency_token",
    "design_token",
    "cancel_token",
    "cancellation_token",
)

DEFAULT_REDACT_PATTERNS: tuple[str, ...] = (
    # HTTP Bearer tokens (requires >=10 chars with a digit/symbol, or >=20 token chars,
    # avoiding false positives on English prose like "bearer of good news").
    r"(?i)\bbearer\s+(?:(?=[A-Za-z0-9\-._~+/=]*[0-9\-._~+/=])[A-Za-z0-9\-._~+/]{10,}=*|[A-Za-z0-9\-._~+/]{20,}=*)(?![A-Za-z0-9\-._~+/=])",
    # HTTP Basic auth base64 credentials (avoids matching plain English like "basic setup").
    r"(?:(?i:authorization\s*:\s*basic)|Basic)\s+(?=(?:[A-Za-z0-9+/]*[0-9+/=]|[a-z][A-Za-z0-9+/]*[A-Z]|[A-Z]{2,}[a-z]))[A-Za-z0-9+/]{8,}={0,2}(?![A-Za-z0-9+/=])",
    # URL embedded credentials (redacts user:pass inside scheme://user:pass@host).
    r"(?<=://)[^/\s:@]+:[^/\s@]+(?=@)",
    # Stripe API & webhook keys
    r"\b(?:sk|pk|rk)_(?:live|test)_[A-Za-z0-9]{16,}\b",
    r"\bwhsec_[A-Za-z0-9]{16,}\b",
    # OpenAI / Anthropic / OpenRouter keys (scoped and classic sk-*)
    r"\bsk-(?:(?:or-v1|proj|ant|svcacct)-[A-Za-z0-9\-_]{20,}|[A-Za-z0-9]{32,})(?![A-Za-z0-9_-])",
    # GitHub personal / fine-grained tokens
    r"\bgh[pousr]_[A-Za-z0-9]{20,}\b",
    r"\bgithub_pat_[A-Za-z0-9_]{20,}\b",
    # Slack tokens
    r"\bxox[baprs]-[A-Za-z0-9\-]{10,}(?![A-Za-z0-9_-])",
    # Google API keys
    r"\bAIza[0-9A-Za-z\-_]{35}(?![A-Za-z0-9_-])",
    # AWS access key IDs
    r"\bAKIA[0-9A-Z]{16}\b",
    # JWTs
    r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}(?![A-Za-z0-9_-])",
    # PEM private keys
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----",
)


class RedactionPolicy(BaseModel):
    """Configurable secret and PII redaction rules applied before WAL persistence."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    replacement: str = "[REDACTED]"
    redact_keys: list[str] = Field(default_factory=lambda: list(DEFAULT_REDACT_KEYS))
    redact_suffixes: list[str] = Field(default_factory=lambda: list(DEFAULT_REDACT_SUFFIXES))
    allowlist_keys: list[str] = Field(default_factory=lambda: list(DEFAULT_REDACT_ALLOWLIST_KEYS))
    redact_patterns: list[str] = Field(default_factory=lambda: list(DEFAULT_REDACT_PATTERNS))
    block_outbox_if_redacted: bool = True

    @model_validator(mode="after")
    def _validate_redaction_policy(self) -> RedactionPolicy:
        # When callers explicitly narrow redact_keys without specifying redact_suffixes,
        # do not silently apply built-in suffix rules that contradict their custom key list.
        if (
            "redact_keys" in self.model_fields_set
            and "redact_suffixes" not in self.model_fields_set
        ):
            self.redact_suffixes = []
        for idx, pattern in enumerate(self.redact_patterns):
            try:
                re.compile(pattern)
            except re.error as exc:
                raise ValueError(
                    f"Invalid regex in redaction.redact_patterns[{idx}] ({pattern!r}): {exc}"
                ) from exc
        return self


class ToolPolicy(BaseModel):
    """Declarative transaction rule for a single external tool."""

    model_config = ConfigDict(extra="forbid")

    tier: ReversibilityTier
    aliases: list[str] = Field(default_factory=list)
    execution_mode: ExecutionMode | None = None
    pre_fetch: PreFetchSpec | None = None
    compensate_with: str | None = None
    arg_mapping: dict[str, Any] = Field(default_factory=dict)
    dedupe_within_tx: DedupePolicy = DedupePolicy.NONE
    synthetic_receipt_template: dict[str, Any] | None = None
    description: str | None = None

    @field_validator("aliases")
    @classmethod
    def _validate_aliases(cls, aliases: list[str]) -> list[str]:
        seen: set[str] = set()
        for idx, alias in enumerate(aliases):
            validate_tool_pattern(alias, context=f"aliases[{idx}]")
            if alias in seen:
                raise ValueError(f"Duplicate alias {alias!r} in ToolPolicy.aliases.")
            seen.add(alias)
        return aliases

    @field_validator("compensate_with")
    @classmethod
    def _validate_compensate_with(cls, value: str | None) -> str | None:
        if value is None:
            return None
        validate_tool_pattern(value, context="compensate_with")
        if is_glob_pattern(value):
            raise ValueError(
                f"compensate_with {value!r} must be a concrete tool name, not a glob pattern."
            )
        return value

    @model_validator(mode="after")
    def _validate_policy(self) -> ToolPolicy:
        if self.tier == ReversibilityTier.IRREVERSIBLE:
            if self.execution_mode is None:
                self.execution_mode = ExecutionMode.DEFER_UNTIL_COMMIT
        else:
            if self.execution_mode is None:
                self.execution_mode = ExecutionMode.IMMEDIATE

        if (
            self.tier != ReversibilityTier.IRREVERSIBLE
            and self.execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
        ):
            raise ValueError(
                f"Tool with tier '{self.tier.value}' cannot use execution_mode "
                "'defer_until_commit'; only 'irreversible' tools support Outbox deferral."
            )

        if (
            self.tier in (ReversibilityTier.REVERSIBLE, ReversibilityTier.COMPENSATABLE)
            and not self.compensate_with
        ):
            raise ValueError(f"Tool with tier '{self.tier.value}' must define 'compensate_with'.")
        return self


class SagaManifest(BaseModel):
    """Top-level declarative saga configuration loaded from txunwind.yaml / saga.yaml."""

    model_config = ConfigDict(extra="forbid")

    version: Literal["1"] = "1"
    extends: list[str] = Field(default_factory=list)
    unclassified_policy: UnclassifiedToolPolicy = UnclassifiedToolPolicy.DENY
    defaults: TransactionLimits = Field(default_factory=TransactionLimits)
    retry: RetryPolicy = Field(default_factory=RetryPolicy)
    redaction: RedactionPolicy = Field(default_factory=RedactionPolicy)
    tools: dict[str, ToolPolicy] = Field(default_factory=dict)

    @field_validator("version", mode="before")
    @classmethod
    def _coerce_version(cls, value: Any) -> Any:
        if isinstance(value, int) and not isinstance(value, bool):
            return str(value)
        return value

    @model_validator(mode="after")
    def _validate_tools_and_aliases(self) -> SagaManifest:
        exact_alias_owners: dict[str, str] = {}
        glob_pattern_owners: dict[str, str] = {}

        for tool_name, policy in self.tools.items():
            validate_tool_pattern(tool_name, context=f"tools key {tool_name!r}")
            if is_glob_pattern(tool_name):
                prior = glob_pattern_owners.get(tool_name)
                if prior is not None and prior != tool_name:
                    raise ValueError(
                        f"Duplicate glob pattern {tool_name!r} declared by both "
                        f"'{prior}' and '{tool_name}'."
                    )
                glob_pattern_owners[tool_name] = tool_name

            for alias in policy.aliases:
                if alias == tool_name:
                    continue
                if is_glob_pattern(alias):
                    prior = glob_pattern_owners.get(alias)
                    if prior is not None and prior != tool_name:
                        raise ValueError(
                            f"Duplicate glob pattern {alias!r} declared by both "
                            f"'{prior}' and '{tool_name}'."
                        )
                    glob_pattern_owners[alias] = tool_name
                else:
                    prior = exact_alias_owners.get(alias)
                    if prior is not None and prior != tool_name:
                        raise ValueError(
                            f"Duplicate alias {alias!r} declared by both "
                            f"'{prior}' and '{tool_name}'."
                        )
                    exact_alias_owners[alias] = tool_name
        return self

    def resolve_tool(self, tool_name: str) -> ToolPolicy | None:
        """Look up a tool policy by exact key, exact alias, or most-specific glob pattern.

        Precedence:
            1. Exact key match in ``self.tools``
            2. Exact (non-glob) alias match across ``self.tools``
            3. Most-specific matching glob pattern in ``self.tools`` keys or ``aliases``
               (ranked by longest literal non-wildcard character count with deterministic
               tie-breaking).
        """
        if not tool_name:
            return None

        # 1. Exact key match.
        direct = self.tools.get(tool_name)
        if direct is not None:
            return direct

        # 2. Exact alias match (deterministic tie-break if self.tools was mutated post-validation).
        exact_alias_match: tuple[str, ToolPolicy] | None = None
        for canonical_name, policy in self.tools.items():
            for alias in policy.aliases:
                if not is_glob_pattern(alias) and alias == tool_name:
                    if exact_alias_match is None or canonical_name < exact_alias_match[0]:
                        exact_alias_match = (canonical_name, policy)
                    break
        if exact_alias_match is not None:
            return exact_alias_match[1]

        # 3. Most-specific glob match across tool keys and aliases.
        best_rank: tuple[int, int, int, int, str, str] | None = None
        best_policy: ToolPolicy | None = None
        for canonical_name, policy in self.tools.items():
            if is_glob_pattern(canonical_name) and fnmatch.fnmatchcase(tool_name, canonical_name):
                rank = _glob_specificity_rank(
                    canonical_name,
                    is_key=True,
                    canonical_tool_name=canonical_name,
                )
                if best_rank is None or rank < best_rank:
                    best_rank = rank
                    best_policy = policy

            for alias in policy.aliases:
                if is_glob_pattern(alias) and fnmatch.fnmatchcase(tool_name, alias):
                    rank = _glob_specificity_rank(
                        alias,
                        is_key=False,
                        canonical_tool_name=canonical_name,
                    )
                    if best_rank is None or rank < best_rank:
                        best_rank = rank
                        best_policy = policy

        return best_policy


class ToolCallResult(BaseModel):
    """Result returned by SagaEngine.call_tool."""

    step: Step
    output: dict[str, Any]
    staged: bool = False
    deduped: bool = False
    receipt_id: str | None = None


class CommitResult(BaseModel):
    """Result returned by SagaEngine.commit."""

    transaction: Transaction
    dispatched: list[OutboxItem] = Field(default_factory=list)
    failed: list[OutboxItem] = Field(default_factory=list)


class RollbackResult(BaseModel):
    """Result returned by RollbackEngine.rollback."""

    transaction: Transaction
    discarded_outbox: list[OutboxItem] = Field(default_factory=list)
    already_dispatched_outbox: list[OutboxItem] = Field(default_factory=list)
    compensated_steps: list[Step] = Field(default_factory=list)
    dlq_items: list[DeadLetterItem] = Field(default_factory=list)
    skipped_steps: list[Step] = Field(default_factory=list)


class TransactionDiff(BaseModel):
    """Human-readable diff view for inspecting mutations and staged outbox actions."""

    transaction: Transaction
    mutations: list[Step] = Field(default_factory=list)
    immediate_irreversible: list[Step] = Field(default_factory=list)
    staged_outbox: list[OutboxItem] = Field(default_factory=list)
    read_only_count: int = 0
    failed_steps: list[Step] = Field(default_factory=list)
