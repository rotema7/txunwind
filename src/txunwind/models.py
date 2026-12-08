"""Core domain models and state enums for txunwind."""

from __future__ import annotations

import re
import secrets
import time
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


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
    execution_mode: ExecutionMode | None = None
    pre_fetch: PreFetchSpec | None = None
    compensate_with: str | None = None
    arg_mapping: dict[str, Any] = Field(default_factory=dict)
    dedupe_within_tx: DedupePolicy = DedupePolicy.NONE
    synthetic_receipt_template: dict[str, Any] | None = None
    description: str | None = None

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

    def resolve_tool(self, tool_name: str) -> ToolPolicy | None:
        """Look up a tool policy by exact name."""
        return self.tools.get(tool_name)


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
