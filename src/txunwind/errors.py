"""Typed exception hierarchy for txunwind."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from txunwind.models import DeadLetterItem


class TxUnwindError(Exception):
    """Base exception for all txunwind errors."""


class ManifestError(TxUnwindError):
    """Raised when a saga manifest is malformed or violates policy constraints."""


class UnclassifiedToolError(TxUnwindError):
    """Raised when an agent invokes a tool absent from the manifest under deny policy."""

    def __init__(self, tool_name: str) -> None:
        self.tool_name = tool_name
        super().__init__(
            f"Tool '{tool_name}' is not declared in the txunwind manifest and "
            "unclassified_policy is 'deny'. Declare the tool in txunwind.yaml or "
            "change unclassified_policy."
        )


class JsonPathError(TxUnwindError):
    """Raised when a JSONPath expression is invalid or cannot be resolved."""


class GuardrailViolationError(TxUnwindError):
    """Raised when a transaction exceeds configured step, mutation, outbox, or time limits."""

    def __init__(self, tx_id: str, reason: str) -> None:
        self.tx_id = tx_id
        self.reason = reason
        super().__init__(f"Guardrail violation in transaction {tx_id}: {reason}")


class IdempotencyConflictError(TxUnwindError):
    """Raised when a duplicate call is rejected by a tool's dedupe policy."""

    def __init__(self, tx_id: str, tool_name: str, fingerprint: str) -> None:
        self.tx_id = tx_id
        self.tool_name = tool_name
        self.fingerprint = fingerprint
        super().__init__(
            f"Duplicate call to '{tool_name}' rejected in transaction {tx_id} "
            f"(fingerprint={fingerprint[:12]}...)"
        )


class RedactionPolicyError(TxUnwindError):
    """Raised when a deferred outbox payload contains redacted secret material."""

    def __init__(self, tool_name: str, redacted_paths: list[str]) -> None:
        self.tool_name = tool_name
        self.redacted_paths = redacted_paths
        joined = ", ".join(redacted_paths)
        super().__init__(
            f"Refusing to stage irreversible tool '{tool_name}' in Outbox because "
            f"arguments matched secret redaction rules at: {joined}. Pass credentials "
            "via upstream server environment/headers rather than tool arguments."
        )


class TransactionNotFoundError(TxUnwindError):
    """Raised when a referenced transaction ID does not exist in the WAL."""

    def __init__(self, tx_id: str) -> None:
        self.tx_id = tx_id
        super().__init__(f"Transaction '{tx_id}' was not found in the WAL store.")


class DLQItemNotFoundError(TxUnwindError):
    """Raised when a referenced Dead Letter Queue item ID does not exist in the WAL."""

    def __init__(self, dlq_id: str) -> None:
        self.dlq_id = dlq_id
        super().__init__(f"DLQ item '{dlq_id}' was not found in the WAL store.")


class TransactionStateError(TxUnwindError):
    """Raised when an operation is invalid for the transaction's current state."""


class PreFetchError(TxUnwindError):
    """Raised when capturing pre-state before a mutating tool call fails."""

    def __init__(self, tool_name: str, pre_fetch_tool: str, cause: Exception) -> None:
        self.tool_name = tool_name
        self.pre_fetch_tool = pre_fetch_tool
        self.cause = cause
        super().__init__(
            f"Pre-fetch '{pre_fetch_tool}' failed before executing '{tool_name}': {cause}"
        )


class ToolExecutionError(TxUnwindError):
    """Wraps an upstream tool failure recorded in the WAL."""

    def __init__(self, tool_name: str, message: str, cause: Exception | None = None) -> None:
        self.tool_name = tool_name
        self.cause = cause
        super().__init__(f"Tool '{tool_name}' failed: {message}")


class CommitError(TxUnwindError):
    """Raised when flushing one or more deferred Outbox items fails during commit."""

    def __init__(
        self,
        tx_id: str,
        dispatched_ids: list[str],
        failed_ids: list[str],
        message: str | None = None,
    ) -> None:
        self.tx_id = tx_id
        self.dispatched_ids = dispatched_ids
        self.failed_ids = failed_ids
        detail = message or (
            f"Commit of {tx_id} partially failed: {len(dispatched_ids)} dispatched, "
            f"{len(failed_ids)} failed."
        )
        super().__init__(detail)


class RollbackError(TxUnwindError):
    """Raised when a rollback completes with one or more steps moved to the DLQ."""

    def __init__(
        self,
        tx_id: str,
        compensated_step_ids: list[str],
        dlq_items: list[DeadLetterItem],
    ) -> None:
        self.tx_id = tx_id
        self.compensated_step_ids = compensated_step_ids
        self.dlq_items = dlq_items
        super().__init__(
            f"Partial rollback for {tx_id}: {len(compensated_step_ids)} steps compensated, "
            f"{len(dlq_items)} moved to Dead Letter Queue."
        )
