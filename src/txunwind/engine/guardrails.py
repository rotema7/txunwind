"""Guardrail budget and timeout checks enforced before tool execution."""

from __future__ import annotations

from datetime import UTC

from txunwind.errors import GuardrailViolationError
from txunwind.models import ExecutionMode, ReversibilityTier, ToolPolicy, Transaction, utc_now


def check_guardrails(
    tx: Transaction,
    policy: ToolPolicy,
    *,
    staged_outbox_count: int = 0,
) -> None:
    """Validate transaction limits before executing or staging the next step."""
    limits = tx.limits

    if limits.timeout_seconds is not None:
        created_at = tx.created_at
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=UTC)
        elapsed = (utc_now() - created_at).total_seconds()
        if elapsed > limits.timeout_seconds:
            raise GuardrailViolationError(
                tx.tx_id,
                f"transaction timeout exceeded ({elapsed:.1f}s > {limits.timeout_seconds:.1f}s)",
            )

    if limits.max_steps is not None and tx.step_count >= limits.max_steps:
        raise GuardrailViolationError(
            tx.tx_id,
            f"max_steps limit reached ({tx.step_count}/{limits.max_steps})",
        )

    if (
        policy.tier != ReversibilityTier.READ_ONLY
        and limits.max_mutations is not None
        and tx.mutation_count >= limits.max_mutations
    ):
        raise GuardrailViolationError(
            tx.tx_id,
            f"max_mutations limit reached ({tx.mutation_count}/{limits.max_mutations})",
        )

    if (
        policy.tier == ReversibilityTier.IRREVERSIBLE
        and policy.execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
        and limits.max_staged_outbox is not None
        and staged_outbox_count >= limits.max_staged_outbox
    ):
        raise GuardrailViolationError(
            tx.tx_id,
            f"max_staged_outbox limit reached ({staged_outbox_count}/{limits.max_staged_outbox})",
        )
