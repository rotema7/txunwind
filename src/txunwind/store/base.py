"""Abstract WALStore interface for pluggable persistence (SQLite default, PostgreSQL-ready)."""

from __future__ import annotations

import contextlib
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

from txunwind.errors import TransactionNotFoundError, TransactionStateError
from txunwind.models import StepStatus, TransactionStatus, utc_now

if TYPE_CHECKING:
    from collections.abc import Collection, Iterator
    from datetime import datetime

    from txunwind.models import (
        DeadLetterItem,
        DLQStatus,
        OutboxItem,
        OutboxStatus,
        ReversibilityTier,
        Step,
        Transaction,
        TxEvent,
    )

_UNSET: Any = object()


class WALStore(ABC):
    """Storage contract for transactions, WAL steps, outbox items, DLQ entries, and audit events."""

    @abstractmethod
    def initialize(self) -> None:
        """Create schema and run any pending migrations."""

    @abstractmethod
    def close(self) -> None:
        """Release underlying database connections/resources."""

    @contextlib.contextmanager
    def transaction(self) -> Iterator[None]:
        """Batch multiple store operations into a single atomic transaction when supported."""
        yield

    # --- Transactions ---

    @abstractmethod
    def create_transaction(self, tx: Transaction) -> Transaction:
        """Persist a newly created transaction."""

    @abstractmethod
    def get_transaction(self, tx_id: str) -> Transaction | None:
        """Retrieve a transaction by ID."""

    @abstractmethod
    def get_active_transaction_for_session(self, session_id: str) -> Transaction | None:
        """Return the latest active or awaiting-approval transaction bound to a session."""

    @abstractmethod
    def list_transactions(
        self,
        *,
        status: TransactionStatus | None = None,
        limit: int = 50,
    ) -> list[Transaction]:
        """List recent transactions ordered newest first."""

    @abstractmethod
    def update_transaction(self, tx: Transaction) -> Transaction:
        """Persist updated fields of an existing transaction."""

    def transition_transaction_status(
        self,
        tx_id: str,
        *,
        allowed_from: Collection[TransactionStatus],
        new_status: TransactionStatus,
        error: str | None = _UNSET,
        completed_at: datetime | None = _UNSET,
    ) -> Transaction:
        """Atomically transition transaction status without clobbering counters."""
        tx = self.get_transaction(tx_id)
        if tx is None:
            raise TransactionNotFoundError(tx_id)
        if tx.status not in allowed_from:
            raise TransactionStateError(
                f"Cannot transition transaction '{tx_id}' from '{tx.status.value}' "
                f"to '{new_status.value}'."
            )
        tx.status = new_status
        if error is not _UNSET:
            tx.error = error
        if completed_at is not _UNSET:
            tx.completed_at = completed_at
        return self.update_transaction(tx)

    @abstractmethod
    def reserve_step_index(
        self,
        tx_id: str,
        *,
        is_mutation: bool,
        max_steps: int | None = None,
        max_mutations: int | None = None,
    ) -> int:
        """Atomically increment step_count (and mutation_count if mutating) and return the 1-based step index."""

    # --- Steps ---

    @abstractmethod
    def create_step(self, step: Step) -> Step:
        """Write a step record to the WAL before tool invocation."""

    @abstractmethod
    def update_step(self, step: Step) -> Step:
        """Update an existing step record."""

    @abstractmethod
    def get_step(self, step_id: str) -> Step | None:
        """Retrieve a single step by ID."""

    @abstractmethod
    def list_steps(
        self,
        tx_id: str,
        *,
        reverse: bool = False,
        exclude_tiers: Collection[ReversibilityTier] | None = None,
        statuses: Collection[StepStatus] | None = None,
    ) -> list[Step]:
        """Return steps for a transaction in ascending (or LIFO descending) step_index order."""

    def count_steps(
        self,
        tx_id: str,
        *,
        tier: ReversibilityTier | None = None,
        status: StepStatus | None = None,
    ) -> int:
        """Return count of matching steps without deserializing full payloads when supported."""
        steps = self.list_steps(tx_id, reverse=False)
        return sum(
            1
            for s in steps
            if (tier is None or s.tier == tier) and (status is None or s.status == status)
        )

    @abstractmethod
    def find_step_by_idempotency_key(self, tx_id: str, idempotency_key: str) -> Step | None:
        """Look up an existing step by deterministic idempotency key."""

    @abstractmethod
    def find_step_by_fingerprint(
        self,
        tx_id: str,
        call_fingerprint: str,
        *,
        include_inflight: bool = False,
    ) -> Step | None:
        """Look up the earliest completed/staged (and optionally in-flight) step matching a fingerprint."""

    def claim_step_for_compensation(self, step_id: str) -> bool:
        """Atomically transition a COMPLETED step to COMPENSATING; return False if already claimed."""
        step = self.get_step(step_id)
        if step is None or step.status != StepStatus.COMPLETED:
            return False
        step.status = StepStatus.COMPENSATING
        self.update_step(step)
        return True

    @abstractmethod
    def mark_inflight_steps_unknown(
        self,
        tx_id: str | None = None,
        *,
        stale_after_seconds: float | None = None,
    ) -> list[Step]:
        """Crash-recovery helper: mark any interrupted pending/pre_fetching/executing steps as unknown."""

    def recover_interrupted(
        self,
        tx_id: str | None = None,
        *,
        stale_after_seconds: float | None = None,
    ) -> dict[str, int]:
        """Recover interrupted in-flight steps, compensations, outbox dispatches, and commits."""
        unknown = self.mark_inflight_steps_unknown(tx_id, stale_after_seconds=stale_after_seconds)
        return {
            "unknown_steps": len(unknown),
            "failed_compensations": 0,
            "failed_outbox": 0,
            "failed_commits": 0,
        }

    # --- Outbox ---

    @abstractmethod
    def create_outbox_item(self, item: OutboxItem) -> OutboxItem:
        """Stage a deferred irreversible action in the transactional Outbox."""

    @abstractmethod
    def update_outbox_item(self, item: OutboxItem) -> OutboxItem:
        """Update status/output/error of a staged Outbox item."""

    @abstractmethod
    def list_outbox_items(
        self,
        tx_id: str,
        *,
        status: OutboxStatus | None = None,
    ) -> list[OutboxItem]:
        """List Outbox items for a transaction in ascending step_index order."""

    @abstractmethod
    def count_outbox_items(
        self,
        tx_id: str,
        *,
        status: OutboxStatus | None = None,
    ) -> int:
        """Return count of Outbox items for a transaction without loading payloads."""

    # --- Dead Letter Queue ---

    @abstractmethod
    def create_dlq_item(self, item: DeadLetterItem) -> DeadLetterItem:
        """Persist a failed compensation action in the Dead Letter Queue."""

    @abstractmethod
    def update_dlq_item(self, item: DeadLetterItem) -> DeadLetterItem:
        """Update status or resolution metadata on a DLQ item."""

    @abstractmethod
    def get_dlq_item(self, dlq_id: str) -> DeadLetterItem | None:
        """Retrieve a DLQ item by ID."""

    @abstractmethod
    def list_dlq_items(
        self,
        *,
        tx_id: str | None = None,
        status: DLQStatus | None = None,
        limit: int = 100,
    ) -> list[DeadLetterItem]:
        """List DLQ items ordered newest first."""

    # --- Audit Events ---

    @abstractmethod
    def append_event(self, event: TxEvent) -> TxEvent:
        """Append an immutable audit event for a transaction."""

    @abstractmethod
    def list_events(self, tx_id: str) -> list[TxEvent]:
        """List all audit events for a transaction in chronological order."""


__all__ = ["_UNSET", "WALStore", "utc_now"]
