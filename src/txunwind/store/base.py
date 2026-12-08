"""Abstract WALStore interface for pluggable persistence (SQLite default, PostgreSQL-ready)."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from txunwind.models import (
        DeadLetterItem,
        DLQStatus,
        OutboxItem,
        OutboxStatus,
        Step,
        Transaction,
        TransactionStatus,
        TxEvent,
    )


class WALStore(ABC):
    """Storage contract for transactions, WAL steps, outbox items, DLQ entries, and audit events."""

    @abstractmethod
    def initialize(self) -> None:
        """Create schema and run any pending migrations."""

    @abstractmethod
    def close(self) -> None:
        """Release underlying database connections/resources."""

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

    @abstractmethod
    def reserve_step_index(self, tx_id: str, *, is_mutation: bool) -> int:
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
    def list_steps(self, tx_id: str, *, reverse: bool = False) -> list[Step]:
        """Return all steps for a transaction in ascending (or LIFO descending) step_index order."""

    @abstractmethod
    def find_step_by_idempotency_key(self, tx_id: str, idempotency_key: str) -> Step | None:
        """Look up an existing step by deterministic idempotency key."""

    @abstractmethod
    def find_step_by_fingerprint(self, tx_id: str, call_fingerprint: str) -> Step | None:
        """Look up the earliest completed/staged step matching a call fingerprint within a transaction."""

    @abstractmethod
    def mark_inflight_steps_unknown(self, tx_id: str | None = None) -> list[Step]:
        """Crash-recovery helper: mark any interrupted pending/pre_fetching/executing steps as unknown."""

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
