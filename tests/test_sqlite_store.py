"""Unit tests for the SQLite WAL storage layer."""

from __future__ import annotations

import os
import sqlite3
from typing import TYPE_CHECKING

from txunwind.idempotency import compute_call_fingerprint, compute_idempotency_key
from txunwind.models import (
    DeadLetterItem,
    DLQStatus,
    OutboxItem,
    OutboxStatus,
    ReversibilityTier,
    Step,
    StepStatus,
    Transaction,
    TransactionStatus,
    TxEvent,
)
from txunwind.store.sqlite import SQLiteWALStore

if TYPE_CHECKING:
    from pathlib import Path


def test_sqlite_wal_mode_and_file_permissions(tmp_path: Path) -> None:
    db_file = tmp_path / "wal" / "txunwind.db"
    with SQLiteWALStore(db_file) as store:
        tx = store.create_transaction(Transaction(label="wal-check"))
        assert store.get_transaction(tx.tx_id) is not None

    conn = sqlite3.connect(str(db_file))
    mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
    conn.close()
    assert mode.lower() == "wal"
    if os.name == "posix":
        assert (os.stat(db_file).st_mode & 0o777) == 0o600


def test_steps_outbox_dlq_events_roundtrip_and_crash_recovery(tmp_path: Path) -> None:
    db_file = tmp_path / "test.db"
    with SQLiteWALStore(db_file) as store:
        tx = store.create_transaction(Transaction(session_id="sess_1", label="deal-sync"))
        assert store.get_active_transaction_for_session("sess_1") is not None

        idx1 = store.reserve_step_index(tx.tx_id, is_mutation=True)
        idx2 = store.reserve_step_index(tx.tx_id, is_mutation=True)
        assert (idx1, idx2) == (1, 2)

        step1 = store.create_step(
            Step(
                tx_id=tx.tx_id,
                step_index=idx1,
                tool_name="crm.update_deal",
                tier=ReversibilityTier.REVERSIBLE,
                status=StepStatus.COMPLETED,
                idempotency_key=compute_idempotency_key(
                    tx.tx_id, idx1, "crm.update_deal", {"id": "1"}
                ),
                call_fingerprint=compute_call_fingerprint(tx.tx_id, "crm.update_deal", {"id": "1"}),
                input_args={"id": "1", "stage": "won"},
                pre_state={"id": "1", "stage": "proposal"},
                output={"id": "1", "stage": "won"},
                compensation_tool="crm.update_deal",
                compensation_args={"id": "1", "stage": "proposal"},
            )
        )
        step2 = store.create_step(
            Step(
                tx_id=tx.tx_id,
                step_index=idx2,
                tool_name="billing.charge",
                tier=ReversibilityTier.COMPENSATABLE,
                status=StepStatus.EXECUTING,  # simulate crash mid-flight
                idempotency_key=compute_idempotency_key(
                    tx.tx_id, idx2, "billing.charge", {"amt": 50}
                ),
                call_fingerprint=compute_call_fingerprint(tx.tx_id, "billing.charge", {"amt": 50}),
                input_args={"amt": 50},
            )
        )

        # LIFO ordering
        lifo = store.list_steps(tx.tx_id, reverse=True)
        assert [s.step_index for s in lifo] == [2, 1]

        # Lookup by idempotency key & fingerprint
        assert store.find_step_by_idempotency_key(tx.tx_id, step1.idempotency_key) is not None
        assert store.find_step_by_fingerprint(tx.tx_id, step1.call_fingerprint) is not None

        # Outbox
        obx = store.create_outbox_item(
            OutboxItem(
                tx_id=tx.tx_id,
                step_id=step1.step_id,
                step_index=1,
                tool_name="gmail.send_email",
                args={"to": "a@example.com"},
                synthetic_receipt={"status": "staged_for_commit"},
            )
        )
        assert len(store.list_outbox_items(tx.tx_id, status=OutboxStatus.STAGED)) == 1
        obx.status = OutboxStatus.DISCARDED
        store.update_outbox_item(obx)
        assert store.list_outbox_items(tx.tx_id, status=OutboxStatus.STAGED) == []

        # DLQ
        dlq = store.create_dlq_item(
            DeadLetterItem(
                tx_id=tx.tx_id,
                step_id=step1.step_id,
                step_index=1,
                original_tool="crm.update_deal",
                compensation_tool="crm.update_deal",
                compensation_args={"id": "1", "stage": "proposal"},
                attempts=3,
                last_error="503 Service Unavailable",
                error_history=["503", "503", "503 Service Unavailable"],
            )
        )
        assert len(store.list_dlq_items(status=DLQStatus.OPEN)) == 1
        fetched_dlq = store.get_dlq_item(dlq.dlq_id)
        assert fetched_dlq is not None
        assert fetched_dlq.attempts == 3

        # Events
        store.append_event(
            TxEvent(tx_id=tx.tx_id, event_type="tx.started", payload={"label": "deal-sync"})
        )
        events = store.list_events(tx.tx_id)
        assert len(events) == 1
        assert events[0].event_id is not None

        # Crash recovery marks in-flight step2 as UNKNOWN
        recovered = store.mark_inflight_steps_unknown(tx.tx_id)
        assert [s.step_id for s in recovered] == [step2.step_id]
        refreshed_step2 = store.get_step(step2.step_id)
        assert refreshed_step2 is not None
        assert refreshed_step2.status == StepStatus.UNKNOWN

        tx.status = TransactionStatus.ROLLED_BACK
        store.update_transaction(tx)
        assert store.get_active_transaction_for_session("sess_1") is None
