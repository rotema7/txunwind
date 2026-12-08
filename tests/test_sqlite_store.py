"""Unit tests for the SQLite WAL storage layer."""

from __future__ import annotations

import os
import sqlite3
from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from txunwind.errors import (
    DLQItemNotFoundError,
    GuardrailViolationError,
    TransactionStateError,
    TxUnwindError,
)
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
    utc_now,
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


def test_sqlite_synchronous_mode_sidecar_permissions_and_v2_indexes(tmp_path: Path) -> None:
    db_file = tmp_path / "perm.db"
    with SQLiteWALStore(db_file) as store:
        sync_val = store._conn.execute("PRAGMA synchronous;").fetchone()[0]
        assert sync_val == 1  # NORMAL in SQLite
        tx = store.create_transaction(Transaction(label="perm-test"))
        assert store.count_outbox_items(tx.tx_id) == 0

        if os.name == "posix":
            for suffix in ("", "-wal", "-shm"):
                p = f"{db_file}{suffix}"
                if os.path.exists(p):
                    assert (os.stat(p).st_mode & 0o777) == 0o600

        # Verify v2 indexes are used by SQLite query planner
        p_list = " ".join(
            str(r["detail"])
            for r in store._conn.execute(
                "EXPLAIN QUERY PLAN SELECT * FROM transactions ORDER BY created_at DESC LIMIT 20"
            ).fetchall()
        )
        assert "idx_tx_created" in p_list

        p_inf = " ".join(
            str(r["detail"])
            for r in store._conn.execute(
                "EXPLAIN QUERY PLAN SELECT * FROM steps WHERE status IN ('pending', 'pre_fetching', 'executing')"
            ).fetchall()
        )
        assert "idx_steps_inflight" in p_inf

    with SQLiteWALStore(db_file, synchronous="FULL") as full_store:
        assert full_store._conn.execute("PRAGMA synchronous;").fetchone()[0] == 2  # FULL

    with pytest.raises(ValueError, match="synchronous"):
        SQLiteWALStore(db_file, synchronous="OFF")  # type: ignore[arg-type]


def test_sqlite_atomic_reserve_recover_interrupted_and_missing_updates() -> None:
    with SQLiteWALStore(":memory:") as store:
        tx = store.create_transaction(Transaction(label="atomic-check"))
        idx1 = store.reserve_step_index(tx.tx_id, is_mutation=True, max_steps=1, max_mutations=1)
        assert idx1 == 1
        with pytest.raises(GuardrailViolationError, match="max_steps"):
            store.reserve_step_index(tx.tx_id, is_mutation=False, max_steps=1)

        # Cannot reserve on non-active transaction
        store.transition_transaction_status(
            tx.tx_id,
            allowed_from=(TransactionStatus.ACTIVE,),
            new_status=TransactionStatus.COMMITTED,
        )
        with pytest.raises(TransactionStateError):
            store.reserve_step_index(tx.tx_id, is_mutation=False)

        # Transaction rollback on exception leaves DB untouched
        tx2 = store.create_transaction(Transaction(label="rollback-tx"))
        with pytest.raises(RuntimeError, match="abort"), store.transaction():
            store.reserve_step_index(tx2.tx_id, is_mutation=True)
            raise RuntimeError("abort")
        tx2_after = store.get_transaction(tx2.tx_id)
        assert tx2_after is not None and tx2_after.step_count == 0

        # Missing row updates raise typed errors
        with pytest.raises(TxUnwindError):
            store.update_step(
                Step(
                    step_id="stp_missing",
                    tx_id=tx2.tx_id,
                    step_index=1,
                    tool_name="t",
                    tier=ReversibilityTier.READ_ONLY,
                    idempotency_key="ik",
                    call_fingerprint="fp",
                )
            )
        with pytest.raises(TxUnwindError):
            store.update_outbox_item(
                OutboxItem(
                    outbox_id="obx_missing",
                    tx_id=tx2.tx_id,
                    step_id="stp_missing",
                    step_index=1,
                    tool_name="t",
                )
            )
        with pytest.raises(DLQItemNotFoundError):
            store.update_dlq_item(
                DeadLetterItem(
                    dlq_id="dlq_missing",
                    tx_id=tx2.tx_id,
                    step_id="stp_missing",
                    step_index=1,
                    original_tool="t",
                    compensation_tool="u",
                    attempts=1,
                    last_error="e",
                )
            )

        # Full crash recovery (steps, compensating, dispatching outbox, committing tx) + stale_after_seconds
        tx_rec = store.create_transaction(Transaction(label="crash-tx"))
        s_exec = store.create_step(
            Step(
                tx_id=tx_rec.tx_id,
                step_index=1,
                tool_name="a.create",
                tier=ReversibilityTier.REVERSIBLE,
                status=StepStatus.EXECUTING,
                idempotency_key="ik1",
                call_fingerprint="fp1",
            )
        )
        s_comp = store.create_step(
            Step(
                tx_id=tx_rec.tx_id,
                step_index=2,
                tool_name="a.create",
                tier=ReversibilityTier.REVERSIBLE,
                status=StepStatus.COMPENSATING,
                idempotency_key="ik2",
                call_fingerprint="fp2",
            )
        )
        s_obx = store.create_step(
            Step(
                tx_id=tx_rec.tx_id,
                step_index=3,
                tool_name="mail.send",
                tier=ReversibilityTier.IRREVERSIBLE,
                status=StepStatus.STAGED,
                idempotency_key="ik3",
                call_fingerprint="fp3",
            )
        )
        obx = store.create_outbox_item(
            OutboxItem(
                tx_id=tx_rec.tx_id,
                step_id=s_obx.step_id,
                step_index=3,
                tool_name="mail.send",
                status=OutboxStatus.DISPATCHING,
            )
        )
        store.transition_transaction_status(
            tx_rec.tx_id,
            allowed_from=(TransactionStatus.ACTIVE,),
            new_status=TransactionStatus.COMMITTING,
        )

        # Fresh in-flight work must NOT be clobbered when stale_after_seconds=60
        fresh_counts = store.recover_interrupted(stale_after_seconds=60.0)
        assert fresh_counts == {
            "unknown_steps": 0,
            "failed_compensations": 0,
            "failed_outbox": 0,
            "failed_commits": 0,
        }

        # Age timestamps back 120s -> stale recovery catches all 4 categories
        old_iso = (utc_now() - timedelta(seconds=120)).isoformat()
        with store.transaction():
            store._conn.execute(
                "UPDATE steps SET started_at = ? WHERE tx_id = ?", (old_iso, tx_rec.tx_id)
            )
            store._conn.execute(
                "UPDATE transactions SET updated_at = ? WHERE tx_id = ?", (old_iso, tx_rec.tx_id)
            )
        counts = store.recover_interrupted(stale_after_seconds=30.0)
        assert counts == {
            "unknown_steps": 1,
            "failed_compensations": 1,
            "failed_outbox": 1,
            "failed_commits": 1,
        }
        assert store.get_step(s_exec.step_id) is not None
        assert store.get_step(s_exec.step_id).status == StepStatus.UNKNOWN  # type: ignore[union-attr]
        assert store.get_step(s_comp.step_id).status == StepStatus.COMPENSATION_FAILED  # type: ignore[union-attr]
        assert store.list_outbox_items(tx_rec.tx_id)[0].status == OutboxStatus.FAILED
        assert store.get_transaction(tx_rec.tx_id).status == TransactionStatus.COMMIT_FAILED  # type: ignore[union-attr]
        assert obx.outbox_id == store.list_outbox_items(tx_rec.tx_id)[0].outbox_id
