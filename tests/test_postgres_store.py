"""Unit and integration tests for the PostgreSQL WAL storage backend."""

from __future__ import annotations

import re
import sqlite3
import ssl
import sys
import threading
import types
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal

import pytest

import txunwind
from txunwind.engine import CallableToolExecutor, SagaEngine
from txunwind.errors import (
    DLQItemNotFoundError,
    GuardrailViolationError,
    TransactionNotFoundError,
    TransactionStateError,
    TxUnwindError,
)
from txunwind.idempotency import compute_call_fingerprint, compute_idempotency_key
from txunwind.manifest import load_manifest_from_yaml
from txunwind.models import (
    DeadLetterItem,
    DLQStatus,
    OutboxItem,
    OutboxStatus,
    ReversibilityTier,
    Step,
    StepStatus,
    Transaction,
    TransactionLimits,
    TransactionStatus,
    TxEvent,
    utc_now,
)
from txunwind.store import PostgresWALStore, WALStore
from txunwind.store.postgres import SCHEMA_VERSION, _parse_postgres_dsn

if TYPE_CHECKING:
    from collections.abc import Sequence


def _translate_pg_sql_to_sqlite(sql: str) -> str:
    """Translate PostgreSQL DDL/DML constructs used by PostgresWALStore into SQLite SQL."""
    translated = re.sub(
        r"\bBIGSERIAL\s+PRIMARY\s+KEY\b",
        "INTEGER PRIMARY KEY AUTOINCREMENT",
        sql,
        flags=re.IGNORECASE,
    )
    translated = re.sub(r"\bTIMESTAMPTZ\b", "TEXT", translated, flags=re.IGNORECASE)
    translated = re.sub(r"\bFOR\s+UPDATE\b", "", translated, flags=re.IGNORECASE)
    return translated.replace("%s", "?")


def _adapt_param(value: Any) -> Any:
    if isinstance(value, datetime):
        dt = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        return dt.isoformat(timespec="microseconds")
    return value


def _pg_greatest(a: Any, b: Any) -> Any:
    if a is None:
        return b
    if b is None:
        return a
    return a if a >= b else b


class SQLitePostgresAdapterCursor:
    """PEP 249 cursor backed by SQLite that accepts PostgreSQL ``%s`` SQL."""

    def __init__(self, adapter: SQLitePostgresAdapterConnection) -> None:
        self._adapter = adapter
        self._cur = adapter._raw.cursor()

    @property
    def description(self) -> Any:
        return self._cur.description

    @property
    def rowcount(self) -> int:
        return self._cur.rowcount

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> None:
        self._adapter.executed_sql.append(sql)
        sqlite_sql = _translate_pg_sql_to_sqlite(sql)
        if params is not None:
            adapted = tuple(_adapt_param(p) for p in params)
            self._cur.execute(sqlite_sql, adapted)
        else:
            self._cur.execute(sqlite_sql)

    def fetchone(self) -> Any:
        row = self._cur.fetchone()
        if row is None:
            return None
        return self._format_row(row)

    def fetchall(self) -> list[Any]:
        rows = self._cur.fetchall()
        return [self._format_row(r) for r in rows]

    def _format_row(self, row: tuple[Any, ...]) -> Any:
        if self._adapter.row_style == "list":
            return list(row)
        if self._adapter.row_style == "dict":
            cols = [str(d[0]) for d in (self._cur.description or ())]
            return dict(zip(cols, row, strict=False))
        return tuple(row)

    def close(self) -> None:
        self._cur.close()


class SQLitePostgresAdapterConnection:
    """Lightweight SQLite-backed DB-API 2.0 connection emulating pg8000 / PostgreSQL."""

    def __init__(
        self,
        *,
        autocommit: bool = True,
        row_style: str = "list",
    ) -> None:
        self.autocommit = autocommit
        self.row_style = row_style
        self.closed = False
        self.executed_sql: list[str] = []
        isolation_level: Literal["DEFERRED"] | None = None if autocommit else "DEFERRED"
        self._raw = sqlite3.connect(
            ":memory:",
            check_same_thread=False,
            isolation_level=isolation_level,
        )
        self._raw.execute("PRAGMA foreign_keys = ON;")
        self._raw.create_function("GREATEST", 2, _pg_greatest)

    def cursor(self) -> SQLitePostgresAdapterCursor:
        return SQLitePostgresAdapterCursor(self)

    def commit(self) -> None:
        self._raw.commit()

    def rollback(self) -> None:
        self._raw.rollback()

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            self._raw.close()


def _make_store(
    *,
    autocommit: bool = True,
    row_style: str = "list",
    auto_initialize: bool = True,
) -> tuple[PostgresWALStore, SQLitePostgresAdapterConnection]:
    conn = SQLitePostgresAdapterConnection(autocommit=autocommit, row_style=row_style)
    store = PostgresWALStore(
        connection=conn,
        auto_initialize=auto_initialize,
        close_connection=True,
    )
    return store, conn


# --- Exports, Construction, DSN Parsing, and Driver Import ---


def test_exports_and_interface_conformance() -> None:
    assert txunwind.PostgresWALStore is PostgresWALStore
    assert issubclass(PostgresWALStore, WALStore)


def test_missing_pg8000_raises_clear_install_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pg8000", None)
    monkeypatch.setitem(sys.modules, "pg8000.dbapi", None)
    with pytest.raises(ImportError, match=r'pip install "txunwind\[postgres\]"'):
        PostgresWALStore("postgresql://alice:secret@localhost:5432/txunwind")


def test_dsn_parsing_url_and_libpq_and_pg8000_connect_bridge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Full URL with URL-encoded credentials, SSL, timeout, and application_name
    url_kwargs = _parse_postgres_dsn(
        "postgresql://alice:s3cr%40t@db.example.com:5433/txunwind"
        "?sslmode=require&connect_timeout=7.5&application_name=tx-agent"
    )
    assert url_kwargs["user"] == "alice"
    assert url_kwargs["password"] == "s3cr@t"
    assert url_kwargs["host"] == "db.example.com"
    assert url_kwargs["port"] == 5433
    assert url_kwargs["database"] == "txunwind"
    assert url_kwargs["timeout"] == 7.5
    assert url_kwargs["application_name"] == "tx-agent"
    assert isinstance(url_kwargs["ssl_context"], ssl.SSLContext)
    assert url_kwargs["ssl_context"].verify_mode == ssl.CERT_NONE
    assert url_kwargs["ssl_context"].check_hostname is False

    # verify-full & verify-ca & disable
    vf_kwargs = _parse_postgres_dsn("postgres://svc@db.internal/wal?sslmode=verify-full")
    assert vf_kwargs["ssl_context"].verify_mode == ssl.CERT_REQUIRED
    assert vf_kwargs["ssl_context"].check_hostname is True

    vca_kwargs = _parse_postgres_dsn("postgres://svc@db.internal/wal?sslmode=verify-ca")
    assert vca_kwargs["ssl_context"].verify_mode == ssl.CERT_REQUIRED
    assert vca_kwargs["ssl_context"].check_hostname is False

    no_ssl_kwargs = _parse_postgres_dsn("postgresql://svc@localhost/wal?sslmode=disable")
    assert "ssl_context" not in no_ssl_kwargs

    # Unix socket path via query param
    unix_kwargs = _parse_postgres_dsn(
        "postgresql://svc@/txunwind?host=/var/run/postgresql&port=5433"
    )
    assert unix_kwargs["unix_sock"] == "/var/run/postgresql/.s.PGSQL.5433"
    assert "host" not in unix_kwargs

    # Key=value libpq DSN
    kv_kwargs = _parse_postgres_dsn(
        "host=10.0.0.5 port=5434 dbname=wal user=app password='p w' sslmode=require connect_timeout=3"
    )
    assert kv_kwargs["host"] == "10.0.0.5"
    assert kv_kwargs["port"] == 5434
    assert kv_kwargs["database"] == "wal"
    assert kv_kwargs["user"] == "app"
    assert kv_kwargs["password"] == "p w"
    assert kv_kwargs["timeout"] == 3.0
    assert isinstance(kv_kwargs["ssl_context"], ssl.SSLContext)

    # Verify mocked pg8000.dbapi.connect receives parsed kwargs + connect_kwargs overrides
    captured: dict[str, Any] = {}
    adapter_conn = SQLitePostgresAdapterConnection(autocommit=False)

    fake_pg8000 = types.ModuleType("pg8000")
    fake_dbapi = types.ModuleType("pg8000.dbapi")

    def fake_connect(**kwargs: Any) -> SQLitePostgresAdapterConnection:
        captured.update(kwargs)
        return adapter_conn

    fake_dbapi.connect = fake_connect  # type: ignore[attr-defined]
    fake_pg8000.dbapi = fake_dbapi  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "pg8000", fake_pg8000)
    monkeypatch.setitem(sys.modules, "pg8000.dbapi", fake_dbapi)

    with PostgresWALStore(
        "postgresql://alice:pw@localhost:5432/txunwind",
        connect_kwargs={"application_name": "override-app"},
    ) as store:
        assert captured["user"] == "alice"
        assert captured["password"] == "pw"
        assert captured["database"] == "txunwind"
        assert captured["application_name"] == "override-app"
        # Owned connection is upgraded to autocommit=True for clean explicit transactions.
        assert adapter_conn.autocommit is True
        tx = store.create_transaction(Transaction(label="pg8000-mock"))
        assert store.get_transaction(tx.tx_id) is not None
    assert adapter_conn.closed is True


def test_constructor_validation_and_connection_lifecycle() -> None:
    conn = SQLitePostgresAdapterConnection()
    with pytest.raises(ValueError, match="exactly one"):
        PostgresWALStore()
    with pytest.raises(ValueError, match="exactly one"):
        PostgresWALStore("postgresql://u@localhost/db", connection=conn)
    with pytest.raises(ValueError, match="non-empty"):
        PostgresWALStore("   ")
    with pytest.raises(ValueError, match="Unsupported PostgreSQL DSN scheme"):
        PostgresWALStore("mysql://u@localhost/db")
    with pytest.raises(ValueError, match="Unsupported PostgreSQL sslmode"):
        PostgresWALStore("postgresql://u@localhost/db?sslmode=bogus")
    with pytest.raises(ValueError, match="Invalid key=value token"):
        PostgresWALStore("host=localhost broken_token")
    with pytest.raises(ValueError, match="Invalid PostgreSQL DSN"):
        PostgresWALStore("not-a-dsn")

    # Default injected connection ownership: close() does NOT close caller's connection
    injected = SQLitePostgresAdapterConnection()
    with PostgresWALStore(connection=injected) as store:
        store.create_transaction(Transaction(label="injected-conn"))
    assert injected.closed is False
    # Double close is safe; subsequent queries fail cleanly
    store.close()
    with pytest.raises(TxUnwindError, match="closed"):
        store.list_transactions()
    injected.close()

    # connection_factory lazy initialization when auto_initialize=False
    calls = 0

    def factory() -> SQLitePostgresAdapterConnection:
        nonlocal calls
        calls += 1
        return SQLitePostgresAdapterConnection(autocommit=False)

    lazy_store = PostgresWALStore(connection_factory=factory, auto_initialize=False)
    assert calls == 0
    lazy_store.initialize()
    assert calls == 1
    # Second initialize() is an idempotent no-op
    lazy_store.initialize()
    assert calls == 1
    lazy_store.close()
    assert lazy_store._conn is None


def test_schema_migrations_v1_to_v2_upgrade_and_pg_ddl_verification() -> None:
    conn = SQLitePostgresAdapterConnection()
    # Pre-seed a v1 schema_migrations table + tables, then upgrade to v2
    store = PostgresWALStore(connection=conn, auto_initialize=False)
    store.initialize()

    # Check schema_migrations recorded v1 and v2
    cur = conn._raw.execute("SELECT version FROM schema_migrations ORDER BY version ASC")
    versions = [int(r[0]) for r in cur.fetchall()]
    assert versions == [1, SCHEMA_VERSION]

    # Verify PostgreSQL-specific DDL/SQL features were emitted
    joined = "\n".join(conn.executed_sql)
    assert "BIGSERIAL PRIMARY KEY" in joined
    assert "TIMESTAMPTZ" in joined
    assert "ON CONFLICT (version) DO NOTHING" in joined
    assert "idx_tx_created" in joined
    assert "idx_steps_inflight" in joined
    assert "idx_outbox_dispatching" in joined
    assert "idx_tx_committing" in joined

    # Simulate an existing v1 database missing v2 indexes -> initialize() upgrades cleanly
    conn._raw.execute("DELETE FROM schema_migrations WHERE version = 2")
    conn._raw.execute("DROP INDEX idx_tx_created")
    store.initialize()
    cur = conn._raw.execute("SELECT MAX(version) FROM schema_migrations")
    assert int(cur.fetchone()[0]) == SCHEMA_VERSION
    conn.close()


# --- Core Store Operations, Savepoints, CAS, Outbox, DLQ, Events, Crash Recovery ---


@pytest.mark.parametrize(
    ("autocommit", "row_style"),
    [
        (True, "list"),
        (False, "tuple"),
        (True, "dict"),
    ],
)
def test_full_crud_roundtrip_across_dbapi_modes(autocommit: bool, row_style: str) -> None:
    store, conn = _make_store(autocommit=autocommit, row_style=row_style)
    with store:
        tx = store.create_transaction(
            Transaction(
                session_id="sess_1",
                label="deal-sync",
                limits=TransactionLimits(max_steps=10, max_mutations=5),
                metadata={"env": "prod"},
            )
        )
        fetched = store.get_transaction(tx.tx_id)
        assert fetched is not None
        assert fetched.label == "deal-sync"
        assert fetched.metadata == {"env": "prod"}
        assert fetched.limits.max_steps == 10
        assert store.get_active_transaction_for_session("sess_1") is not None
        assert store.get_transaction("tx_nonexistent") is None

        # Reserve step indices (mutation + read-only)
        idx1 = store.reserve_step_index(tx.tx_id, is_mutation=True)
        idx2 = store.reserve_step_index(tx.tx_id, is_mutation=False)
        idx3 = store.reserve_step_index(tx.tx_id, is_mutation=True)
        assert (idx1, idx2, idx3) == (1, 2, 3)

        tx_counts = store.get_transaction(tx.tx_id)
        assert tx_counts is not None
        assert tx_counts.step_count == 3
        assert tx_counts.mutation_count == 2

        # GREATEST protects counters when saving an older Transaction snapshot
        tx.label = "deal-sync-updated"
        tx.step_count = 0
        tx.mutation_count = 0
        store.update_transaction(tx)
        tx_after_update = store.get_transaction(tx.tx_id)
        assert tx_after_update is not None
        assert tx_after_update.label == "deal-sync-updated"
        assert tx_after_update.step_count == 3
        assert tx_after_update.mutation_count == 2

        # Steps: create, update, LIFO listing, filters, counts, idempotency & fingerprint lookup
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
                redacted_paths=["$.input.token"],
            )
        )
        step2 = store.create_step(
            Step(
                tx_id=tx.tx_id,
                step_index=idx2,
                tool_name="crm.get_deal",
                tier=ReversibilityTier.READ_ONLY,
                status=StepStatus.COMPLETED,
                idempotency_key=compute_idempotency_key(
                    tx.tx_id, idx2, "crm.get_deal", {"id": "1"}
                ),
                call_fingerprint=compute_call_fingerprint(tx.tx_id, "crm.get_deal", {"id": "1"}),
                input_args={"id": "1"},
                output={"id": "1", "stage": "won"},
            )
        )
        step3 = store.create_step(
            Step(
                tx_id=tx.tx_id,
                step_index=idx3,
                tool_name="billing.charge",
                tier=ReversibilityTier.COMPENSATABLE,
                status=StepStatus.EXECUTING,
                idempotency_key=compute_idempotency_key(
                    tx.tx_id, idx3, "billing.charge", {"amt": 50}
                ),
                call_fingerprint=compute_call_fingerprint(tx.tx_id, "billing.charge", {"amt": 50}),
                input_args={"amt": 50},
            )
        )

        # Verify step retrieval & filtering
        assert store.get_step("stp_missing") is None
        fetched_s1 = store.get_step(step1.step_id)
        assert fetched_s1 is not None
        assert fetched_s1.redacted_paths == ["$.input.token"]
        assert [s.step_index for s in store.list_steps(tx.tx_id, reverse=True)] == [3, 2, 1]
        assert [
            s.step_index
            for s in store.list_steps(tx.tx_id, exclude_tiers=(ReversibilityTier.READ_ONLY,))
        ] == [1, 3]
        assert [
            s.step_index for s in store.list_steps(tx.tx_id, statuses=(StepStatus.COMPLETED,))
        ] == [1, 2]
        assert store.count_steps(tx.tx_id) == 3
        assert store.count_steps(tx.tx_id, tier=ReversibilityTier.READ_ONLY) == 1
        assert store.count_steps(tx.tx_id, status=StepStatus.EXECUTING) == 1
        assert (
            store.count_steps(
                tx.tx_id, tier=ReversibilityTier.REVERSIBLE, status=StepStatus.COMPLETED
            )
            == 1
        )

        # Idempotency & fingerprint lookup (include_inflight=False vs True)
        assert store.find_step_by_idempotency_key(tx.tx_id, step1.idempotency_key) is not None
        assert store.find_step_by_idempotency_key(tx.tx_id, "ik_nope") is None
        assert store.find_step_by_fingerprint(tx.tx_id, step1.call_fingerprint) is not None
        assert (
            store.find_step_by_fingerprint(tx.tx_id, step3.call_fingerprint, include_inflight=False)
            is None
        )
        assert (
            store.find_step_by_fingerprint(tx.tx_id, step3.call_fingerprint, include_inflight=True)
            is not None
        )

        # Atomic CAS claim_step_for_compensation
        assert store.claim_step_for_compensation(step1.step_id) is True
        assert store.claim_step_for_compensation(step1.step_id) is False
        assert store.claim_step_for_compensation(step3.step_id) is False
        assert store.claim_step_for_compensation("stp_missing") is False
        s1_claimed = store.get_step(step1.step_id)
        assert s1_claimed is not None and s1_claimed.status == StepStatus.COMPENSATING

        # Update step back to COMPENSATED
        s1_claimed.status = StepStatus.COMPENSATED
        s1_claimed.compensation_attempts = 1
        s1_claimed.compensation_output = {"ok": True}
        s1_claimed.completed_at = utc_now()
        store.update_step(s1_claimed)
        s1_done = store.get_step(step1.step_id)
        assert s1_done is not None and s1_done.compensation_output == {"ok": True}

        # Outbox CRUD + count_outbox_items
        assert store.count_outbox_items(tx.tx_id) == 0
        obx1 = store.create_outbox_item(
            OutboxItem(
                tx_id=tx.tx_id,
                step_id=step2.step_id,
                step_index=2,
                tool_name="gmail.send_email",
                args={"to": "a@example.com"},
                synthetic_receipt={"status": "staged"},
            )
        )
        obx2 = store.create_outbox_item(
            OutboxItem(
                tx_id=tx.tx_id,
                step_id=step3.step_id,
                step_index=3,
                tool_name="slack.post_message",
                args={"channel": "#ops"},
                synthetic_receipt={"status": "staged"},
            )
        )
        assert store.count_outbox_items(tx.tx_id) == 2
        assert store.count_outbox_items(tx.tx_id, status=OutboxStatus.STAGED) == 2
        assert [o.step_index for o in store.list_outbox_items(tx.tx_id)] == [2, 3]

        obx1.status = OutboxStatus.DISPATCHED
        obx1.attempts = 1
        obx1.execution_output = {"message_id": "msg_1"}
        obx1.flushed_at = utc_now()
        store.update_outbox_item(obx1)
        assert store.count_outbox_items(tx.tx_id, status=OutboxStatus.DISPATCHED) == 1
        assert store.count_outbox_items(tx.tx_id, status=OutboxStatus.STAGED) == 1
        assert [
            o.outbox_id for o in store.list_outbox_items(tx.tx_id, status=OutboxStatus.STAGED)
        ] == [obx2.outbox_id]

        # DLQ lifecycle
        dlq1 = store.create_dlq_item(
            DeadLetterItem(
                tx_id=tx.tx_id,
                step_id=step1.step_id,
                step_index=1,
                original_tool="crm.update_deal",
                compensation_tool="crm.update_deal",
                compensation_args={"id": "1", "stage": "proposal"},
                pre_state={"stage": "proposal"},
                original_output={"stage": "won"},
                attempts=3,
                last_error="503 Service Unavailable",
                error_history=["503", "503", "503 Service Unavailable"],
            )
        )
        assert store.get_dlq_item("dlq_missing") is None
        fetched_dlq = store.get_dlq_item(dlq1.dlq_id)
        assert fetched_dlq is not None
        assert fetched_dlq.error_history == ["503", "503", "503 Service Unavailable"]
        assert len(store.list_dlq_items(tx_id=tx.tx_id, status=DLQStatus.OPEN)) == 1

        fetched_dlq.status = DLQStatus.RESOLVED
        fetched_dlq.resolved_at = utc_now()
        store.update_dlq_item(fetched_dlq)
        assert store.list_dlq_items(status=DLQStatus.OPEN) == []
        assert len(store.list_dlq_items(status=DLQStatus.RESOLVED, limit=10)) == 1

        # Audit Events (BIGSERIAL RETURNING event_id)
        e1 = store.append_event(
            TxEvent(tx_id=tx.tx_id, event_type="tx.started", payload={"label": "deal-sync"})
        )
        e2 = store.append_event(
            TxEvent(
                tx_id=tx.tx_id,
                step_id=step1.step_id,
                event_type="step.completed",
                payload={"tool": "crm.update_deal"},
            )
        )
        assert e1.event_id is not None and e2.event_id is not None
        assert e2.event_id > e1.event_id
        events = store.list_events(tx.tx_id)
        assert [e.event_type for e in events] == ["tx.started", "step.completed"]
        assert events[1].step_id == step1.step_id

        # List transactions (filtered & unfiltered)
        tx_other = store.create_transaction(
            Transaction(session_id="sess_2", status=TransactionStatus.AWAITING_APPROVAL)
        )
        assert store.get_active_transaction_for_session("sess_2") is not None
        assert len(store.list_transactions(limit=10)) == 2
        assert [
            t.tx_id for t in store.list_transactions(status=TransactionStatus.AWAITING_APPROVAL)
        ] == [tx_other.tx_id]

        # Session lookup returns None once transitioned out of active/awaiting_approval
        completed_ts = utc_now()
        rolled = store.transition_transaction_status(
            tx.tx_id,
            allowed_from=(TransactionStatus.ACTIVE,),
            new_status=TransactionStatus.ROLLED_BACK,
            error="boom",
            completed_at=completed_ts,
        )
        assert rolled.status == TransactionStatus.ROLLED_BACK
        assert rolled.error == "boom"
        assert rolled.completed_at is not None
        assert store.get_active_transaction_for_session("sess_1") is None

    joined_sql = "\n".join(conn.executed_sql)
    assert "FOR UPDATE" in joined_sql
    assert "RETURNING" in joined_sql
    assert "GREATEST(" in joined_sql


def test_nested_transaction_savepoints_and_partial_rollback() -> None:
    store, conn = _make_store(autocommit=True)
    with store:
        tx = store.create_transaction(Transaction(label="savepoint-test"))

        # 1. Outer failure rolls back everything
        with pytest.raises(RuntimeError, match="outer-boom"), store.transaction():
            store.reserve_step_index(tx.tx_id, is_mutation=True)
            raise RuntimeError("outer-boom")
        refreshed = store.get_transaction(tx.tx_id)
        assert refreshed is not None and refreshed.step_count == 0

        # 2. Inner failure caught by outer rolls back ONLY inner savepoint, outer still commits!
        with store.transaction():
            idx1 = store.reserve_step_index(tx.tx_id, is_mutation=True)
            assert idx1 == 1
            with pytest.raises(ValueError, match="inner-boom"), store.transaction():
                idx2 = store.reserve_step_index(tx.tx_id, is_mutation=True)
                assert idx2 == 2
                # Triple nesting inside failing inner block
                with store.transaction():
                    store.append_event(TxEvent(tx_id=tx.tx_id, event_type="will.rollback"))
                raise ValueError("inner-boom")

            # Outer transaction remains healthy and commits additional work
            store.append_event(TxEvent(tx_id=tx.tx_id, event_type="outer.survived"))

        final_tx = store.get_transaction(tx.tx_id)
        assert final_tx is not None
        assert final_tx.step_count == 1
        assert final_tx.mutation_count == 1
        assert [e.event_type for e in store.list_events(tx.tx_id)] == ["outer.survived"]

    joined = "\n".join(conn.executed_sql)
    assert "SAVEPOINT txunwind_sp_1" in joined
    assert "SAVEPOINT txunwind_sp_2" in joined
    assert "ROLLBACK TO SAVEPOINT txunwind_sp_1" in joined
    assert "RELEASE SAVEPOINT txunwind_sp_1" in joined
    assert "RELEASE SAVEPOINT txunwind_sp_2" in joined


def test_guardrails_cas_errors_and_missing_entity_errors() -> None:
    store, _ = _make_store()
    with store:
        tx = store.create_transaction(Transaction(label="guardrails"))

        # max_mutations guardrail permits non-mutations once mutation_count is saturated
        assert store.reserve_step_index(tx.tx_id, is_mutation=True, max_mutations=1) == 1
        with pytest.raises(GuardrailViolationError, match="max_mutations"):
            store.reserve_step_index(tx.tx_id, is_mutation=True, max_mutations=1)
        assert store.reserve_step_index(tx.tx_id, is_mutation=False, max_mutations=1) == 2

        # max_steps guardrail blocks both reads and writes
        with pytest.raises(GuardrailViolationError, match="max_steps"):
            store.reserve_step_index(tx.tx_id, is_mutation=False, max_steps=2)

        # Missing tx errors
        with pytest.raises(TransactionNotFoundError):
            store.reserve_step_index("tx_missing", is_mutation=False)
        with pytest.raises(TransactionNotFoundError):
            store.update_transaction(Transaction(tx_id="tx_missing"))
        with pytest.raises(TransactionNotFoundError):
            store.transition_transaction_status(
                "tx_missing",
                allowed_from=(TransactionStatus.ACTIVE,),
                new_status=TransactionStatus.COMMITTED,
            )

        # Empty allowed_from raises TransactionStateError
        with pytest.raises(TransactionStateError):
            store.transition_transaction_status(
                tx.tx_id,
                allowed_from=(),
                new_status=TransactionStatus.COMMITTED,
            )

        # CAS transition preserves existing error when error=_UNSET
        store.transition_transaction_status(
            tx.tx_id,
            allowed_from=(TransactionStatus.ACTIVE,),
            new_status=TransactionStatus.ROLLING_BACK,
            error="initial-err",
        )
        t_after = store.transition_transaction_status(
            tx.tx_id,
            allowed_from=(TransactionStatus.ROLLING_BACK,),
            new_status=TransactionStatus.ROLLED_BACK,
        )
        assert t_after.error == "initial-err"

        # Invalid source state raises TransactionStateError
        with pytest.raises(TransactionStateError, match="rolled_back"):
            store.transition_transaction_status(
                tx.tx_id,
                allowed_from=(TransactionStatus.ACTIVE,),
                new_status=TransactionStatus.COMMITTED,
            )
        # Cannot reserve step on non-active transaction
        with pytest.raises(TransactionStateError, match="rolled_back"):
            store.reserve_step_index(tx.tx_id, is_mutation=False)

        # Missing step / outbox / DLQ updates raise typed exceptions
        with pytest.raises(TxUnwindError, match="Step"):
            store.update_step(
                Step(
                    step_id="stp_missing",
                    tx_id=tx.tx_id,
                    step_index=1,
                    tool_name="t",
                    tier=ReversibilityTier.READ_ONLY,
                    idempotency_key="ik",
                    call_fingerprint="fp",
                )
            )
        with pytest.raises(TxUnwindError, match="Outbox item"):
            store.update_outbox_item(
                OutboxItem(
                    outbox_id="obx_missing",
                    tx_id=tx.tx_id,
                    step_id="stp_missing",
                    step_index=1,
                    tool_name="t",
                )
            )
        with pytest.raises(DLQItemNotFoundError):
            store.update_dlq_item(
                DeadLetterItem(
                    dlq_id="dlq_missing",
                    tx_id=tx.tx_id,
                    step_id="stp_missing",
                    step_index=1,
                    original_tool="t",
                    compensation_tool="u",
                    attempts=1,
                    last_error="err",
                )
            )


def test_crash_recovery_and_stale_cutoff_scoping() -> None:
    store, conn = _make_store()
    with store:
        tx_stale = store.create_transaction(Transaction(label="stale-tx"))
        tx_fresh = store.create_transaction(Transaction(label="fresh-tx"))

        s_exec = store.create_step(
            Step(
                tx_id=tx_stale.tx_id,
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
                tx_id=tx_stale.tx_id,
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
                tx_id=tx_stale.tx_id,
                step_index=3,
                tool_name="mail.send",
                tier=ReversibilityTier.IRREVERSIBLE,
                status=StepStatus.STAGED,
                idempotency_key="ik3",
                call_fingerprint="fp3",
            )
        )
        store.create_outbox_item(
            OutboxItem(
                tx_id=tx_stale.tx_id,
                step_id=s_obx.step_id,
                step_index=3,
                tool_name="mail.send",
                status=OutboxStatus.DISPATCHING,
            )
        )
        store.transition_transaction_status(
            tx_stale.tx_id,
            allowed_from=(TransactionStatus.ACTIVE,),
            new_status=TransactionStatus.COMMITTING,
        )

        # Fresh tx also has an executing step that should remain untouched when stale_after_seconds=60
        s_fresh = store.create_step(
            Step(
                tx_id=tx_fresh.tx_id,
                step_index=1,
                tool_name="b.create",
                tier=ReversibilityTier.REVERSIBLE,
                status=StepStatus.PENDING,
                idempotency_key="ik_fresh",
                call_fingerprint="fp_fresh",
            )
        )

        assert store.recover_interrupted(stale_after_seconds=60.0) == {
            "unknown_steps": 0,
            "failed_compensations": 0,
            "failed_outbox": 0,
            "failed_commits": 0,
        }

        # Age only tx_stale timestamps back by 120s
        old_iso = (utc_now() - timedelta(seconds=120)).isoformat(timespec="microseconds")
        with store.transaction():
            conn._raw.execute(
                "UPDATE steps SET started_at = ? WHERE tx_id = ?", (old_iso, tx_stale.tx_id)
            )
            conn._raw.execute(
                "UPDATE transactions SET updated_at = ? WHERE tx_id = ?",
                (old_iso, tx_stale.tx_id),
            )

        counts = store.recover_interrupted(stale_after_seconds=30.0)
        assert counts == {
            "unknown_steps": 1,
            "failed_compensations": 1,
            "failed_outbox": 1,
            "failed_commits": 1,
        }

        s_exec_after = store.get_step(s_exec.step_id)
        s_comp_after = store.get_step(s_comp.step_id)
        s_fresh_after = store.get_step(s_fresh.step_id)
        tx_stale_after = store.get_transaction(tx_stale.tx_id)
        assert s_exec_after is not None and s_exec_after.status == StepStatus.UNKNOWN
        assert s_comp_after is not None and s_comp_after.status == StepStatus.COMPENSATION_FAILED
        assert store.list_outbox_items(tx_stale.tx_id)[0].status == OutboxStatus.FAILED
        assert (
            tx_stale_after is not None and tx_stale_after.status == TransactionStatus.COMMIT_FAILED
        )
        # Fresh tx must NOT have been clobbered
        assert s_fresh_after is not None and s_fresh_after.status == StepStatus.PENDING

        # Scoped recovery for tx_fresh marks its pending step UNKNOWN
        recovered_fresh = store.mark_inflight_steps_unknown(tx_fresh.tx_id)
        assert [s.step_id for s in recovered_fresh] == [s_fresh.step_id]


def test_thread_safety_concurrent_reservations_and_cas_claims() -> None:
    store, _ = _make_store()
    with store:
        tx = store.create_transaction(
            Transaction(
                label="threaded",
                limits=TransactionLimits(max_steps=100, max_mutations=100),
            )
        )

        def reserve_and_log(i: int) -> int:
            idx = store.reserve_step_index(tx.tx_id, is_mutation=True)
            store.append_event(TxEvent(tx_id=tx.tx_id, event_type="tick", payload={"i": i}))
            return idx

        with ThreadPoolExecutor(max_workers=8) as pool:
            indices = list(pool.map(reserve_and_log, range(24)))

        assert sorted(indices) == list(range(1, 25))
        assert len(store.list_events(tx.tx_id)) == 24

        # Exactly one thread wins claim_step_for_compensation
        step = store.create_step(
            Step(
                tx_id=tx.tx_id,
                step_index=1,
                tool_name="crm.create",
                tier=ReversibilityTier.REVERSIBLE,
                status=StepStatus.COMPLETED,
                idempotency_key="ik_race",
                call_fingerprint="fp_race",
            )
        )
        barrier = threading.Barrier(6)

        def race_claim(_: int) -> bool:
            barrier.wait()
            return store.claim_step_for_compensation(step.step_id)

        with ThreadPoolExecutor(max_workers=6) as pool:
            wins = list(pool.map(race_claim, range(6)))
        assert wins.count(True) == 1
        assert wins.count(False) == 5


async def test_end_to_end_saga_engine_commit_and_rollback_on_postgres_store() -> None:
    manifest = load_manifest_from_yaml(
        """
version: "1"
tools:
  crm.get_deal:
    tier: read_only
  crm.update_deal:
    tier: reversible
    pre_fetch:
      tool: crm.get_deal
      arg_mapping:
        deal_id: "$.input.deal_id"
    compensate_with: crm.update_deal
    arg_mapping:
      deal_id: "$.input.deal_id"
      stage: "$.pre_state.stage"
  email.send:
    tier: irreversible
    execution_mode: defer_until_commit
"""
    )

    state = {"deal_1": "proposal"}
    emails_sent: list[dict[str, Any]] = []

    def get_deal(deal_id: str) -> dict[str, Any]:
        return {"deal_id": deal_id, "stage": state[deal_id]}

    def update_deal(deal_id: str, stage: str) -> dict[str, Any]:
        state[deal_id] = stage
        return {"deal_id": deal_id, "stage": stage}

    def send_email(to: str, body: str) -> dict[str, Any]:
        emails_sent.append({"to": to, "body": body})
        return {"sent": True, "to": to}

    executor = CallableToolExecutor(
        {
            "crm.get_deal": get_deal,
            "crm.update_deal": update_deal,
            "email.send": send_email,
        }
    )

    store, _ = _make_store()
    with store:
        engine = SagaEngine(store=store, manifest=manifest, executor=executor)

        # 1. Rollback path: update deal + stage email -> rollback restores deal & sends 0 emails
        tx1 = engine.begin(label="pg-rollback")
        await engine.call_tool(tx1.tx_id, "crm.update_deal", {"deal_id": "deal_1", "stage": "won"})
        await engine.call_tool(
            tx1.tx_id, "email.send", {"to": "ceo@example.com", "body": "Deal won"}
        )
        assert state["deal_1"] == "won"
        assert emails_sent == []

        rb = await engine.rollback(tx1.tx_id, reason="payment failed")
        assert rb.transaction.status == TransactionStatus.ROLLED_BACK
        assert len(rb.compensated_steps) == 1
        assert len(rb.discarded_outbox) == 1
        assert state["deal_1"] == "proposal"
        assert emails_sent == []

        # 2. Commit path: update deal + stage email -> commit flushes outbox
        tx2 = engine.begin(label="pg-commit")
        await engine.call_tool(tx2.tx_id, "crm.update_deal", {"deal_id": "deal_1", "stage": "won"})
        await engine.call_tool(
            tx2.tx_id, "email.send", {"to": "ceo@example.com", "body": "Deal won"}
        )
        cr = await engine.commit(tx2.tx_id)
        assert cr.transaction.status == TransactionStatus.COMMITTED
        assert len(cr.dispatched) == 1
        assert state["deal_1"] == "won"
        assert len(emails_sent) == 1
