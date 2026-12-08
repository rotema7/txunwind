"""Zero-config SQLite Write-Ahead Log (WAL) storage implementation."""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import threading
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from txunwind.errors import (
    DLQItemNotFoundError,
    GuardrailViolationError,
    TransactionNotFoundError,
    TransactionStateError,
    TxUnwindError,
)
from txunwind.idempotency import _normalize_for_json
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
    TransactionMode,
    TransactionStatus,
    TxEvent,
    utc_now,
)
from txunwind.store.base import _UNSET, WALStore

if TYPE_CHECKING:
    from collections.abc import Collection, Iterator

SCHEMA_VERSION = 2

_SCHEMA_V1 = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version     INTEGER PRIMARY KEY,
    applied_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS transactions (
    tx_id           TEXT PRIMARY KEY,
    status          TEXT NOT NULL,
    mode            TEXT NOT NULL DEFAULT 'normal',
    session_id      TEXT,
    label           TEXT,
    limits_json     TEXT NOT NULL,
    step_count      INTEGER NOT NULL DEFAULT 0,
    mutation_count  INTEGER NOT NULL DEFAULT 0,
    metadata_json   TEXT NOT NULL DEFAULT '{}',
    error           TEXT,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    completed_at    TEXT
);

CREATE INDEX IF NOT EXISTS idx_tx_status ON transactions(status);
CREATE INDEX IF NOT EXISTS idx_tx_session ON transactions(session_id)
    WHERE session_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS steps (
    step_id                  TEXT PRIMARY KEY,
    tx_id                    TEXT NOT NULL REFERENCES transactions(tx_id) ON DELETE CASCADE,
    step_index               INTEGER NOT NULL,
    tool_name                TEXT NOT NULL,
    tier                     TEXT NOT NULL,
    status                   TEXT NOT NULL,
    idempotency_key          TEXT NOT NULL,
    call_fingerprint         TEXT NOT NULL,
    input_args_json          TEXT NOT NULL,
    pre_state_json           TEXT,
    output_json              TEXT,
    error                    TEXT,
    compensation_tool        TEXT,
    compensation_args_json   TEXT,
    compensation_output_json TEXT,
    compensation_attempts    INTEGER NOT NULL DEFAULT 0,
    redacted_paths_json      TEXT NOT NULL DEFAULT '[]',
    started_at               TEXT NOT NULL,
    completed_at             TEXT,
    UNIQUE (tx_id, step_index),
    UNIQUE (tx_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_steps_tx_lifo ON steps(tx_id, step_index DESC);
CREATE INDEX IF NOT EXISTS idx_steps_tx_fingerprint ON steps(tx_id, call_fingerprint);

CREATE TABLE IF NOT EXISTS outbox_items (
    outbox_id              TEXT PRIMARY KEY,
    receipt_id             TEXT NOT NULL UNIQUE,
    tx_id                  TEXT NOT NULL REFERENCES transactions(tx_id) ON DELETE CASCADE,
    step_id                TEXT NOT NULL REFERENCES steps(step_id) ON DELETE CASCADE,
    step_index             INTEGER NOT NULL,
    tool_name              TEXT NOT NULL,
    args_json              TEXT NOT NULL,
    status                 TEXT NOT NULL,
    synthetic_receipt_json TEXT NOT NULL,
    execution_output_json  TEXT,
    error                  TEXT,
    attempts               INTEGER NOT NULL DEFAULT 0,
    created_at             TEXT NOT NULL,
    flushed_at             TEXT
);

CREATE INDEX IF NOT EXISTS idx_outbox_tx_status
    ON outbox_items(tx_id, status, step_index ASC);

CREATE TABLE IF NOT EXISTS dead_letter_queue (
    dlq_id                 TEXT PRIMARY KEY,
    tx_id                  TEXT NOT NULL REFERENCES transactions(tx_id) ON DELETE CASCADE,
    step_id                TEXT NOT NULL REFERENCES steps(step_id) ON DELETE CASCADE,
    step_index             INTEGER NOT NULL,
    original_tool          TEXT NOT NULL,
    compensation_tool      TEXT NOT NULL,
    compensation_args_json TEXT NOT NULL,
    pre_state_json         TEXT,
    original_output_json   TEXT,
    attempts               INTEGER NOT NULL,
    last_error             TEXT NOT NULL,
    error_history_json     TEXT NOT NULL DEFAULT '[]',
    status                 TEXT NOT NULL DEFAULT 'open',
    created_at             TEXT NOT NULL,
    resolved_at            TEXT
);

CREATE INDEX IF NOT EXISTS idx_dlq_status ON dead_letter_queue(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_dlq_tx ON dead_letter_queue(tx_id);

CREATE TABLE IF NOT EXISTS tx_events (
    event_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    tx_id         TEXT NOT NULL REFERENCES transactions(tx_id) ON DELETE CASCADE,
    step_id       TEXT,
    event_type    TEXT NOT NULL,
    payload_json  TEXT NOT NULL DEFAULT '{}',
    created_at    TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_tx ON tx_events(tx_id, event_id ASC);
"""

_SCHEMA_V2_INDEXES = """
CREATE INDEX IF NOT EXISTS idx_tx_created ON transactions(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_tx_status_created ON transactions(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_tx_session_status_created
    ON transactions(session_id, status, created_at DESC)
    WHERE session_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_steps_tx_fp_status
    ON steps(tx_id, call_fingerprint, status, step_index ASC);
CREATE INDEX IF NOT EXISTS idx_steps_tx_tier_status
    ON steps(tx_id, tier, status);
CREATE INDEX IF NOT EXISTS idx_steps_inflight
    ON steps(status)
    WHERE status IN ('pending', 'pre_fetching', 'executing');
CREATE INDEX IF NOT EXISTS idx_steps_compensating
    ON steps(status)
    WHERE status = 'compensating';
CREATE INDEX IF NOT EXISTS idx_dlq_tx_status_created
    ON dead_letter_queue(tx_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_outbox_dispatching
    ON outbox_items(status)
    WHERE status = 'dispatching';
CREATE INDEX IF NOT EXISTS idx_tx_committing
    ON transactions(status)
    WHERE status = 'committing';
"""


def _dumps(value: Any) -> str:
    normalized = _normalize_for_json(value)
    return json.dumps(
        normalized,
        separators=(",", ":"),
        sort_keys=True,
        allow_nan=False,
        default=str,
    )


def _dumps_opt(value: Any) -> str | None:
    if value is None:
        return None
    return _dumps(value)


def _loads_dict(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    loaded = json.loads(raw)
    return dict(loaded) if isinstance(loaded, dict) else {}


def _loads_opt_dict(raw: str | None) -> dict[str, Any] | None:
    if raw is None:
        return None
    loaded = json.loads(raw)
    return dict(loaded) if isinstance(loaded, dict) else {"value": loaded}


def _loads_str_list(raw: str | None) -> list[str]:
    if not raw:
        return []
    loaded = json.loads(raw)
    return [str(x) for x in loaded] if isinstance(loaded, list) else []


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


def _parse_dt(raw: str) -> datetime:
    return datetime.fromisoformat(raw)


def _parse_opt_dt(raw: str | None) -> datetime | None:
    return datetime.fromisoformat(raw) if raw is not None else None


class SQLiteWALStore(WALStore):
    """Thread-safe SQLite WAL-mode storage implementation."""

    def __init__(
        self,
        db_path: str | Path = ".txunwind/txunwind.db",
        *,
        synchronous: Literal["NORMAL", "FULL"] = "NORMAL",
    ) -> None:
        sync_upper = synchronous.upper()
        if sync_upper not in ("NORMAL", "FULL"):
            raise ValueError(f"synchronous must be 'NORMAL' or 'FULL', got {synchronous!r}")
        self._synchronous: Literal["NORMAL", "FULL"] = "FULL" if sync_upper == "FULL" else "NORMAL"
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        self._tx_depth = 0
        self._sidecars_chmodded = False
        self._is_memory = self.db_path == ":memory:"
        if not self._is_memory:
            path = Path(self.db_path).expanduser().resolve()
            path.parent.mkdir(parents=True, exist_ok=True)
            self.db_path = str(path)

        # Use explicit transaction management (isolation_level=None) so batching with
        # BEGIN IMMEDIATE is deterministic and read queries never trigger implicit transactions.
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._configure_connection()
        self.initialize()
        self._chmod_db_files()

    def __enter__(self) -> SQLiteWALStore:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _chmod_db_files(self) -> None:
        if self._is_memory or os.name != "posix":
            self._sidecars_chmodded = True
            return
        targets = (self.db_path, f"{self.db_path}-wal", f"{self.db_path}-shm")
        all_exist = True
        for target in targets:
            if os.path.exists(target):
                with contextlib.suppress(OSError):
                    os.chmod(target, 0o600)
            else:
                all_exist = False
        if all_exist:
            self._sidecars_chmodded = True

    def _configure_connection(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA foreign_keys = ON;")
            self._conn.execute("PRAGMA busy_timeout = 5000;")
            self._conn.execute("PRAGMA temp_store = MEMORY;")
            if not self._is_memory:
                row = self._conn.execute("PRAGMA journal_mode;").fetchone()
                cur_mode = str(row[0]).lower() if row else ""
                if cur_mode != "wal":
                    self._conn.execute("PRAGMA journal_mode = WAL;")
                self._conn.execute(f"PRAGMA synchronous = {self._synchronous};")

    @contextlib.contextmanager
    def transaction(self) -> Iterator[None]:
        """Run one or more SQLite operations inside a single atomic BEGIN IMMEDIATE transaction."""
        with self._lock:
            is_outer = self._tx_depth == 0
            if is_outer:
                self._conn.execute("BEGIN IMMEDIATE;")
            self._tx_depth += 1
            try:
                yield
            except BaseException:
                self._tx_depth -= 1
                if is_outer:
                    with contextlib.suppress(sqlite3.Error):
                        self._conn.execute("ROLLBACK;")
                raise
            else:
                self._tx_depth -= 1
                if is_outer:
                    self._conn.execute("COMMIT;")
                    if not self._sidecars_chmodded:
                        self._chmod_db_files()

    def _current_schema_version(self) -> int:
        try:
            row = self._conn.execute("SELECT MAX(version) AS v FROM schema_migrations").fetchone()
        except sqlite3.OperationalError:
            return 0
        return int(row["v"]) if row and row["v"] is not None else 0

    def initialize(self) -> None:
        with self._lock:
            # Fast read-only check avoids acquiring a write/DDL lock on already-migrated DBs.
            current = self._current_schema_version()
            if current >= SCHEMA_VERSION:
                return
            if current < 1:
                self._conn.executescript(_SCHEMA_V1)
            if current < 2:
                self._conn.executescript(_SCHEMA_V2_INDEXES)
            with self.transaction():
                self._conn.execute(
                    "INSERT OR IGNORE INTO schema_migrations (version, applied_at) VALUES (?, ?)",
                    (SCHEMA_VERSION, utc_now().isoformat()),
                )

    def close(self) -> None:
        with self._lock:
            self._chmod_db_files()
            self._conn.close()

    # --- Transactions ---

    def create_transaction(self, tx: Transaction) -> Transaction:
        with self.transaction():
            self._conn.execute(
                """
                INSERT INTO transactions (
                    tx_id, status, mode, session_id, label, limits_json,
                    step_count, mutation_count, metadata_json, error,
                    created_at, updated_at, completed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    tx.tx_id,
                    tx.status.value,
                    tx.mode.value,
                    tx.session_id,
                    tx.label,
                    tx.limits.model_dump_json(),
                    tx.step_count,
                    tx.mutation_count,
                    _dumps(tx.metadata),
                    tx.error,
                    tx.created_at.isoformat(),
                    tx.updated_at.isoformat(),
                    _iso(tx.completed_at),
                ),
            )
        return tx

    def get_transaction(self, tx_id: str) -> Transaction | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM transactions WHERE tx_id = ?", (tx_id,)
            ).fetchone()
        return self._row_to_transaction(row) if row is not None else None

    def get_active_transaction_for_session(self, session_id: str) -> Transaction | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM transactions
                WHERE session_id = ? AND status IN (?, ?)
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (
                    session_id,
                    TransactionStatus.ACTIVE.value,
                    TransactionStatus.AWAITING_APPROVAL.value,
                ),
            ).fetchone()
        return self._row_to_transaction(row) if row is not None else None

    def list_transactions(
        self,
        *,
        status: TransactionStatus | None = None,
        limit: int = 50,
    ) -> list[Transaction]:
        with self._lock:
            if status is not None:
                rows = self._conn.execute(
                    "SELECT * FROM transactions WHERE status = ? ORDER BY created_at DESC LIMIT ?",
                    (status.value, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM transactions ORDER BY created_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [self._row_to_transaction(r) for r in rows]

    def update_transaction(self, tx: Transaction) -> Transaction:
        tx.updated_at = utc_now()
        with self.transaction():
            cur = self._conn.execute(
                """
                UPDATE transactions
                SET status = ?, mode = ?, session_id = ?, label = ?, limits_json = ?,
                    step_count = MAX(step_count, ?), mutation_count = MAX(mutation_count, ?),
                    metadata_json = ?, error = ?, updated_at = ?, completed_at = ?
                WHERE tx_id = ?
                """,
                (
                    tx.status.value,
                    tx.mode.value,
                    tx.session_id,
                    tx.label,
                    tx.limits.model_dump_json(),
                    tx.step_count,
                    tx.mutation_count,
                    _dumps(tx.metadata),
                    tx.error,
                    tx.updated_at.isoformat(),
                    _iso(tx.completed_at),
                    tx.tx_id,
                ),
            )
            if cur.rowcount == 0:
                raise TransactionNotFoundError(tx.tx_id)
        return tx

    def transition_transaction_status(
        self,
        tx_id: str,
        *,
        allowed_from: Collection[TransactionStatus],
        new_status: TransactionStatus,
        error: str | None = _UNSET,
        completed_at: datetime | None = _UNSET,
    ) -> Transaction:
        now = utc_now().isoformat()
        allowed_values = [s.value for s in allowed_from]
        if not allowed_values:
            raise TransactionStateError(
                f"Cannot transition transaction '{tx_id}' to '{new_status.value}'."
            )
        placeholders = ",".join("?" for _ in allowed_values)
        set_clauses = ["status = ?", "updated_at = ?"]
        params: list[Any] = [new_status.value, now]
        if error is not _UNSET:
            set_clauses.append("error = ?")
            params.append(error)
        if completed_at is not _UNSET:
            set_clauses.append("completed_at = ?")
            params.append(_iso(completed_at))
        params.append(tx_id)
        params.extend(allowed_values)

        with self.transaction():
            row = self._conn.execute(
                f"""
                UPDATE transactions
                SET {", ".join(set_clauses)}
                WHERE tx_id = ? AND status IN ({placeholders})
                RETURNING *
                """,
                params,
            ).fetchone()
            if row is not None:
                return self._row_to_transaction(row)

            existing = self._conn.execute(
                "SELECT status FROM transactions WHERE tx_id = ?", (tx_id,)
            ).fetchone()
            if existing is None:
                raise TransactionNotFoundError(tx_id)
            raise TransactionStateError(
                f"Cannot transition transaction '{tx_id}' from '{existing['status']}' "
                f"to '{new_status.value}'."
            )

    def reserve_step_index(
        self,
        tx_id: str,
        *,
        is_mutation: bool,
        max_steps: int | None = None,
        max_mutations: int | None = None,
    ) -> int:
        now = utc_now().isoformat()
        mut_inc = 1 if is_mutation else 0
        with self.transaction():
            where_clauses = ["tx_id = ?", "status = ?"]
            params: list[Any] = [mut_inc, now, tx_id, TransactionStatus.ACTIVE.value]
            if max_steps is not None:
                where_clauses.append("step_count < ?")
                params.append(max_steps)
            if is_mutation and max_mutations is not None:
                where_clauses.append("mutation_count < ?")
                params.append(max_mutations)

            row = self._conn.execute(
                f"""
                UPDATE transactions
                SET step_count = step_count + 1,
                    mutation_count = mutation_count + ?,
                    updated_at = ?
                WHERE {" AND ".join(where_clauses)}
                RETURNING step_count
                """,
                params,
            ).fetchone()
            if row is not None:
                return int(row["step_count"])

            existing = self._conn.execute(
                "SELECT status, step_count, mutation_count FROM transactions WHERE tx_id = ?",
                (tx_id,),
            ).fetchone()
            if existing is None:
                raise TransactionNotFoundError(tx_id)
            if str(existing["status"]) != TransactionStatus.ACTIVE.value:
                raise TransactionStateError(
                    f"Cannot reserve step on transaction '{tx_id}' in status "
                    f"'{existing['status']}'."
                )
            if max_steps is not None and int(existing["step_count"]) >= max_steps:
                raise GuardrailViolationError(
                    tx_id,
                    f"max_steps limit reached ({existing['step_count']}/{max_steps})",
                )
            if (
                is_mutation
                and max_mutations is not None
                and int(existing["mutation_count"]) >= max_mutations
            ):
                raise GuardrailViolationError(
                    tx_id,
                    f"max_mutations limit reached ({existing['mutation_count']}/{max_mutations})",
                )
            raise TransactionStateError(f"Failed to reserve step index for transaction '{tx_id}'.")

    # --- Steps ---

    def create_step(self, step: Step) -> Step:
        with self.transaction():
            self._conn.execute(
                """
                INSERT INTO steps (
                    step_id, tx_id, step_index, tool_name, tier, status,
                    idempotency_key, call_fingerprint, input_args_json,
                    pre_state_json, output_json, error,
                    compensation_tool, compensation_args_json, compensation_output_json,
                    compensation_attempts, redacted_paths_json, started_at, completed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    step.step_id,
                    step.tx_id,
                    step.step_index,
                    step.tool_name,
                    step.tier.value,
                    step.status.value,
                    step.idempotency_key,
                    step.call_fingerprint,
                    _dumps(step.input_args),
                    _dumps_opt(step.pre_state),
                    _dumps_opt(step.output),
                    step.error,
                    step.compensation_tool,
                    _dumps_opt(step.compensation_args),
                    _dumps_opt(step.compensation_output),
                    step.compensation_attempts,
                    _dumps(step.redacted_paths),
                    step.started_at.isoformat(),
                    _iso(step.completed_at),
                ),
            )
        return step

    def update_step(self, step: Step) -> Step:
        with self.transaction():
            cur = self._conn.execute(
                """
                UPDATE steps
                SET status = ?, pre_state_json = ?, output_json = ?, error = ?,
                    compensation_tool = ?, compensation_args_json = ?,
                    compensation_output_json = ?, compensation_attempts = ?,
                    redacted_paths_json = ?, started_at = ?, completed_at = ?
                WHERE step_id = ?
                """,
                (
                    step.status.value,
                    _dumps_opt(step.pre_state),
                    _dumps_opt(step.output),
                    step.error,
                    step.compensation_tool,
                    _dumps_opt(step.compensation_args),
                    _dumps_opt(step.compensation_output),
                    step.compensation_attempts,
                    _dumps(step.redacted_paths),
                    step.started_at.isoformat(),
                    _iso(step.completed_at),
                    step.step_id,
                ),
            )
            if cur.rowcount == 0:
                raise TxUnwindError(f"Step '{step.step_id}' was not found in the WAL store.")
        return step

    def get_step(self, step_id: str) -> Step | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM steps WHERE step_id = ?", (step_id,)).fetchone()
        return self._row_to_step(row) if row is not None else None

    def list_steps(
        self,
        tx_id: str,
        *,
        reverse: bool = False,
        exclude_tiers: Collection[ReversibilityTier] | None = None,
        statuses: Collection[StepStatus] | None = None,
    ) -> list[Step]:
        order = "DESC" if reverse else "ASC"
        clauses = ["tx_id = ?"]
        params: list[Any] = [tx_id]
        if exclude_tiers:
            tier_vals = [t.value for t in exclude_tiers]
            clauses.append(f"tier NOT IN ({','.join('?' for _ in tier_vals)})")
            params.extend(tier_vals)
        if statuses:
            status_vals = [s.value for s in statuses]
            clauses.append(f"status IN ({','.join('?' for _ in status_vals)})")
            params.extend(status_vals)
        where = " AND ".join(clauses)
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM steps WHERE {where} ORDER BY step_index {order}",
                params,
            ).fetchall()
        return [self._row_to_step(r) for r in rows]

    def count_steps(
        self,
        tx_id: str,
        *,
        tier: ReversibilityTier | None = None,
        status: StepStatus | None = None,
    ) -> int:
        clauses = ["tx_id = ?"]
        params: list[Any] = [tx_id]
        if tier is not None:
            clauses.append("tier = ?")
            params.append(tier.value)
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        where = " AND ".join(clauses)
        with self._lock:
            row = self._conn.execute(f"SELECT COUNT(*) FROM steps WHERE {where}", params).fetchone()
        return int(row[0]) if row is not None else 0

    def find_step_by_idempotency_key(self, tx_id: str, idempotency_key: str) -> Step | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM steps WHERE tx_id = ? AND idempotency_key = ? LIMIT 1",
                (tx_id, idempotency_key),
            ).fetchone()
        return self._row_to_step(row) if row is not None else None

    def find_step_by_fingerprint(
        self,
        tx_id: str,
        call_fingerprint: str,
        *,
        include_inflight: bool = False,
    ) -> Step | None:
        statuses: tuple[str, ...]
        if include_inflight:
            statuses = (
                StepStatus.PENDING.value,
                StepStatus.PRE_FETCHING.value,
                StepStatus.EXECUTING.value,
                StepStatus.COMPLETED.value,
                StepStatus.STAGED.value,
            )
        else:
            statuses = (StepStatus.COMPLETED.value, StepStatus.STAGED.value)
        placeholders = ",".join("?" for _ in statuses)
        with self._lock:
            row = self._conn.execute(
                f"""
                SELECT * FROM steps
                WHERE tx_id = ? AND call_fingerprint = ? AND status IN ({placeholders})
                ORDER BY step_index ASC
                LIMIT 1
                """,
                (tx_id, call_fingerprint, *statuses),
            ).fetchone()
        return self._row_to_step(row) if row is not None else None

    def claim_step_for_compensation(self, step_id: str) -> bool:
        with self.transaction():
            cur = self._conn.execute(
                """
                UPDATE steps
                SET status = ?
                WHERE step_id = ? AND status = ?
                """,
                (StepStatus.COMPENSATING.value, step_id, StepStatus.COMPLETED.value),
            )
            return cur.rowcount == 1

    def mark_inflight_steps_unknown(
        self,
        tx_id: str | None = None,
        *,
        stale_after_seconds: float | None = None,
    ) -> list[Step]:
        now_dt = utc_now()
        now = now_dt.isoformat()
        # Use literal status values matching partial index idx_steps_inflight.
        clauses = ["status IN ('pending', 'pre_fetching', 'executing')"]
        params: list[Any] = [StepStatus.UNKNOWN.value, now]
        if tx_id is not None:
            clauses.append("tx_id = ?")
            params.append(tx_id)
        if stale_after_seconds is not None:
            cutoff = (now_dt - timedelta(seconds=stale_after_seconds)).isoformat()
            clauses.append("started_at <= ?")
            params.append(cutoff)
        where = " AND ".join(clauses)
        with self.transaction():
            rows = self._conn.execute(
                f"""
                UPDATE steps
                SET status = ?,
                    error = COALESCE(error, 'Process interrupted while step was in-flight'),
                    completed_at = COALESCE(completed_at, ?)
                WHERE {where}
                RETURNING *
                """,
                params,
            ).fetchall()
        return [self._row_to_step(r) for r in rows]

    def recover_interrupted(
        self,
        tx_id: str | None = None,
        *,
        stale_after_seconds: float | None = None,
    ) -> dict[str, int]:
        now_dt = utc_now()
        now = now_dt.isoformat()
        cutoff = (
            (now_dt - timedelta(seconds=stale_after_seconds)).isoformat()
            if stale_after_seconds is not None
            else None
        )

        with self.transaction():
            unknown = self.mark_inflight_steps_unknown(
                tx_id, stale_after_seconds=stale_after_seconds
            )

            # 1. Interrupted COMPENSATING steps -> COMPENSATION_FAILED
            comp_clauses = ["status = 'compensating'"]
            comp_params: list[Any] = [StepStatus.COMPENSATION_FAILED.value, now]
            if tx_id is not None:
                comp_clauses.append("tx_id = ?")
                comp_params.append(tx_id)
            if cutoff is not None:
                comp_clauses.append(
                    "EXISTS (SELECT 1 FROM transactions t WHERE t.tx_id = steps.tx_id "
                    "AND t.updated_at <= ?)"
                )
                comp_params.append(cutoff)
            comp_cur = self._conn.execute(
                f"""
                UPDATE steps
                SET status = ?,
                    error = COALESCE(error, 'Process interrupted during compensation'),
                    completed_at = COALESCE(completed_at, ?)
                WHERE {" AND ".join(comp_clauses)}
                """,
                comp_params,
            )

            # 2. Interrupted DISPATCHING outbox items -> FAILED
            obx_clauses = ["status = 'dispatching'"]
            obx_params: list[Any] = [OutboxStatus.FAILED.value]
            if tx_id is not None:
                obx_clauses.append("tx_id = ?")
                obx_params.append(tx_id)
            if cutoff is not None:
                obx_clauses.append(
                    "EXISTS (SELECT 1 FROM transactions t WHERE t.tx_id = outbox_items.tx_id "
                    "AND t.updated_at <= ?)"
                )
                obx_params.append(cutoff)
            obx_cur = self._conn.execute(
                f"""
                UPDATE outbox_items
                SET status = ?,
                    error = COALESCE(error, 'Process interrupted while dispatching outbox item')
                WHERE {" AND ".join(obx_clauses)}
                """,
                obx_params,
            )

            # 3. Interrupted COMMITTING transactions -> COMMIT_FAILED
            tx_clauses = ["status = 'committing'"]
            tx_params: list[Any] = [TransactionStatus.COMMIT_FAILED.value, now]
            if tx_id is not None:
                tx_clauses.append("tx_id = ?")
                tx_params.append(tx_id)
            if cutoff is not None:
                tx_clauses.append("updated_at <= ?")
                tx_params.append(cutoff)
            tx_cur = self._conn.execute(
                f"""
                UPDATE transactions
                SET status = ?,
                    error = COALESCE(error, 'Process interrupted during commit'),
                    updated_at = ?
                WHERE {" AND ".join(tx_clauses)}
                """,
                tx_params,
            )

        return {
            "unknown_steps": len(unknown),
            "failed_compensations": comp_cur.rowcount,
            "failed_outbox": obx_cur.rowcount,
            "failed_commits": tx_cur.rowcount,
        }

    # --- Outbox ---

    def create_outbox_item(self, item: OutboxItem) -> OutboxItem:
        with self.transaction():
            self._conn.execute(
                """
                INSERT INTO outbox_items (
                    outbox_id, receipt_id, tx_id, step_id, step_index, tool_name,
                    args_json, status, synthetic_receipt_json, execution_output_json,
                    error, attempts, created_at, flushed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item.outbox_id,
                    item.receipt_id,
                    item.tx_id,
                    item.step_id,
                    item.step_index,
                    item.tool_name,
                    _dumps(item.args),
                    item.status.value,
                    _dumps(item.synthetic_receipt),
                    _dumps_opt(item.execution_output),
                    item.error,
                    item.attempts,
                    item.created_at.isoformat(),
                    _iso(item.flushed_at),
                ),
            )
        return item

    def update_outbox_item(self, item: OutboxItem) -> OutboxItem:
        with self.transaction():
            cur = self._conn.execute(
                """
                UPDATE outbox_items
                SET status = ?, execution_output_json = ?, error = ?,
                    attempts = ?, flushed_at = ?
                WHERE outbox_id = ?
                """,
                (
                    item.status.value,
                    _dumps_opt(item.execution_output),
                    item.error,
                    item.attempts,
                    _iso(item.flushed_at),
                    item.outbox_id,
                ),
            )
            if cur.rowcount == 0:
                raise TxUnwindError(
                    f"Outbox item '{item.outbox_id}' was not found in the WAL store."
                )
        return item

    def list_outbox_items(
        self,
        tx_id: str,
        *,
        status: OutboxStatus | None = None,
    ) -> list[OutboxItem]:
        with self._lock:
            if status is not None:
                rows = self._conn.execute(
                    """
                    SELECT * FROM outbox_items
                    WHERE tx_id = ? AND status = ?
                    ORDER BY step_index ASC
                    """,
                    (tx_id, status.value),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM outbox_items WHERE tx_id = ? ORDER BY step_index ASC",
                    (tx_id,),
                ).fetchall()
        return [self._row_to_outbox_item(r) for r in rows]

    def count_outbox_items(
        self,
        tx_id: str,
        *,
        status: OutboxStatus | None = None,
    ) -> int:
        with self._lock:
            if status is not None:
                row = self._conn.execute(
                    "SELECT COUNT(*) FROM outbox_items WHERE tx_id = ? AND status = ?",
                    (tx_id, status.value),
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT COUNT(*) FROM outbox_items WHERE tx_id = ?",
                    (tx_id,),
                ).fetchone()
        return int(row[0]) if row is not None else 0

    # --- Dead Letter Queue ---

    def create_dlq_item(self, item: DeadLetterItem) -> DeadLetterItem:
        with self.transaction():
            self._conn.execute(
                """
                INSERT INTO dead_letter_queue (
                    dlq_id, tx_id, step_id, step_index, original_tool,
                    compensation_tool, compensation_args_json, pre_state_json,
                    original_output_json, attempts, last_error, error_history_json,
                    status, created_at, resolved_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item.dlq_id,
                    item.tx_id,
                    item.step_id,
                    item.step_index,
                    item.original_tool,
                    item.compensation_tool,
                    _dumps(item.compensation_args),
                    _dumps_opt(item.pre_state),
                    _dumps_opt(item.original_output),
                    item.attempts,
                    item.last_error,
                    _dumps(item.error_history),
                    item.status.value,
                    item.created_at.isoformat(),
                    _iso(item.resolved_at),
                ),
            )
        return item

    def update_dlq_item(self, item: DeadLetterItem) -> DeadLetterItem:
        with self.transaction():
            cur = self._conn.execute(
                """
                UPDATE dead_letter_queue
                SET compensation_tool = ?, compensation_args_json = ?,
                    attempts = ?, last_error = ?, error_history_json = ?,
                    status = ?, resolved_at = ?
                WHERE dlq_id = ?
                """,
                (
                    item.compensation_tool,
                    _dumps(item.compensation_args),
                    item.attempts,
                    item.last_error,
                    _dumps(item.error_history),
                    item.status.value,
                    _iso(item.resolved_at),
                    item.dlq_id,
                ),
            )
            if cur.rowcount == 0:
                raise DLQItemNotFoundError(item.dlq_id)
        return item

    def get_dlq_item(self, dlq_id: str) -> DeadLetterItem | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM dead_letter_queue WHERE dlq_id = ?", (dlq_id,)
            ).fetchone()
        return self._row_to_dlq_item(row) if row is not None else None

    def list_dlq_items(
        self,
        *,
        tx_id: str | None = None,
        status: DLQStatus | None = None,
        limit: int = 100,
    ) -> list[DeadLetterItem]:
        clauses: list[str] = []
        params: list[Any] = []
        if tx_id is not None:
            clauses.append("tx_id = ?")
            params.append(tx_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM dead_letter_queue {where} ORDER BY created_at DESC LIMIT ?",
                params,
            ).fetchall()
        return [self._row_to_dlq_item(r) for r in rows]

    # --- Audit Events ---

    def append_event(self, event: TxEvent) -> TxEvent:
        with self.transaction():
            cur = self._conn.execute(
                """
                INSERT INTO tx_events (tx_id, step_id, event_type, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    event.tx_id,
                    event.step_id,
                    event.event_type,
                    _dumps(event.payload),
                    event.created_at.isoformat(),
                ),
            )
            event.event_id = int(cur.lastrowid) if cur.lastrowid is not None else None
        return event

    def list_events(self, tx_id: str) -> list[TxEvent]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tx_events WHERE tx_id = ? ORDER BY event_id ASC",
                (tx_id,),
            ).fetchall()
        return [
            TxEvent(
                event_id=int(r["event_id"]),
                tx_id=str(r["tx_id"]),
                step_id=str(r["step_id"]) if r["step_id"] is not None else None,
                event_type=str(r["event_type"]),
                payload=_loads_dict(r["payload_json"]),
                created_at=_parse_dt(str(r["created_at"])),
            )
            for r in rows
        ]

    # --- Row Mappers ---

    @staticmethod
    def _row_to_transaction(row: sqlite3.Row) -> Transaction:
        return Transaction(
            tx_id=str(row["tx_id"]),
            status=TransactionStatus(str(row["status"])),
            mode=TransactionMode(str(row["mode"])),
            session_id=str(row["session_id"]) if row["session_id"] is not None else None,
            label=str(row["label"]) if row["label"] is not None else None,
            limits=TransactionLimits.model_validate_json(str(row["limits_json"])),
            step_count=int(row["step_count"]),
            mutation_count=int(row["mutation_count"]),
            metadata=_loads_dict(row["metadata_json"]),
            error=str(row["error"]) if row["error"] is not None else None,
            created_at=_parse_dt(str(row["created_at"])),
            updated_at=_parse_dt(str(row["updated_at"])),
            completed_at=_parse_opt_dt(row["completed_at"]),
        )

    @staticmethod
    def _row_to_step(row: sqlite3.Row) -> Step:
        return Step(
            step_id=str(row["step_id"]),
            tx_id=str(row["tx_id"]),
            step_index=int(row["step_index"]),
            tool_name=str(row["tool_name"]),
            tier=ReversibilityTier(str(row["tier"])),
            status=StepStatus(str(row["status"])),
            idempotency_key=str(row["idempotency_key"]),
            call_fingerprint=str(row["call_fingerprint"]),
            input_args=_loads_dict(row["input_args_json"]),
            pre_state=_loads_opt_dict(row["pre_state_json"]),
            output=_loads_opt_dict(row["output_json"]),
            error=str(row["error"]) if row["error"] is not None else None,
            compensation_tool=(
                str(row["compensation_tool"]) if row["compensation_tool"] is not None else None
            ),
            compensation_args=_loads_opt_dict(row["compensation_args_json"]),
            compensation_output=_loads_opt_dict(row["compensation_output_json"]),
            compensation_attempts=int(row["compensation_attempts"]),
            redacted_paths=_loads_str_list(row["redacted_paths_json"]),
            started_at=_parse_dt(str(row["started_at"])),
            completed_at=_parse_opt_dt(row["completed_at"]),
        )

    @staticmethod
    def _row_to_outbox_item(row: sqlite3.Row) -> OutboxItem:
        return OutboxItem(
            outbox_id=str(row["outbox_id"]),
            receipt_id=str(row["receipt_id"]),
            tx_id=str(row["tx_id"]),
            step_id=str(row["step_id"]),
            step_index=int(row["step_index"]),
            tool_name=str(row["tool_name"]),
            args=_loads_dict(row["args_json"]),
            status=OutboxStatus(str(row["status"])),
            synthetic_receipt=_loads_dict(row["synthetic_receipt_json"]),
            execution_output=_loads_opt_dict(row["execution_output_json"]),
            error=str(row["error"]) if row["error"] is not None else None,
            attempts=int(row["attempts"]),
            created_at=_parse_dt(str(row["created_at"])),
            flushed_at=_parse_opt_dt(row["flushed_at"]),
        )

    @staticmethod
    def _row_to_dlq_item(row: sqlite3.Row) -> DeadLetterItem:
        return DeadLetterItem(
            dlq_id=str(row["dlq_id"]),
            tx_id=str(row["tx_id"]),
            step_id=str(row["step_id"]),
            step_index=int(row["step_index"]),
            original_tool=str(row["original_tool"]),
            compensation_tool=str(row["compensation_tool"]),
            compensation_args=_loads_dict(row["compensation_args_json"]),
            pre_state=_loads_opt_dict(row["pre_state_json"]),
            original_output=_loads_opt_dict(row["original_output_json"]),
            attempts=int(row["attempts"]),
            last_error=str(row["last_error"]),
            error_history=_loads_str_list(row["error_history_json"]),
            status=DLQStatus(str(row["status"])),
            created_at=_parse_dt(str(row["created_at"])),
            resolved_at=_parse_opt_dt(row["resolved_at"]),
        )
