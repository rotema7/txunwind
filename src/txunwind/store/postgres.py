"""Production-grade PostgreSQL Write-Ahead Log (WAL) storage implementation.

Uses the permissive-licensed ``pg8000`` (BSD-3-Clause) pure-Python DB-API 2.0 driver
when connecting by DSN, and also accepts any injected PEP 249 DB-API 2.0 ``connection``
or ``connection_factory`` (for example, from SQLAlchemy or a custom connection pool).
"""

from __future__ import annotations

import contextlib
import getpass
import json
import os
import shlex
import ssl
import threading
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, unquote, urlparse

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
    from collections.abc import Callable, Collection, Iterator, Sequence

SCHEMA_VERSION = 2

_SCHEMA_V1_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS schema_migrations (
        version     INTEGER PRIMARY KEY,
        applied_at  TIMESTAMPTZ NOT NULL
    )
    """,
    """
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
        created_at      TIMESTAMPTZ NOT NULL,
        updated_at      TIMESTAMPTZ NOT NULL,
        completed_at    TIMESTAMPTZ
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_tx_status ON transactions(status)",
    """
    CREATE INDEX IF NOT EXISTS idx_tx_session ON transactions(session_id)
        WHERE session_id IS NOT NULL
    """,
    """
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
        started_at               TIMESTAMPTZ NOT NULL,
        completed_at             TIMESTAMPTZ,
        UNIQUE (tx_id, step_index),
        UNIQUE (tx_id, idempotency_key)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_steps_tx_lifo ON steps(tx_id, step_index DESC)",
    "CREATE INDEX IF NOT EXISTS idx_steps_tx_fingerprint ON steps(tx_id, call_fingerprint)",
    """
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
        created_at             TIMESTAMPTZ NOT NULL,
        flushed_at             TIMESTAMPTZ
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_outbox_tx_status
        ON outbox_items(tx_id, status, step_index ASC)
    """,
    """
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
        created_at             TIMESTAMPTZ NOT NULL,
        resolved_at            TIMESTAMPTZ
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dlq_status ON dead_letter_queue(status, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_dlq_tx ON dead_letter_queue(tx_id)",
    """
    CREATE TABLE IF NOT EXISTS tx_events (
        event_id      BIGSERIAL PRIMARY KEY,
        tx_id         TEXT NOT NULL REFERENCES transactions(tx_id) ON DELETE CASCADE,
        step_id       TEXT,
        event_type    TEXT NOT NULL,
        payload_json  TEXT NOT NULL DEFAULT '{}',
        created_at    TIMESTAMPTZ NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_events_tx ON tx_events(tx_id, event_id ASC)",
)

_SCHEMA_V2_STATEMENTS: tuple[str, ...] = (
    "CREATE INDEX IF NOT EXISTS idx_tx_created ON transactions(created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_tx_status_created ON transactions(status, created_at DESC)",
    """
    CREATE INDEX IF NOT EXISTS idx_tx_session_status_created
        ON transactions(session_id, status, created_at DESC)
        WHERE session_id IS NOT NULL
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_steps_tx_fp_status
        ON steps(tx_id, call_fingerprint, status, step_index ASC)
    """,
    "CREATE INDEX IF NOT EXISTS idx_steps_tx_tier_status ON steps(tx_id, tier, status)",
    """
    CREATE INDEX IF NOT EXISTS idx_steps_inflight
        ON steps(status)
        WHERE status IN ('pending', 'pre_fetching', 'executing')
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_steps_compensating
        ON steps(status)
        WHERE status = 'compensating'
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_dlq_tx_status_created
        ON dead_letter_queue(tx_id, status, created_at DESC)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_outbox_dispatching
        ON outbox_items(status)
        WHERE status = 'dispatching'
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_tx_committing
        ON transactions(status)
        WHERE status = 'committing'
    """,
)

_TX_COLUMNS = (
    "tx_id, status, mode, session_id, label, limits_json, step_count, "
    "mutation_count, metadata_json, error, created_at, updated_at, completed_at"
)

_STEP_COLUMNS = (
    "step_id, tx_id, step_index, tool_name, tier, status, idempotency_key, "
    "call_fingerprint, input_args_json, pre_state_json, output_json, error, "
    "compensation_tool, compensation_args_json, compensation_output_json, "
    "compensation_attempts, redacted_paths_json, started_at, completed_at"
)

_OUTBOX_COLUMNS = (
    "outbox_id, receipt_id, tx_id, step_id, step_index, tool_name, args_json, "
    "status, synthetic_receipt_json, execution_output_json, error, attempts, "
    "created_at, flushed_at"
)

_DLQ_COLUMNS = (
    "dlq_id, tx_id, step_id, step_index, original_tool, compensation_tool, "
    "compensation_args_json, pre_state_json, original_output_json, attempts, "
    "last_error, error_history_json, status, created_at, resolved_at"
)

_EVENT_COLUMNS = "event_id, tx_id, step_id, event_type, payload_json, created_at"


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


def _loads_dict(raw: dict[str, Any] | str | None) -> dict[str, Any]:
    if raw is None or raw == "":
        return {}
    if isinstance(raw, dict):
        return dict(raw)
    loaded = json.loads(raw)
    return dict(loaded) if isinstance(loaded, dict) else {}


def _loads_opt_dict(raw: dict[str, Any] | str | None) -> dict[str, Any] | None:
    if raw is None:
        return None
    if isinstance(raw, dict):
        return dict(raw)
    loaded = json.loads(raw)
    return dict(loaded) if isinstance(loaded, dict) else {"value": loaded}


def _loads_str_list(raw: list[Any] | str | None) -> list[str]:
    if raw is None or raw == "":
        return []
    if isinstance(raw, list):
        return [str(x) for x in raw]
    loaded = json.loads(raw)
    return [str(x) for x in loaded] if isinstance(loaded, list) else []


def _as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _as_utc_opt(dt: datetime | None) -> datetime | None:
    return _as_utc(dt) if dt is not None else None


def _parse_dt(raw: datetime | str) -> datetime:
    if isinstance(raw, datetime):
        return _as_utc(raw)
    return _as_utc(datetime.fromisoformat(raw))


def _parse_opt_dt(raw: datetime | str | None) -> datetime | None:
    if raw is None:
        return None
    return _parse_dt(raw)


def _build_ssl_context(
    sslmode: str | None,
    sslrootcert: str | None = None,
) -> ssl.SSLContext | None:
    if sslmode is None:
        return None
    mode = sslmode.strip().lower()
    if mode in ("disable", "allow", "prefer"):
        return None
    if mode == "require":
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx
    if mode == "verify-ca":
        ctx = ssl.create_default_context(cafile=sslrootcert)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_REQUIRED
        return ctx
    if mode == "verify-full":
        ctx = ssl.create_default_context(cafile=sslrootcert)
        ctx.check_hostname = True
        ctx.verify_mode = ssl.CERT_REQUIRED
        return ctx
    raise ValueError(
        f"Unsupported PostgreSQL sslmode {sslmode!r}. "
        "Expected one of: disable, allow, prefer, require, verify-ca, verify-full."
    )


def _resolve_unix_sock(host_path: str, port: int) -> str:
    path = Path(host_path)
    if path.name.startswith(".s.PGSQL."):
        return str(path)
    return str(path / f".s.PGSQL.{port}")


def _parse_postgres_dsn(dsn: str) -> dict[str, Any]:
    """Parse a PostgreSQL URL or libpq key=value DSN into ``pg8000.dbapi.connect`` kwargs."""
    stripped = dsn.strip()
    if not stripped:
        raise ValueError("PostgreSQL DSN must be a non-empty string.")

    user: str | None = None
    password: str | None = None
    host: str | None = None
    port: int | None = None
    database: str | None = None
    sslmode: str | None = None
    sslrootcert: str | None = None
    timeout: float | None = None
    application_name: str | None = None

    if "://" in stripped:
        parsed = urlparse(stripped)
        if parsed.scheme not in ("postgresql", "postgres"):
            raise ValueError(
                f"Unsupported PostgreSQL DSN scheme {parsed.scheme!r}. "
                "Expected 'postgresql://' or 'postgres://'."
            )
        query = {k: v[-1] for k, v in parse_qs(parsed.query, keep_blank_values=True).items() if v}
        if parsed.username is not None:
            user = unquote(parsed.username)
        elif "user" in query:
            user = query["user"]

        if parsed.password is not None:
            password = unquote(parsed.password)
        elif "password" in query:
            password = query["password"]

        if parsed.hostname is not None:
            host = unquote(parsed.hostname)
        elif "host" in query:
            host = query["host"]

        if parsed.port is not None:
            port = parsed.port
        elif query.get("port"):
            port = int(query["port"])

        db_path = unquote(parsed.path.lstrip("/"))
        if db_path:
            database = db_path
        elif "dbname" in query:
            database = query["dbname"]

        sslmode = query.get("sslmode")
        sslrootcert = query.get("sslrootcert")
        raw_timeout = query.get("connect_timeout") or query.get("timeout")
        if raw_timeout:
            timeout = float(raw_timeout)
        application_name = query.get("application_name")
    elif "=" in stripped:
        kv: dict[str, str] = {}
        for token in shlex.split(stripped):
            if "=" not in token:
                raise ValueError(f"Invalid key=value token in PostgreSQL DSN: {token!r}")
            key, val = token.split("=", 1)
            kv[key.strip().lower()] = val
        user = kv.get("user")
        password = kv.get("password")
        host = kv.get("host")
        if kv.get("port"):
            port = int(kv["port"])
        database = kv.get("dbname") or kv.get("database")
        sslmode = kv.get("sslmode")
        sslrootcert = kv.get("sslrootcert")
        raw_timeout = kv.get("connect_timeout") or kv.get("timeout")
        if raw_timeout:
            timeout = float(raw_timeout)
        application_name = kv.get("application_name")
    else:
        raise ValueError(
            "Invalid PostgreSQL DSN. Expected a 'postgresql://...' URL or 'key=value' string."
        )

    resolved_user = user or os.environ.get("PGUSER") or getpass.getuser()
    resolved_password = password if password is not None else os.environ.get("PGPASSWORD")
    resolved_host = host or os.environ.get("PGHOST", "localhost")
    resolved_port = port if port is not None else int(os.environ.get("PGPORT", "5432"))
    resolved_database = database or os.environ.get("PGDATABASE") or resolved_user

    kwargs: dict[str, Any] = {
        "user": resolved_user,
        "database": resolved_database,
    }
    if resolved_password is not None:
        kwargs["password"] = resolved_password
    if resolved_host.startswith("/"):
        kwargs["unix_sock"] = _resolve_unix_sock(resolved_host, resolved_port)
    else:
        kwargs["host"] = resolved_host
        kwargs["port"] = resolved_port

    ssl_context = _build_ssl_context(sslmode, sslrootcert)
    if ssl_context is not None:
        kwargs["ssl_context"] = ssl_context
    if timeout is not None:
        kwargs["timeout"] = timeout
    if application_name:
        kwargs["application_name"] = application_name
    return kwargs


def _connect_pg8000(dsn: str, connect_kwargs: dict[str, Any] | None = None) -> Any:
    try:
        import pg8000.dbapi as pg_dbapi  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(
            "PostgresWALStore requires the optional 'pg8000' package (BSD-3-Clause) when "
            'connecting via DSN. Install it with: pip install "txunwind[postgres]"'
        ) from exc
    kwargs = _parse_postgres_dsn(dsn)
    if connect_kwargs:
        kwargs.update(connect_kwargs)
    return pg_dbapi.connect(**kwargs)


def _row_to_dict(cursor: Any, row: Any) -> dict[str, Any]:
    if isinstance(row, Mapping):
        return dict(row)
    description = cursor.description
    if description:
        return {str(col[0]): row[idx] for idx, col in enumerate(description)}
    if hasattr(row, "keys"):
        return {str(k): v for k, v in dict(row).items()}
    return {}


def _rows_to_dicts(cursor: Any, rows: Sequence[Any]) -> list[dict[str, Any]]:
    if not rows:
        return []
    if isinstance(rows[0], Mapping):
        return [dict(r) for r in rows]
    description = cursor.description
    if description:
        columns = [str(col[0]) for col in description]
        return [dict(zip(columns, row, strict=False)) for row in rows]
    return [_row_to_dict(cursor, r) for r in rows]


class PostgresWALStore(WALStore):
    """Thread-safe PostgreSQL WALStore implementation over PEP 249 DB-API 2.0.

    Connect via a PostgreSQL DSN (using the optional BSD-3-Clause ``pg8000`` driver)
    or inject an existing DB-API 2.0 ``connection`` / ``connection_factory``::

        with PostgresWALStore("postgresql://user:pass@localhost:5432/txunwind") as store:
            ...

        with PostgresWALStore(connection_factory=pool.getconn) as store:
            ...
    """

    def __init__(
        self,
        dsn: str | None = None,
        *,
        connection: Any | None = None,
        connection_factory: Callable[[], Any] | None = None,
        auto_initialize: bool = True,
        close_connection: bool | None = None,
        connect_kwargs: dict[str, Any] | None = None,
    ) -> None:
        sources = sum(x is not None for x in (dsn, connection, connection_factory))
        if sources != 1:
            raise ValueError(
                "PostgresWALStore requires exactly one of 'dsn', 'connection', "
                "or 'connection_factory'."
            )
        if dsn is not None and not dsn.strip():
            raise ValueError("PostgreSQL DSN must be a non-empty string.")

        self._dsn = dsn
        self._connect_kwargs = dict(connect_kwargs) if connect_kwargs else None
        self._connection_factory: Callable[[], Any] | None
        if dsn is not None:
            # Validate DSN eagerly even when auto_initialize=False.
            _parse_postgres_dsn(dsn)
            self._connection_factory = lambda: _connect_pg8000(dsn, self._connect_kwargs)
            self._conn: Any | None = None
            default_close = True
        elif connection_factory is not None:
            self._connection_factory = connection_factory
            self._conn = None
            default_close = True
        else:
            self._connection_factory = None
            self._conn = connection
            default_close = False

        self._owns_connection = default_close if close_connection is None else close_connection
        self._closed = False
        self._lock = threading.RLock()
        self._tx_depth = 0

        if auto_initialize:
            self.initialize()

    def __enter__(self) -> PostgresWALStore:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @staticmethod
    def _is_autocommit(conn: Any) -> bool:
        ac = getattr(conn, "autocommit", None)
        return isinstance(ac, bool) and ac

    def _configure_connection(self, conn: Any) -> None:
        # When this store owns the connection, prefer autocommit=True so standalone reads
        # never linger as "idle in transaction" while transaction() emits explicit BEGIN/COMMIT.
        if self._owns_connection and hasattr(conn, "autocommit"):
            with contextlib.suppress(AttributeError, TypeError, ValueError):
                conn.autocommit = True

    def _ensure_connection(self) -> Any:
        if self._closed:
            raise TxUnwindError("PostgresWALStore is closed.")
        if self._conn is None:
            if self._connection_factory is None:
                raise TxUnwindError("PostgresWALStore has no active connection.")
            conn = self._connection_factory()
            self._configure_connection(conn)
            self._conn = conn
        return self._conn

    @staticmethod
    def _exec_control(conn: Any, sql: str) -> None:
        with contextlib.closing(conn.cursor()) as cur:
            cur.execute(sql)

    def _execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        conn = self._ensure_connection()
        with contextlib.closing(conn.cursor()) as cur:
            if params:
                cur.execute(sql, tuple(params))
            else:
                cur.execute(sql)
            return int(cur.rowcount) if cur.rowcount is not None else 0

    def _fetchone(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        conn = self._ensure_connection()
        with contextlib.closing(conn.cursor()) as cur:
            if params:
                cur.execute(sql, tuple(params))
            else:
                cur.execute(sql)
            row = cur.fetchone()
            return _row_to_dict(cur, row) if row is not None else None

    def _fetchone_scalar(self, sql: str, params: Sequence[Any] = ()) -> Any:
        conn = self._ensure_connection()
        with contextlib.closing(conn.cursor()) as cur:
            if params:
                cur.execute(sql, tuple(params))
            else:
                cur.execute(sql)
            row = cur.fetchone()
            if row is None:
                return None
            if isinstance(row, Mapping):
                return next(iter(row.values()), None)
            return row[0]

    def _fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        conn = self._ensure_connection()
        with contextlib.closing(conn.cursor()) as cur:
            if params:
                cur.execute(sql, tuple(params))
            else:
                cur.execute(sql)
            rows = cur.fetchall()
            return _rows_to_dicts(cur, rows)

    @contextlib.contextmanager
    def transaction(self) -> Iterator[None]:
        """Run one or more PostgreSQL operations inside a single atomic transaction.

        Nested ``transaction()`` blocks use ``SAVEPOINT`` / ``RELEASE SAVEPOINT`` /
        ``ROLLBACK TO SAVEPOINT`` so inner failures roll back cleanly without aborting
        the enclosing transaction.
        """
        with self._lock:
            conn = self._ensure_connection()
            if self._tx_depth == 0:
                explicit_begin = self._is_autocommit(conn)
                if explicit_begin:
                    self._exec_control(conn, "BEGIN")
                self._tx_depth = 1
                try:
                    yield
                except BaseException:
                    self._tx_depth = 0
                    with contextlib.suppress(Exception):
                        if explicit_begin:
                            self._exec_control(conn, "ROLLBACK")
                        else:
                            conn.rollback()
                    raise
                else:
                    self._tx_depth = 0
                    if explicit_begin:
                        self._exec_control(conn, "COMMIT")
                    else:
                        conn.commit()
            else:
                sp_name = f"txunwind_sp_{self._tx_depth}"
                self._exec_control(conn, f"SAVEPOINT {sp_name}")
                self._tx_depth += 1
                try:
                    yield
                except BaseException:
                    self._tx_depth -= 1
                    with contextlib.suppress(Exception):
                        self._exec_control(conn, f"ROLLBACK TO SAVEPOINT {sp_name}")
                        self._exec_control(conn, f"RELEASE SAVEPOINT {sp_name}")
                    raise
                else:
                    self._tx_depth -= 1
                    self._exec_control(conn, f"RELEASE SAVEPOINT {sp_name}")

    def _current_schema_version(self, conn: Any) -> int:
        query = "SELECT MAX(version) AS v FROM schema_migrations"
        if self._tx_depth > 0:
            try:
                with self.transaction():
                    val = self._fetchone_scalar(query)
            except Exception:
                return 0
            return int(val) if val is not None else 0

        try:
            val = self._fetchone_scalar(query)
        except Exception:
            # Clear aborted implicit transaction state on autocommit=False connections.
            if not self._is_autocommit(conn):
                with contextlib.suppress(Exception):
                    conn.rollback()
            return 0
        return int(val) if val is not None else 0

    def initialize(self) -> None:
        with self._lock:
            conn = self._ensure_connection()
            current = self._current_schema_version(conn)
            if current >= SCHEMA_VERSION:
                return
            now = utc_now()
            with self.transaction():
                if current < 1:
                    for stmt in _SCHEMA_V1_STATEMENTS:
                        self._execute(stmt)
                    self._execute(
                        """
                        INSERT INTO schema_migrations (version, applied_at)
                        VALUES (%s, %s)
                        ON CONFLICT (version) DO NOTHING
                        """,
                        (1, now),
                    )
                if current < 2:
                    for stmt in _SCHEMA_V2_STATEMENTS:
                        self._execute(stmt)
                    self._execute(
                        """
                        INSERT INTO schema_migrations (version, applied_at)
                        VALUES (%s, %s)
                        ON CONFLICT (version) DO NOTHING
                        """,
                        (SCHEMA_VERSION, now),
                    )

    def close(self) -> None:
        with self._lock:
            conn = self._conn
            self._conn = None
            self._closed = True
            self._tx_depth = 0
            if conn is not None and self._owns_connection:
                conn.close()

    # --- Transactions ---

    def create_transaction(self, tx: Transaction) -> Transaction:
        with self.transaction():
            self._execute(
                f"""
                INSERT INTO transactions ({_TX_COLUMNS})
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
                    _as_utc(tx.created_at),
                    _as_utc(tx.updated_at),
                    _as_utc_opt(tx.completed_at),
                ),
            )
        return tx

    def get_transaction(self, tx_id: str) -> Transaction | None:
        with self._lock:
            row = self._fetchone(
                f"SELECT {_TX_COLUMNS} FROM transactions WHERE tx_id = %s",
                (tx_id,),
            )
        return self._row_to_transaction(row) if row is not None else None

    def get_active_transaction_for_session(self, session_id: str) -> Transaction | None:
        with self._lock:
            row = self._fetchone(
                f"""
                SELECT {_TX_COLUMNS} FROM transactions
                WHERE session_id = %s AND status IN (%s, %s)
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (
                    session_id,
                    TransactionStatus.ACTIVE.value,
                    TransactionStatus.AWAITING_APPROVAL.value,
                ),
            )
        return self._row_to_transaction(row) if row is not None else None

    def list_transactions(
        self,
        *,
        status: TransactionStatus | None = None,
        limit: int = 50,
    ) -> list[Transaction]:
        with self._lock:
            if status is not None:
                rows = self._fetchall(
                    f"""
                    SELECT {_TX_COLUMNS} FROM transactions
                    WHERE status = %s
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (status.value, limit),
                )
            else:
                rows = self._fetchall(
                    f"""
                    SELECT {_TX_COLUMNS} FROM transactions
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
        return [self._row_to_transaction(r) for r in rows]

    def update_transaction(self, tx: Transaction) -> Transaction:
        tx.updated_at = utc_now()
        with self.transaction():
            row = self._fetchone(
                """
                UPDATE transactions
                SET status = %s, mode = %s, session_id = %s, label = %s, limits_json = %s,
                    step_count = GREATEST(step_count, %s),
                    mutation_count = GREATEST(mutation_count, %s),
                    metadata_json = %s, error = %s, updated_at = %s, completed_at = %s
                WHERE tx_id = %s
                RETURNING tx_id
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
                    _as_utc(tx.updated_at),
                    _as_utc_opt(tx.completed_at),
                    tx.tx_id,
                ),
            )
            if row is None:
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
        now = utc_now()
        allowed_values = [s.value for s in allowed_from]
        if not allowed_values:
            raise TransactionStateError(
                f"Cannot transition transaction '{tx_id}' to '{new_status.value}'."
            )
        placeholders = ",".join("%s" for _ in allowed_values)
        set_clauses = ["status = %s", "updated_at = %s"]
        params: list[Any] = [new_status.value, now]
        if error is not _UNSET:
            set_clauses.append("error = %s")
            params.append(error)
        if completed_at is not _UNSET:
            set_clauses.append("completed_at = %s")
            params.append(_as_utc_opt(completed_at))
        params.append(tx_id)
        params.extend(allowed_values)

        with self.transaction():
            row = self._fetchone(
                f"""
                UPDATE transactions
                SET {", ".join(set_clauses)}
                WHERE tx_id = %s AND status IN ({placeholders})
                RETURNING {_TX_COLUMNS}
                """,
                params,
            )
            if row is not None:
                return self._row_to_transaction(row)

            existing = self._fetchone(
                "SELECT status FROM transactions WHERE tx_id = %s FOR UPDATE",
                (tx_id,),
            )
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
        now = utc_now()
        mut_inc = 1 if is_mutation else 0
        with self.transaction():
            existing = self._fetchone(
                """
                SELECT status, step_count, mutation_count
                FROM transactions
                WHERE tx_id = %s
                FOR UPDATE
                """,
                (tx_id,),
            )
            if existing is None:
                raise TransactionNotFoundError(tx_id)
            if str(existing["status"]) != TransactionStatus.ACTIVE.value:
                raise TransactionStateError(
                    f"Cannot reserve step on transaction '{tx_id}' in status "
                    f"'{existing['status']}'."
                )
            cur_steps = int(existing["step_count"])
            cur_mutations = int(existing["mutation_count"])
            if max_steps is not None and cur_steps >= max_steps:
                raise GuardrailViolationError(
                    tx_id,
                    f"max_steps limit reached ({cur_steps}/{max_steps})",
                )
            if is_mutation and max_mutations is not None and cur_mutations >= max_mutations:
                raise GuardrailViolationError(
                    tx_id,
                    f"max_mutations limit reached ({cur_mutations}/{max_mutations})",
                )

            row = self._fetchone(
                """
                UPDATE transactions
                SET step_count = step_count + 1,
                    mutation_count = mutation_count + %s,
                    updated_at = %s
                WHERE tx_id = %s
                RETURNING step_count
                """,
                (mut_inc, now, tx_id),
            )
            if row is None:
                raise TransactionStateError(
                    f"Failed to reserve step index for transaction '{tx_id}'."
                )
            return int(row["step_count"])

    # --- Steps ---

    def create_step(self, step: Step) -> Step:
        with self.transaction():
            self._execute(
                f"""
                INSERT INTO steps ({_STEP_COLUMNS})
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
                    _as_utc(step.started_at),
                    _as_utc_opt(step.completed_at),
                ),
            )
        return step

    def update_step(self, step: Step) -> Step:
        with self.transaction():
            row = self._fetchone(
                """
                UPDATE steps
                SET status = %s, pre_state_json = %s, output_json = %s, error = %s,
                    compensation_tool = %s, compensation_args_json = %s,
                    compensation_output_json = %s, compensation_attempts = %s,
                    redacted_paths_json = %s, started_at = %s, completed_at = %s
                WHERE step_id = %s
                RETURNING step_id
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
                    _as_utc(step.started_at),
                    _as_utc_opt(step.completed_at),
                    step.step_id,
                ),
            )
            if row is None:
                raise TxUnwindError(f"Step '{step.step_id}' was not found in the WAL store.")
        return step

    def get_step(self, step_id: str) -> Step | None:
        with self._lock:
            row = self._fetchone(
                f"SELECT {_STEP_COLUMNS} FROM steps WHERE step_id = %s",
                (step_id,),
            )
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
        clauses = ["tx_id = %s"]
        params: list[Any] = [tx_id]
        if exclude_tiers:
            tier_vals = [t.value for t in exclude_tiers]
            clauses.append(f"tier NOT IN ({','.join('%s' for _ in tier_vals)})")
            params.extend(tier_vals)
        if statuses:
            status_vals = [s.value for s in statuses]
            clauses.append(f"status IN ({','.join('%s' for _ in status_vals)})")
            params.extend(status_vals)
        where = " AND ".join(clauses)
        with self._lock:
            rows = self._fetchall(
                f"SELECT {_STEP_COLUMNS} FROM steps WHERE {where} ORDER BY step_index {order}",
                params,
            )
        return [self._row_to_step(r) for r in rows]

    def count_steps(
        self,
        tx_id: str,
        *,
        tier: ReversibilityTier | None = None,
        status: StepStatus | None = None,
    ) -> int:
        clauses = ["tx_id = %s"]
        params: list[Any] = [tx_id]
        if tier is not None:
            clauses.append("tier = %s")
            params.append(tier.value)
        if status is not None:
            clauses.append("status = %s")
            params.append(status.value)
        where = " AND ".join(clauses)
        with self._lock:
            val = self._fetchone_scalar(f"SELECT COUNT(*) FROM steps WHERE {where}", params)
        return int(val) if val is not None else 0

    def find_step_by_idempotency_key(self, tx_id: str, idempotency_key: str) -> Step | None:
        with self._lock:
            row = self._fetchone(
                f"""
                SELECT {_STEP_COLUMNS} FROM steps
                WHERE tx_id = %s AND idempotency_key = %s
                LIMIT 1
                """,
                (tx_id, idempotency_key),
            )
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
        placeholders = ",".join("%s" for _ in statuses)
        with self._lock:
            row = self._fetchone(
                f"""
                SELECT {_STEP_COLUMNS} FROM steps
                WHERE tx_id = %s AND call_fingerprint = %s AND status IN ({placeholders})
                ORDER BY step_index ASC
                LIMIT 1
                """,
                (tx_id, call_fingerprint, *statuses),
            )
        return self._row_to_step(row) if row is not None else None

    def claim_step_for_compensation(self, step_id: str) -> bool:
        with self.transaction():
            row = self._fetchone(
                """
                UPDATE steps
                SET status = %s
                WHERE step_id = %s AND status = %s
                RETURNING step_id
                """,
                (StepStatus.COMPENSATING.value, step_id, StepStatus.COMPLETED.value),
            )
            return row is not None

    def mark_inflight_steps_unknown(
        self,
        tx_id: str | None = None,
        *,
        stale_after_seconds: float | None = None,
    ) -> list[Step]:
        now = utc_now()
        # Use literal status values matching partial index idx_steps_inflight.
        clauses = ["status IN ('pending', 'pre_fetching', 'executing')"]
        params: list[Any] = [StepStatus.UNKNOWN.value, now]
        if tx_id is not None:
            clauses.append("tx_id = %s")
            params.append(tx_id)
        if stale_after_seconds is not None:
            cutoff = now - timedelta(seconds=stale_after_seconds)
            clauses.append("started_at <= %s")
            params.append(cutoff)
        where = " AND ".join(clauses)
        with self.transaction():
            rows = self._fetchall(
                f"""
                UPDATE steps
                SET status = %s,
                    error = COALESCE(error, 'Process interrupted while step was in-flight'),
                    completed_at = COALESCE(completed_at, %s)
                WHERE {where}
                RETURNING {_STEP_COLUMNS}
                """,
                params,
            )
        return [self._row_to_step(r) for r in rows]

    def recover_interrupted(
        self,
        tx_id: str | None = None,
        *,
        stale_after_seconds: float | None = None,
    ) -> dict[str, int]:
        now = utc_now()
        cutoff = (
            now - timedelta(seconds=stale_after_seconds)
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
                comp_clauses.append("tx_id = %s")
                comp_params.append(tx_id)
            if cutoff is not None:
                comp_clauses.append(
                    "EXISTS (SELECT 1 FROM transactions t WHERE t.tx_id = steps.tx_id "
                    "AND t.updated_at <= %s)"
                )
                comp_params.append(cutoff)
            comp_count = self._execute(
                f"""
                UPDATE steps
                SET status = %s,
                    error = COALESCE(error, 'Process interrupted during compensation'),
                    completed_at = COALESCE(completed_at, %s)
                WHERE {" AND ".join(comp_clauses)}
                """,
                comp_params,
            )

            # 2. Interrupted DISPATCHING outbox items -> FAILED
            obx_clauses = ["status = 'dispatching'"]
            obx_params: list[Any] = [OutboxStatus.FAILED.value]
            if tx_id is not None:
                obx_clauses.append("tx_id = %s")
                obx_params.append(tx_id)
            if cutoff is not None:
                obx_clauses.append(
                    "EXISTS (SELECT 1 FROM transactions t WHERE t.tx_id = outbox_items.tx_id "
                    "AND t.updated_at <= %s)"
                )
                obx_params.append(cutoff)
            obx_count = self._execute(
                f"""
                UPDATE outbox_items
                SET status = %s,
                    error = COALESCE(error, 'Process interrupted while dispatching outbox item')
                WHERE {" AND ".join(obx_clauses)}
                """,
                obx_params,
            )

            # 3. Interrupted COMMITTING transactions -> COMMIT_FAILED
            tx_clauses = ["status = 'committing'"]
            tx_params: list[Any] = [TransactionStatus.COMMIT_FAILED.value, now]
            if tx_id is not None:
                tx_clauses.append("tx_id = %s")
                tx_params.append(tx_id)
            if cutoff is not None:
                tx_clauses.append("updated_at <= %s")
                tx_params.append(cutoff)
            tx_count = self._execute(
                f"""
                UPDATE transactions
                SET status = %s,
                    error = COALESCE(error, 'Process interrupted during commit'),
                    updated_at = %s
                WHERE {" AND ".join(tx_clauses)}
                """,
                tx_params,
            )

        return {
            "unknown_steps": len(unknown),
            "failed_compensations": max(comp_count, 0),
            "failed_outbox": max(obx_count, 0),
            "failed_commits": max(tx_count, 0),
        }

    # --- Outbox ---

    def create_outbox_item(self, item: OutboxItem) -> OutboxItem:
        with self.transaction():
            self._execute(
                f"""
                INSERT INTO outbox_items ({_OUTBOX_COLUMNS})
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
                    _as_utc(item.created_at),
                    _as_utc_opt(item.flushed_at),
                ),
            )
        return item

    def update_outbox_item(self, item: OutboxItem) -> OutboxItem:
        with self.transaction():
            row = self._fetchone(
                """
                UPDATE outbox_items
                SET status = %s, execution_output_json = %s, error = %s,
                    attempts = %s, flushed_at = %s
                WHERE outbox_id = %s
                RETURNING outbox_id
                """,
                (
                    item.status.value,
                    _dumps_opt(item.execution_output),
                    item.error,
                    item.attempts,
                    _as_utc_opt(item.flushed_at),
                    item.outbox_id,
                ),
            )
            if row is None:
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
                rows = self._fetchall(
                    f"""
                    SELECT {_OUTBOX_COLUMNS} FROM outbox_items
                    WHERE tx_id = %s AND status = %s
                    ORDER BY step_index ASC
                    """,
                    (tx_id, status.value),
                )
            else:
                rows = self._fetchall(
                    f"""
                    SELECT {_OUTBOX_COLUMNS} FROM outbox_items
                    WHERE tx_id = %s
                    ORDER BY step_index ASC
                    """,
                    (tx_id,),
                )
        return [self._row_to_outbox_item(r) for r in rows]

    def count_outbox_items(
        self,
        tx_id: str,
        *,
        status: OutboxStatus | None = None,
    ) -> int:
        with self._lock:
            if status is not None:
                val = self._fetchone_scalar(
                    "SELECT COUNT(*) FROM outbox_items WHERE tx_id = %s AND status = %s",
                    (tx_id, status.value),
                )
            else:
                val = self._fetchone_scalar(
                    "SELECT COUNT(*) FROM outbox_items WHERE tx_id = %s",
                    (tx_id,),
                )
        return int(val) if val is not None else 0

    # --- Dead Letter Queue ---

    def create_dlq_item(self, item: DeadLetterItem) -> DeadLetterItem:
        with self.transaction():
            self._execute(
                f"""
                INSERT INTO dead_letter_queue ({_DLQ_COLUMNS})
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
                    _as_utc(item.created_at),
                    _as_utc_opt(item.resolved_at),
                ),
            )
        return item

    def update_dlq_item(self, item: DeadLetterItem) -> DeadLetterItem:
        with self.transaction():
            row = self._fetchone(
                """
                UPDATE dead_letter_queue
                SET compensation_tool = %s, compensation_args_json = %s,
                    attempts = %s, last_error = %s, error_history_json = %s,
                    status = %s, resolved_at = %s
                WHERE dlq_id = %s
                RETURNING dlq_id
                """,
                (
                    item.compensation_tool,
                    _dumps(item.compensation_args),
                    item.attempts,
                    item.last_error,
                    _dumps(item.error_history),
                    item.status.value,
                    _as_utc_opt(item.resolved_at),
                    item.dlq_id,
                ),
            )
            if row is None:
                raise DLQItemNotFoundError(item.dlq_id)
        return item

    def get_dlq_item(self, dlq_id: str) -> DeadLetterItem | None:
        with self._lock:
            row = self._fetchone(
                f"SELECT {_DLQ_COLUMNS} FROM dead_letter_queue WHERE dlq_id = %s",
                (dlq_id,),
            )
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
            clauses.append("tx_id = %s")
            params.append(tx_id)
        if status is not None:
            clauses.append("status = %s")
            params.append(status.value)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        with self._lock:
            rows = self._fetchall(
                f"""
                SELECT {_DLQ_COLUMNS} FROM dead_letter_queue
                {where}
                ORDER BY created_at DESC
                LIMIT %s
                """,
                params,
            )
        return [self._row_to_dlq_item(r) for r in rows]

    # --- Audit Events ---

    def append_event(self, event: TxEvent) -> TxEvent:
        with self.transaction():
            row = self._fetchone(
                """
                INSERT INTO tx_events (tx_id, step_id, event_type, payload_json, created_at)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING event_id
                """,
                (
                    event.tx_id,
                    event.step_id,
                    event.event_type,
                    _dumps(event.payload),
                    _as_utc(event.created_at),
                ),
            )
            event.event_id = int(row["event_id"]) if row is not None else None
        return event

    def list_events(self, tx_id: str) -> list[TxEvent]:
        with self._lock:
            rows = self._fetchall(
                f"""
                SELECT {_EVENT_COLUMNS} FROM tx_events
                WHERE tx_id = %s
                ORDER BY event_id ASC
                """,
                (tx_id,),
            )
        return [
            TxEvent(
                event_id=int(r["event_id"]),
                tx_id=str(r["tx_id"]),
                step_id=str(r["step_id"]) if r["step_id"] is not None else None,
                event_type=str(r["event_type"]),
                payload=_loads_dict(r["payload_json"]),
                created_at=_parse_dt(r["created_at"]),
            )
            for r in rows
        ]

    # --- Row Mappers ---

    @staticmethod
    def _row_to_transaction(row: Mapping[str, Any]) -> Transaction:
        raw_limits = row["limits_json"]
        limits = (
            TransactionLimits.model_validate(raw_limits)
            if isinstance(raw_limits, dict)
            else TransactionLimits.model_validate_json(str(raw_limits))
        )
        return Transaction(
            tx_id=str(row["tx_id"]),
            status=TransactionStatus(str(row["status"])),
            mode=TransactionMode(str(row["mode"])),
            session_id=str(row["session_id"]) if row["session_id"] is not None else None,
            label=str(row["label"]) if row["label"] is not None else None,
            limits=limits,
            step_count=int(row["step_count"]),
            mutation_count=int(row["mutation_count"]),
            metadata=_loads_dict(row["metadata_json"]),
            error=str(row["error"]) if row["error"] is not None else None,
            created_at=_parse_dt(row["created_at"]),
            updated_at=_parse_dt(row["updated_at"]),
            completed_at=_parse_opt_dt(row["completed_at"]),
        )

    @staticmethod
    def _row_to_step(row: Mapping[str, Any]) -> Step:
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
            started_at=_parse_dt(row["started_at"]),
            completed_at=_parse_opt_dt(row["completed_at"]),
        )

    @staticmethod
    def _row_to_outbox_item(row: Mapping[str, Any]) -> OutboxItem:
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
            created_at=_parse_dt(row["created_at"]),
            flushed_at=_parse_opt_dt(row["flushed_at"]),
        )

    @staticmethod
    def _row_to_dlq_item(row: Mapping[str, Any]) -> DeadLetterItem:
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
            created_at=_parse_dt(row["created_at"]),
            resolved_at=_parse_opt_dt(row["resolved_at"]),
        )


__all__ = ["SCHEMA_VERSION", "PostgresWALStore"]
