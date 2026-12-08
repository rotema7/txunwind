"""Typer CLI entry point for txunwind."""

from __future__ import annotations

import asyncio
import contextlib
import json
import shlex
import sqlite3
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, NoReturn

import typer
from rich.console import Console
from rich.markup import escape

from txunwind import __version__
from txunwind.cli.render import (
    render_commit_result,
    render_diff,
    render_dlq_table,
    render_preset_detail,
    render_presets_list,
    render_rollback_result,
    render_transaction_status,
    render_transactions_list,
    render_validation_result,
)
from txunwind.demo.mock_services import MockWorkspace, get_demo_manifest
from txunwind.demo.runner import run_demo
from txunwind.engine import CallableToolExecutor, SagaEngine, ToolExecutor
from txunwind.errors import TxUnwindError
from txunwind.manifest import discover_manifest, load_manifest, load_manifest_from_yaml
from txunwind.models import (
    DLQStatus,
    OutboxStatus,
    ReversibilityTier,
    SagaManifest,
    StepStatus,
    TransactionStatus,
    UnclassifiedToolPolicy,
)
from txunwind.presets import list_presets, read_preset_text
from txunwind.store.loader import open_wal_store

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from txunwind.store.base import WALStore

DEFAULT_DB = ".txunwind/txunwind.db"
DEFAULT_DEMO_DB = ".txunwind/demo.db"
DEFAULT_DEMO_STATE = ".txunwind/demo_state.json"

app = typer.Typer(
    name="txunwind",
    help="Transactions, dry-run staging, and automatic LIFO rollback (Saga pattern) for AI agents and MCP servers.",
    no_args_is_help=True,
    rich_markup_mode="rich",
)
console = Console()
err_console = Console(stderr=True)


class _NoOpExecutor:
    """Fallback executor used when committing/rolling back transactions with no upstream calls."""

    async def invoke(
        self,
        tool_name: str,
        args: dict[str, Any],
        *,
        tx_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]:
        del args, tx_id, idempotency_key
        raise RuntimeError(
            f"Cannot invoke upstream tool '{tool_name}' without a configured upstream target. "
            "Pass --upstream-cmd, --upstream-url, or --demo."
        )


def _fail(prefix: str, message: str, *, code: int = 1) -> NoReturn:
    err_console.print(f"[bold red]{escape(prefix)}[/bold red] {escape(message)}")
    raise typer.Exit(code=code)


def _warn(message: str) -> None:
    err_console.print(f"[bold yellow]Warning:[/bold yellow] {escape(message)}")


def _version_callback(value: bool) -> None:
    if value:
        console.print(f"txunwind {__version__}")
        raise typer.Exit()


@app.callback()
def _root_callback(
    version: Annotated[
        bool | None,
        typer.Option(
            "--version",
            "-V",
            callback=_version_callback,
            is_eager=True,
            help="Show txunwind version and exit.",
        ),
    ] = None,
) -> None:
    del version


def _resolve_db_path(db: Path | None, *, demo: bool = False) -> Path:
    if db is not None:
        return db
    if demo:
        return Path(DEFAULT_DEMO_DB)
    return Path(DEFAULT_DB)


def _missing_db_message(db_path: Path) -> str:
    if db_path == Path(DEFAULT_DB) and Path(DEFAULT_DEMO_DB).is_file():
        return (
            f"WAL database not found at {db_path}. Found demo database at {DEFAULT_DEMO_DB} — "
            f"pass --db {DEFAULT_DEMO_DB} (or set TXUNWIND_DB)."
        )
    return f"WAL database not found at {db_path}."


def _require_existing_db(db_path: Path) -> None:
    if str(db_path) == ":memory:":
        return
    if db_path.exists() and not db_path.is_file():
        _fail("Error:", f"Database path '{db_path}' is not a regular file.", code=1)
    if not db_path.is_file():
        _fail("Error:", _missing_db_message(db_path), code=1)


def _open_store(
    db_path: Path,
    store_spec: str | None = None,
) -> AbstractContextManager[WALStore]:
    try:
        return contextlib.closing(open_wal_store(store_spec, db_path=db_path))
    except (TxUnwindError, sqlite3.Error, OSError, ImportError) as exc:
        label = store_spec or str(db_path)
        _fail("Database error:", f"Failed to open WAL store '{label}': {exc}", code=1)


def _load_cli_manifest(config: Path | None, *, demo: bool) -> tuple[SagaManifest, str | None]:
    if demo and config is not None:
        _fail("Error:", "Options --demo and --config are mutually exclusive.", code=2)
    if demo:
        return get_demo_manifest(), "demo"
    try:
        if config is not None:
            return load_manifest(config), str(config)
        discovered = discover_manifest()
        if discovered is not None:
            return load_manifest(discovered), str(discovered)
    except TxUnwindError as exc:
        _fail("Manifest error:", str(exc), code=1)
    return SagaManifest(), None


def _validate_upstream_options(
    *,
    demo: bool,
    upstream_cmd: str | None,
    upstream_url: str | None,
) -> tuple[bool, list[str] | None]:
    active = sum([bool(demo), upstream_cmd is not None, upstream_url is not None])
    if active > 1:
        _fail(
            "Error:",
            "Options --demo, --upstream-cmd, and --upstream-url are mutually exclusive. "
            "Pass at most one.",
            code=2,
        )
    parsed_cmd: list[str] | None = None
    if upstream_cmd is not None:
        try:
            parsed_cmd = shlex.split(upstream_cmd)
        except ValueError as exc:
            _fail("Error:", f"Invalid --upstream-cmd: {exc}", code=2)
        if not parsed_cmd:
            _fail("Error:", "--upstream-cmd cannot be empty.", code=2)
    return active == 1, parsed_cmd


def _build_cli_executor(
    *,
    demo: bool,
    demo_state: Path,
    upstream_cmd_args: list[str] | None,
    upstream_url: str | None,
) -> tuple[ToolExecutor, Any]:
    """Build an executor plus optional async context resource to clean up."""
    if demo:
        return MockWorkspace(state_file=demo_state).build_executor(), None
    if upstream_cmd_args:
        from txunwind.proxy.stdio import StdioUpstreamClient

        client = StdioUpstreamClient(upstream_cmd_args)
        return client, client
    if upstream_url:
        from txunwind.proxy.http import HttpUpstreamClient

        http_client = HttpUpstreamClient(upstream_url)
        return http_client, http_client
    return _NoOpExecutor(), None


def _resolve_tx_id(
    store: WALStore,
    tx_id: str | None,
    *,
    latest: bool,
    db_path: Path,
) -> str:
    if latest and tx_id is not None and tx_id.strip().lower() != "latest":
        _fail("Error:", "Cannot specify both a transaction ID and --latest.", code=2)

    if latest or (tx_id is not None and tx_id.strip().lower() == "latest"):
        recent = store.list_transactions(limit=1)
        if not recent:
            _fail("Error:", f"No transactions found in {db_path}.", code=1)
        return recent[0].tx_id

    if tx_id is None or not tx_id.strip():
        _fail("Error:", "Provide a transaction ID or pass --latest.", code=2)

    query = tx_id.strip()
    if store.get_transaction(query) is not None:
        return query

    candidates = store.list_transactions(limit=1000)
    matches = [
        tx.tx_id
        for tx in candidates
        if tx.tx_id.startswith(query)
        or (not query.startswith("tx_") and tx.tx_id.startswith(f"tx_{query}"))
    ]
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        preview = ", ".join(matches[:5])
        extra = f" (+{len(matches) - 5} more)" if len(matches) > 5 else ""
        _fail(
            "Error:",
            f"Ambiguous transaction ID prefix '{query}' matches {len(matches)} transactions: "
            f"{preview}{extra}. Provide a longer prefix.",
            code=1,
        )
    _fail("Error:", f"Transaction '{query}' not found in {db_path}.", code=1)


def _resolve_dlq_id(store: WALStore, dlq_id: str, *, db_path: Path) -> str:
    query = dlq_id.strip()
    if not query:
        _fail("Error:", "Provide a DLQ ID (or 'latest') to --retry.", code=2)

    if query.lower() == "latest":
        open_items = store.list_dlq_items(status=DLQStatus.OPEN, limit=1)
        items = open_items or store.list_dlq_items(limit=1)
        if not items:
            _fail("Error:", f"No DLQ items found in {db_path}.", code=1)
        return items[0].dlq_id

    if store.get_dlq_item(query) is not None:
        return query

    candidates = store.list_dlq_items(limit=1000)
    matches = [
        item.dlq_id
        for item in candidates
        if item.dlq_id.startswith(query)
        or (not query.startswith("dlq_") and item.dlq_id.startswith(f"dlq_{query}"))
    ]
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        preview = ", ".join(matches[:5])
        extra = f" (+{len(matches) - 5} more)" if len(matches) > 5 else ""
        _fail(
            "Error:",
            f"Ambiguous DLQ ID prefix '{query}' matches {len(matches)} items: "
            f"{preview}{extra}. Provide a longer prefix.",
            code=1,
        )
    _fail("Error:", f"DLQ item '{query}' not found in {db_path}.", code=1)


@app.command()
def demo(
    dry_run: Annotated[
        bool,
        typer.Option(
            "--dry-run",
            help="Run steps 1-4 cleanly and pause for diff/approval instead of failing on step 5.",
        ),
    ] = False,
    fast: Annotated[
        bool,
        typer.Option("--fast", help="Skip dramatic pacing delays between steps."),
    ] = False,
    db: Annotated[
        Path,
        typer.Option("--db", help="Path to SQLite WAL database for the demo."),
    ] = Path(DEFAULT_DEMO_DB),
    state_file: Annotated[
        Path,
        typer.Option("--state-file", help="Path to simulated service state JSON."),
    ] = Path(DEFAULT_DEMO_STATE),
) -> None:
    """Run an interactive zero-API-key Saga demo (CRM + Billing + Tickets + Email Outbox)."""
    run_demo(
        dry_run=dry_run,
        fast=fast,
        db_path=db,
        state_file=state_file,
        console=console,
    )


@app.command()
def status(
    tx_id: Annotated[
        str | None,
        typer.Argument(
            help="Transaction ID, unique prefix, or 'latest' (omit to list recent transactions)."
        ),
    ] = None,
    latest: Annotated[
        bool,
        typer.Option("--latest", "-l", help="Inspect the most recent transaction."),
    ] = False,
    status_filter: Annotated[
        TransactionStatus | None,
        typer.Option(
            "--status",
            "-s",
            help="Filter listed transactions by status (when listing recent transactions).",
        ),
    ] = None,
    events: Annotated[
        bool,
        typer.Option(
            "--events",
            "-e",
            help="Include the append-only WAL audit trail when inspecting a single transaction.",
        ),
    ] = False,
    db: Annotated[
        Path | None,
        typer.Option(
            "--db",
            envvar="TXUNWIND_DB",
            help="Path to SQLite WAL database (default: .txunwind/txunwind.db).",
        ),
    ] = None,
    store_spec: Annotated[
        str | None,
        typer.Option(
            "--store",
            envvar="TXUNWIND_STORE",
            help="Pluggable WAL store URI (sqlite:///..., postgresql://...) or 'module:Class'.",
        ),
    ] = None,
    limit: Annotated[
        int,
        typer.Option("--limit", "-n", help="Max transactions to list when tx_id is omitted."),
    ] = 20,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Emit machine-readable JSON output."),
    ] = False,
) -> None:
    """Inspect a transaction's WAL steps, Outbox, and DLQ status, or list recent transactions."""
    db_path = _resolve_db_path(db)

    if tx_id is None and not latest:
        if store_spec is None and str(db_path) != ":memory:" and not db_path.is_file():
            if db_path.exists():
                _fail("Error:", f"Database path '{db_path}' is not a regular file.", code=1)
            if as_json:
                typer.echo("[]")
            else:
                console.print(f"[dim]{escape(_missing_db_message(db_path))}[/dim]")
            return

        with _open_store(db_path, store_spec) as store:
            txs = store.list_transactions(status=status_filter, limit=limit)
            if as_json:
                typer.echo(json.dumps([t.model_dump(mode="json") for t in txs], indent=2))
            else:
                render_transactions_list(console, txs)
        return

    if store_spec is None:
        _require_existing_db(db_path)
    with _open_store(db_path, store_spec) as store:
        resolved_tx_id = _resolve_tx_id(store, tx_id, latest=latest, db_path=db_path)
        tx = store.get_transaction(resolved_tx_id)
        assert tx is not None
        steps = store.list_steps(resolved_tx_id)
        outbox = store.list_outbox_items(resolved_tx_id)
        dlq_items = store.list_dlq_items(tx_id=resolved_tx_id)
        tx_events = store.list_events(resolved_tx_id) if events else None

        if as_json:
            payload: dict[str, Any] = {
                "transaction": tx.model_dump(mode="json"),
                "steps": [s.model_dump(mode="json") for s in steps],
                "outbox": [o.model_dump(mode="json") for o in outbox],
                "dlq": [d.model_dump(mode="json") for d in dlq_items],
            }
            if tx_events is not None:
                payload["events"] = [e.model_dump(mode="json") for e in tx_events]
            typer.echo(json.dumps(payload, indent=2))
        else:
            render_transaction_status(console, tx, steps, outbox, dlq_items, events=tx_events)


@app.command()
def diff(
    tx_id: Annotated[
        str | None,
        typer.Argument(help="Transaction ID, unique prefix, or 'latest' to preview."),
    ] = None,
    latest: Annotated[
        bool,
        typer.Option("--latest", "-l", help="Preview the most recent transaction."),
    ] = False,
    db: Annotated[
        Path | None,
        typer.Option(
            "--db",
            envvar="TXUNWIND_DB",
            help="Path to SQLite WAL database (default: .txunwind/txunwind.db).",
        ),
    ] = None,
    store_spec: Annotated[
        str | None,
        typer.Option(
            "--store",
            envvar="TXUNWIND_STORE",
            help="Pluggable WAL store URI (sqlite:///..., postgresql://...) or 'module:Class'.",
        ),
    ] = None,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Emit machine-readable JSON output."),
    ] = False,
) -> None:
    """Preview executed mutations, rollback mappings, and staged Outbox actions before commit."""
    db_path = _resolve_db_path(db)
    if store_spec is None:
        _require_existing_db(db_path)
    with _open_store(db_path, store_spec) as store:
        resolved_tx_id = _resolve_tx_id(store, tx_id, latest=latest, db_path=db_path)
        engine = SagaEngine(store, SagaManifest(), CallableToolExecutor())
        try:
            tx_diff = engine.diff(resolved_tx_id)
        except TxUnwindError as exc:
            _fail("Error:", str(exc), code=1)

        if as_json:
            typer.echo(tx_diff.model_dump_json(indent=2))
        else:
            render_diff(console, tx_diff)


@app.command()
def commit(
    tx_id: Annotated[
        str | None,
        typer.Argument(help="Transaction ID, unique prefix, or 'latest' to commit."),
    ] = None,
    latest: Annotated[
        bool,
        typer.Option("--latest", "-l", help="Commit the most recent transaction."),
    ] = False,
    config: Annotated[
        Path | None,
        typer.Option("--config", "-c", help="Path to txunwind.yaml / saga.yaml."),
    ] = None,
    db: Annotated[
        Path | None,
        typer.Option(
            "--db",
            envvar="TXUNWIND_DB",
            help="Path to SQLite WAL database (default: .txunwind/txunwind.db; .txunwind/demo.db with --demo).",
        ),
    ] = None,
    store_spec: Annotated[
        str | None,
        typer.Option(
            "--store",
            envvar="TXUNWIND_STORE",
            help="Pluggable WAL store URI (sqlite:///..., postgresql://...) or 'module:Class'.",
        ),
    ] = None,
    retry_failed: Annotated[
        bool,
        typer.Option("--retry-failed", help="Retry failed Outbox items from a COMMIT_FAILED tx."),
    ] = False,
    upstream_cmd: Annotated[
        str | None,
        typer.Option("--upstream-cmd", help="Upstream stdio MCP server command to flush Outbox."),
    ] = None,
    upstream_url: Annotated[
        str | None,
        typer.Option("--upstream-url", help="Upstream HTTP MCP server URL to flush Outbox."),
    ] = None,
    demo_mode: Annotated[
        bool,
        typer.Option("--demo", help="Execute against the local simulated demo services."),
    ] = False,
    demo_state: Annotated[
        Path,
        typer.Option("--state-file", help="Path to simulated demo state JSON."),
    ] = Path(DEFAULT_DEMO_STATE),
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Emit machine-readable JSON output."),
    ] = False,
) -> None:
    """Commit a transaction and flush all staged irreversible Outbox actions."""
    has_upstream, upstream_cmd_args = _validate_upstream_options(
        demo=demo_mode,
        upstream_cmd=upstream_cmd,
        upstream_url=upstream_url,
    )
    manifest, _ = _load_cli_manifest(config, demo=demo_mode)
    db_path = _resolve_db_path(db, demo=demo_mode)
    if store_spec is None:
        _require_existing_db(db_path)

    with _open_store(db_path, store_spec) as store:
        resolved_tx_id = _resolve_tx_id(store, tx_id, latest=latest, db_path=db_path)
        target_statuses = {OutboxStatus.STAGED}
        if retry_failed:
            target_statuses.add(OutboxStatus.FAILED)
        pending_outbox = [
            item
            for item in store.list_outbox_items(resolved_tx_id)
            if item.status in target_statuses
        ]
        if pending_outbox and not has_upstream:
            _fail(
                "Error:",
                f"Transaction '{resolved_tx_id}' has {len(pending_outbox)} pending Outbox action(s) "
                "requiring an upstream target. Pass --upstream-cmd, --upstream-url, or --demo.",
                code=2,
            )

    async def _run() -> None:
        executor, resource = _build_cli_executor(
            demo=demo_mode,
            demo_state=demo_state,
            upstream_cmd_args=upstream_cmd_args,
            upstream_url=upstream_url,
        )
        try:
            if resource is not None:
                await resource.start()
            with _open_store(db_path, store_spec) as store:
                engine = SagaEngine(store, manifest, executor)
                result = await engine.commit(resolved_tx_id, retry_failed=retry_failed)
                if as_json:
                    typer.echo(result.model_dump_json(indent=2))
                else:
                    render_commit_result(console, result)
        finally:
            if resource is not None:
                await resource.close()

    try:
        asyncio.run(_run())
    except (TxUnwindError, RuntimeError) as exc:
        _fail("Commit failed:", str(exc), code=1)


@app.command()
def rollback(
    tx_id: Annotated[
        str | None,
        typer.Argument(help="Transaction ID, unique prefix, or 'latest' to roll back."),
    ] = None,
    latest: Annotated[
        bool,
        typer.Option("--latest", "-l", help="Roll back the most recent transaction."),
    ] = False,
    config: Annotated[
        Path | None,
        typer.Option("--config", "-c", help="Path to txunwind.yaml / saga.yaml."),
    ] = None,
    db: Annotated[
        Path | None,
        typer.Option(
            "--db",
            envvar="TXUNWIND_DB",
            help="Path to SQLite WAL database (default: .txunwind/txunwind.db; .txunwind/demo.db with --demo).",
        ),
    ] = None,
    store_spec: Annotated[
        str | None,
        typer.Option(
            "--store",
            envvar="TXUNWIND_STORE",
            help="Pluggable WAL store URI (sqlite:///..., postgresql://...) or 'module:Class'.",
        ),
    ] = None,
    reason: Annotated[
        str | None,
        typer.Option("--reason", "-r", help="Audit reason recorded in the WAL."),
    ] = "manual CLI rollback",
    upstream_cmd: Annotated[
        str | None,
        typer.Option("--upstream-cmd", help="Upstream stdio MCP server command for compensations."),
    ] = None,
    upstream_url: Annotated[
        str | None,
        typer.Option("--upstream-url", help="Upstream HTTP MCP server URL for compensations."),
    ] = None,
    demo_mode: Annotated[
        bool,
        typer.Option("--demo", help="Execute compensations against local simulated demo services."),
    ] = False,
    demo_state: Annotated[
        Path,
        typer.Option("--state-file", help="Path to simulated demo state JSON."),
    ] = Path(DEFAULT_DEMO_STATE),
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Emit machine-readable JSON output."),
    ] = False,
) -> None:
    """Discard staged Outbox items and execute LIFO compensating actions for a transaction."""
    has_upstream, upstream_cmd_args = _validate_upstream_options(
        demo=demo_mode,
        upstream_cmd=upstream_cmd,
        upstream_url=upstream_url,
    )
    manifest, _ = _load_cli_manifest(config, demo=demo_mode)
    db_path = _resolve_db_path(db, demo=demo_mode)
    if store_spec is None:
        _require_existing_db(db_path)

    with _open_store(db_path, store_spec) as store:
        resolved_tx_id = _resolve_tx_id(store, tx_id, latest=latest, db_path=db_path)
        comp_steps = [
            step
            for step in store.list_steps(resolved_tx_id)
            if step.tier in (ReversibilityTier.REVERSIBLE, ReversibilityTier.COMPENSATABLE)
            and step.status == StepStatus.COMPLETED
        ]
        if comp_steps and not has_upstream:
            _fail(
                "Error:",
                f"Transaction '{resolved_tx_id}' has {len(comp_steps)} completed mutation(s) "
                "requiring an upstream target to compensate. Pass --upstream-cmd, --upstream-url, "
                "or --demo.",
                code=2,
            )

    is_partial = False

    async def _run() -> None:
        nonlocal is_partial
        executor, resource = _build_cli_executor(
            demo=demo_mode,
            demo_state=demo_state,
            upstream_cmd_args=upstream_cmd_args,
            upstream_url=upstream_url,
        )
        try:
            if resource is not None:
                await resource.start()
            with _open_store(db_path, store_spec) as store:
                engine = SagaEngine(store, manifest, executor)
                result = await engine.rollback(resolved_tx_id, reason=reason)
                is_partial = (
                    result.transaction.status == TransactionStatus.PARTIAL_ROLLBACK
                    or bool(result.dlq_items)
                )
                if as_json:
                    typer.echo(result.model_dump_json(indent=2))
                else:
                    render_rollback_result(console, result)
                    if result.dlq_items:
                        render_dlq_table(console, result.dlq_items)
        finally:
            if resource is not None:
                await resource.close()

    try:
        asyncio.run(_run())
    except (TxUnwindError, RuntimeError) as exc:
        _fail("Rollback failed:", str(exc), code=1)

    if is_partial:
        raise typer.Exit(code=1)


@app.command()
def dlq(
    tx_id: Annotated[
        str | None,
        typer.Option(
            "--tx", help="Filter DLQ items to a transaction ID, unique prefix, or 'latest'."
        ),
    ] = None,
    retry_id: Annotated[
        str | None,
        typer.Option(
            "--retry",
            help="Replay a DLQ item by ID, unique prefix, or 'latest' against the upstream server.",
        ),
    ] = None,
    config: Annotated[
        Path | None,
        typer.Option(
            "--config", "-c", help="Path to txunwind.yaml / saga.yaml (used with --retry)."
        ),
    ] = None,
    upstream_cmd: Annotated[
        str | None,
        typer.Option(
            "--upstream-cmd", help="Upstream stdio MCP server command (used with --retry)."
        ),
    ] = None,
    upstream_url: Annotated[
        str | None,
        typer.Option("--upstream-url", help="Upstream HTTP MCP server URL (used with --retry)."),
    ] = None,
    demo_mode: Annotated[
        bool,
        typer.Option("--demo", help="Replay DLQ item against local simulated demo services."),
    ] = False,
    demo_state: Annotated[
        Path,
        typer.Option("--state-file", help="Path to simulated demo state JSON."),
    ] = Path(DEFAULT_DEMO_STATE),
    all_items: Annotated[
        bool,
        typer.Option("--all", help="Include resolved/ignored DLQ items, not just open ones."),
    ] = False,
    db: Annotated[
        Path | None,
        typer.Option(
            "--db",
            envvar="TXUNWIND_DB",
            help="Path to SQLite WAL database (default: .txunwind/txunwind.db; .txunwind/demo.db with --demo).",
        ),
    ] = None,
    store_spec: Annotated[
        str | None,
        typer.Option(
            "--store",
            envvar="TXUNWIND_STORE",
            help="Pluggable WAL store URI (sqlite:///..., postgresql://...) or 'module:Class'.",
        ),
    ] = None,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Emit machine-readable JSON output."),
    ] = False,
) -> None:
    """Inspect or replay Dead Letter Queue entries from partial rollbacks."""
    db_path = _resolve_db_path(db, demo=demo_mode)

    if retry_id is not None:
        has_upstream, upstream_cmd_args = _validate_upstream_options(
            demo=demo_mode,
            upstream_cmd=upstream_cmd,
            upstream_url=upstream_url,
        )
        if not has_upstream:
            _fail(
                "Error:",
                "Replaying a DLQ item requires an upstream target. "
                "Pass --upstream-cmd, --upstream-url, or --demo.",
                code=2,
            )
        manifest, _ = _load_cli_manifest(config, demo=demo_mode)
        if store_spec is None:
            _require_existing_db(db_path)

        with _open_store(db_path, store_spec) as store:
            resolved_dlq_id = _resolve_dlq_id(store, retry_id, db_path=db_path)

        retry_failed = False

        async def _run_retry() -> None:
            nonlocal retry_failed
            executor, resource = _build_cli_executor(
                demo=demo_mode,
                demo_state=demo_state,
                upstream_cmd_args=upstream_cmd_args,
                upstream_url=upstream_url,
            )
            try:
                if resource is not None:
                    await resource.start()
                with _open_store(db_path, store_spec) as store:
                    engine = SagaEngine(store, manifest, executor)
                    updated = await engine.rollback_engine.retry_dlq_item(resolved_dlq_id)
                    retry_failed = updated.status != DLQStatus.RESOLVED
                    if as_json:
                        typer.echo(updated.model_dump_json(indent=2))
                    else:
                        render_dlq_table(console, [updated])
                        if not retry_failed:
                            console.print(
                                f"[bold green]✓ DLQ item {escape(updated.dlq_id)} resolved.[/bold green]"
                            )
                        else:
                            err_console.print(
                                f"[bold red]✗ DLQ retry failed:[/bold red] {escape(updated.last_error)}"
                            )
            finally:
                if resource is not None:
                    await resource.close()

        try:
            asyncio.run(_run_retry())
        except (TxUnwindError, KeyError, RuntimeError) as exc:
            _fail("DLQ retry error:", str(exc), code=1)

        if retry_failed:
            raise typer.Exit(code=1)
        return

    if store_spec is None and str(db_path) != ":memory:" and not db_path.is_file():
        if db_path.exists():
            _fail("Error:", f"Database path '{db_path}' is not a regular file.", code=1)
        if as_json:
            typer.echo("[]")
        else:
            console.print(f"[dim]{escape(_missing_db_message(db_path))}[/dim]")
        return

    with _open_store(db_path, store_spec) as store:
        resolved_tx_filter = (
            _resolve_tx_id(store, tx_id, latest=False, db_path=db_path)
            if tx_id is not None
            else None
        )
        items = store.list_dlq_items(
            tx_id=resolved_tx_filter,
            status=None if all_items else DLQStatus.OPEN,
        )
        if as_json:
            typer.echo(json.dumps([i.model_dump(mode="json") for i in items], indent=2))
        else:
            render_dlq_table(console, items)


@app.command()
def validate(
    manifest: Annotated[
        Path | None,
        typer.Argument(
            help="Path to manifest YAML (auto-discovers txunwind.yaml / saga.yaml if omitted)."
        ),
    ] = None,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Emit machine-readable JSON validation output."),
    ] = False,
) -> None:
    """Validate a txunwind.yaml manifest (syntax, extends, tool policies, and JSONPaths)."""
    target = manifest if manifest is not None else discover_manifest()
    if target is None:
        msg = (
            "No manifest found (expected txunwind.yaml, txunwind.yml, or saga.yaml). "
            "Pass a file path explicitly or run `txunwind init`."
        )
        if as_json:
            typer.echo(json.dumps({"valid": False, "path": None, "error": msg}, indent=2))
            raise typer.Exit(code=1)
        _fail("Error:", msg, code=1)

    try:
        loaded = load_manifest(target)
    except TxUnwindError as exc:
        if as_json:
            typer.echo(
                json.dumps({"valid": False, "path": str(target), "error": str(exc)}, indent=2)
            )
            raise typer.Exit(code=1) from exc
        _fail("Invalid manifest:", str(exc), code=1)

    warnings: list[str] = []
    if not loaded.tools and loaded.unclassified_policy == UnclassifiedToolPolicy.DENY:
        warnings.append(
            "Manifest declares 0 tools while unclassified_policy is 'deny'; "
            "all upstream tool calls will be denied."
        )
    for tool_name, policy in loaded.tools.items():
        if policy.pre_fetch is not None and policy.pre_fetch.tool not in loaded.tools:
            warnings.append(
                f"tools.{tool_name}.pre_fetch.tool '{policy.pre_fetch.tool}' is not declared in "
                f"'tools' (pre_fetch invokes it directly, but direct agent calls follow "
                f"unclassified_policy='{loaded.unclassified_policy.value}')."
            )
        if policy.compensate_with and policy.compensate_with not in loaded.tools:
            warnings.append(
                f"tools.{tool_name}.compensate_with '{policy.compensate_with}' is not declared in "
                f"'tools' (rollback invokes it directly; direct agent calls follow "
                f"unclassified_policy='{loaded.unclassified_policy.value}')."
            )

    tier_counts: dict[str, int] = {t.value: 0 for t in ReversibilityTier}
    for policy in loaded.tools.values():
        tier_counts[policy.tier.value] += 1

    if as_json:
        payload = {
            "valid": True,
            "path": str(target),
            "unclassified_policy": loaded.unclassified_policy.value,
            "tool_count": len(loaded.tools),
            "tiers": tier_counts,
            "warnings": warnings,
        }
        typer.echo(json.dumps(payload, indent=2))
    else:
        render_validation_result(console, str(target), loaded, warnings)


@app.command()
def presets(
    name: Annotated[
        str | None,
        typer.Argument(help="Optional preset name to inspect (omit to list all built-in presets)."),
    ] = None,
    raw: Annotated[
        bool,
        typer.Option("--raw", help="Print the raw YAML source of the specified preset."),
    ] = False,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Emit machine-readable JSON output."),
    ] = False,
) -> None:
    """List built-in starter presets or inspect all tools classified in a preset."""
    if name is None:
        if raw:
            _fail(
                "Error:",
                "--raw requires a preset name (e.g. `txunwind presets github --raw`).",
                code=2,
            )
        summaries: list[dict[str, Any]] = []
        for preset_name in list_presets():
            manifest = load_manifest_from_yaml(read_preset_text(preset_name))
            tiers: dict[str, int] = {t.value: 0 for t in ReversibilityTier}
            for policy in manifest.tools.values():
                tiers[policy.tier.value] += 1
            summaries.append(
                {
                    "name": preset_name,
                    "tool_count": len(manifest.tools),
                    "tiers": tiers,
                }
            )
        if as_json:
            typer.echo(json.dumps(summaries, indent=2))
        else:
            render_presets_list(console, summaries)
        return

    try:
        raw_yaml = read_preset_text(name)
    except FileNotFoundError as exc:
        _fail("Error:", str(exc), code=1)

    if raw:
        typer.echo(raw_yaml, nl=False)
        return

    manifest = load_manifest_from_yaml(raw_yaml)
    if as_json:
        typer.echo(manifest.model_dump_json(indent=2))
    else:
        render_preset_detail(console, name.strip().lower(), manifest)


@app.command()
def init(
    preset: Annotated[
        str | None,
        typer.Option(
            "--preset",
            "-p",
            help="Comma-separated starter presets (e.g. linear,gmail,stripe,slack,github) or 'none'.",
        ),
    ] = None,
    output: Annotated[
        Path,
        typer.Option("--output", "-o", help="Destination manifest path."),
    ] = Path("txunwind.yaml"),
    force: Annotated[
        bool,
        typer.Option("--force", "-f", help="Overwrite an existing manifest file."),
    ] = False,
) -> None:
    """Generate a starter txunwind.yaml manifest using built-in community presets."""
    available = list_presets()
    if preset is None:
        selected = available
    elif preset.strip().lower() == "none":
        selected = []
    else:
        selected = [p.strip().lower() for p in preset.split(",") if p.strip()]
        if not selected:
            _fail(
                "Error:",
                "Invalid empty --preset value. Pass comma-separated presets "
                f"({', '.join(available)}) or 'none'.",
                code=2,
            )

    unknown = [p for p in selected if p not in available]
    if unknown:
        _fail(
            "Unknown preset(s):",
            f"{', '.join(unknown)}. Available presets: {', '.join(available) or '(none)'}",
            code=1,
        )

    if output.exists() and not force:
        _fail(
            "Error:",
            f"Refusing to overwrite existing {output}. Pass --force to replace it.",
            code=1,
        )

    extends_block = (
        "extends:\n" + "".join(f"  - preset:{name}\n" for name in selected) if selected else ""
    )
    content = (
        "# txunwind declarative Saga manifest\n"
        "# Docs: https://txunwind.dev\n"
        'version: "1"\n'
        f"{extends_block}"
        "unclassified_policy: deny\n"
        "defaults:\n"
        "  max_steps: 50\n"
        "  max_mutations: 25\n"
        "  max_staged_outbox: 20\n"
        "  timeout_seconds: 300\n"
        "tools: {}\n"
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(content, encoding="utf-8")
    console.print(
        f"[bold green]✓ Created {escape(str(output))}[/bold green] "
        f"(presets: {', '.join(selected) if selected else 'none'})"
    )


@app.command(
    context_settings={"allow_extra_args": True, "ignore_unknown_options": False},
)
def proxy(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", "-c", help="Path to txunwind.yaml / saga.yaml manifest."),
    ] = None,
    demo_mode: Annotated[
        bool,
        typer.Option(
            "--demo",
            help="Load the built-in demo manifest (pairs with `python -m txunwind.demo.mock_mcp_server`).",
        ),
    ] = False,
    transport: Annotated[
        str,
        typer.Option("--transport", "-t", help="Proxy transport: 'stdio' or 'http'."),
    ] = "stdio",
    upstream_url: Annotated[
        str | None,
        typer.Option(
            "--upstream-url", help="Upstream MCP HTTP endpoint (required for --transport http)."
        ),
    ] = None,
    host: Annotated[
        str,
        typer.Option("--host", help="HTTP bind address (strictly 127.0.0.1 by default)."),
    ] = "127.0.0.1",
    port: Annotated[
        int,
        typer.Option("--port", help="HTTP bind port for --transport http."),
    ] = 8765,
    db: Annotated[
        Path | None,
        typer.Option(
            "--db",
            envvar="TXUNWIND_DB",
            help="Path to SQLite WAL database (default: .txunwind/txunwind.db; .txunwind/demo.db with --demo).",
        ),
    ] = None,
    store_spec: Annotated[
        str | None,
        typer.Option(
            "--store",
            envvar="TXUNWIND_STORE",
            help="Pluggable WAL store URI (sqlite:///..., postgresql://...) or 'module:Class'.",
        ),
    ] = None,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Start auto-session transactions in dry-run approval mode."),
    ] = False,
    auto_session: Annotated[
        bool,
        typer.Option(
            "--auto-session/--explicit-tx",
            help="Automatically open a transaction per MCP session or require tx_begin.",
        ),
    ] = True,
    inject_meta_tools: Annotated[
        bool,
        typer.Option(
            "--meta-tools/--no-meta-tools",
            help="Expose tx_begin, tx_commit, tx_rollback, tx_diff, and tx_status MCP tools.",
        ),
    ] = True,
) -> None:
    """Start a transparent MCP Proxy intercepting tools/call with WAL, Outbox, and LIFO rollback.

    Examples:
      txunwind proxy --demo -- python -m txunwind.demo.mock_mcp_server
      txunwind proxy --config examples/filesystem_mcp.yaml -- npx -y @modelcontextprotocol/server-filesystem /absolute/path
      txunwind proxy --config examples/filesystem_mcp.yaml --transport http --upstream-url http://127.0.0.1:3001/mcp
    """
    manifest, manifest_source = _load_cli_manifest(config, demo=demo_mode)
    if manifest_source is None:
        _warn(
            "No manifest found (pass --config <path>, --demo, or create txunwind.yaml). "
            "Running with empty manifest (unclassified_policy=deny) — all upstream tool calls "
            "will be denied."
        )

    db_path = _resolve_db_path(db, demo=demo_mode)
    transport_norm = transport.strip().lower()

    if transport_norm == "stdio":
        upstream_args = list(ctx.args)
        if upstream_args and upstream_args[0] == "--":
            upstream_args = upstream_args[1:]
        if not upstream_args:
            _fail(
                "Error:",
                "stdio proxy requires an upstream MCP server command after `--`.\n"
                "Example: txunwind proxy --demo -- python -m txunwind.demo.mock_mcp_server",
                code=2,
            )

        from txunwind.proxy.stdio import run_stdio_proxy

        asyncio.run(
            run_stdio_proxy(
                upstream_cmd=upstream_args,
                manifest=manifest,
                db_path=db_path,
                store_spec=store_spec,
                dry_run=dry_run,
                auto_session=auto_session,
                inject_meta_tools=inject_meta_tools,
            )
        )
    elif transport_norm == "http":
        if ctx.args:
            _fail(
                "Error:",
                f"Unexpected positional arguments for --transport http: {' '.join(ctx.args)}",
                code=2,
            )
        if not upstream_url:
            _fail("Error:", "--transport http requires --upstream-url.", code=2)

        from txunwind.proxy.http import run_http_proxy

        run_http_proxy(
            upstream_url=upstream_url,
            manifest=manifest,
            db_path=db_path,
            store_spec=store_spec,
            host=host,
            port=port,
            dry_run=dry_run,
            auto_session=auto_session,
            inject_meta_tools=inject_meta_tools,
        )
    else:
        _fail("Error:", f"Unknown transport '{transport}'. Use 'stdio' or 'http'.", code=2)


def main() -> None:
    """CLI entrypoint."""
    app()
