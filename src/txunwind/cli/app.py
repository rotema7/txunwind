"""Typer CLI entry point for txunwind."""

from __future__ import annotations

import asyncio
import json
import shlex
from pathlib import Path
from typing import Annotated, Any

import typer
from rich.console import Console

from txunwind import __version__
from txunwind.cli.render import (
    render_commit_result,
    render_diff,
    render_dlq_table,
    render_rollback_result,
    render_transaction_status,
    render_transactions_list,
)
from txunwind.demo.mock_services import MockWorkspace, get_demo_manifest
from txunwind.demo.runner import run_demo
from txunwind.engine import CallableToolExecutor, SagaEngine, ToolExecutor
from txunwind.errors import TxUnwindError
from txunwind.manifest import discover_manifest, load_manifest
from txunwind.models import DLQStatus, SagaManifest
from txunwind.presets import list_presets
from txunwind.store.sqlite import SQLiteWALStore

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


def _load_cli_manifest(config: Path | None, *, demo: bool) -> SagaManifest:
    if demo:
        return get_demo_manifest()
    if config is not None:
        return load_manifest(config)
    discovered = discover_manifest()
    if discovered is not None:
        return load_manifest(discovered)
    return SagaManifest()


def _build_cli_executor(
    *,
    demo: bool,
    demo_state: Path,
    upstream_cmd: str | None,
    upstream_url: str | None,
) -> tuple[ToolExecutor, Any]:
    """Build an executor plus optional async context resource to clean up."""
    if demo:
        return MockWorkspace(state_file=demo_state).build_executor(), None
    if upstream_cmd:
        from txunwind.proxy.stdio import StdioUpstreamClient

        client = StdioUpstreamClient(shlex.split(upstream_cmd))
        return client, client
    if upstream_url:
        from txunwind.proxy.http import HttpUpstreamClient

        http_client = HttpUpstreamClient(upstream_url)
        return http_client, http_client
    return _NoOpExecutor(), None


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
        typer.Argument(help="Transaction ID to inspect (omit to list recent transactions)."),
    ] = None,
    db: Annotated[
        Path,
        typer.Option("--db", help="Path to SQLite WAL database."),
    ] = Path(DEFAULT_DB),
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
    with SQLiteWALStore(db) as store:
        if tx_id is None:
            txs = store.list_transactions(limit=limit)
            if as_json:
                typer.echo(json.dumps([t.model_dump(mode="json") for t in txs], indent=2))
            else:
                render_transactions_list(console, txs)
            return

        tx = store.get_transaction(tx_id)
        if tx is None:
            console.print(f"[bold red]Error:[/bold red] Transaction '{tx_id}' not found in {db}.")
            raise typer.Exit(code=1)

        steps = store.list_steps(tx_id)
        outbox = store.list_outbox_items(tx_id)
        dlq = store.list_dlq_items(tx_id=tx_id)
        if as_json:
            payload = {
                "transaction": tx.model_dump(mode="json"),
                "steps": [s.model_dump(mode="json") for s in steps],
                "outbox": [o.model_dump(mode="json") for o in outbox],
                "dlq": [d.model_dump(mode="json") for d in dlq],
            }
            typer.echo(json.dumps(payload, indent=2))
        else:
            render_transaction_status(console, tx, steps, outbox, dlq)


@app.command()
def diff(
    tx_id: Annotated[str, typer.Argument(help="Transaction ID to preview.")],
    db: Annotated[
        Path,
        typer.Option("--db", help="Path to SQLite WAL database."),
    ] = Path(DEFAULT_DB),
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Emit machine-readable JSON output."),
    ] = False,
) -> None:
    """Preview executed mutations, rollback mappings, and staged Outbox actions before commit."""
    with SQLiteWALStore(db) as store:
        engine = SagaEngine(store, SagaManifest(), CallableToolExecutor())
        try:
            tx_diff = engine.diff(tx_id)
        except TxUnwindError as exc:
            console.print(f"[bold red]Error:[/bold red] {exc}")
            raise typer.Exit(code=1) from exc

        if as_json:
            typer.echo(tx_diff.model_dump_json(indent=2))
        else:
            render_diff(console, tx_diff)


@app.command()
def commit(
    tx_id: Annotated[str, typer.Argument(help="Transaction ID to commit.")],
    config: Annotated[
        Path | None,
        typer.Option("--config", "-c", help="Path to txunwind.yaml / saga.yaml."),
    ] = None,
    db: Annotated[
        Path,
        typer.Option("--db", help="Path to SQLite WAL database."),
    ] = Path(DEFAULT_DB),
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
) -> None:
    """Commit a transaction and flush all staged irreversible Outbox actions."""
    manifest = _load_cli_manifest(config, demo=demo_mode)

    async def _run() -> None:
        executor, resource = _build_cli_executor(
            demo=demo_mode,
            demo_state=demo_state,
            upstream_cmd=upstream_cmd,
            upstream_url=upstream_url,
        )
        try:
            if resource is not None:
                await resource.start()
            with SQLiteWALStore(db) as store:
                engine = SagaEngine(store, manifest, executor)
                result = await engine.commit(tx_id, retry_failed=retry_failed)
                render_commit_result(console, result)
        finally:
            if resource is not None:
                await resource.close()

    try:
        asyncio.run(_run())
    except (TxUnwindError, RuntimeError) as exc:
        console.print(f"[bold red]Commit failed:[/bold red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command()
def rollback(
    tx_id: Annotated[str, typer.Argument(help="Transaction ID to roll back.")],
    config: Annotated[
        Path | None,
        typer.Option("--config", "-c", help="Path to txunwind.yaml / saga.yaml."),
    ] = None,
    db: Annotated[
        Path,
        typer.Option("--db", help="Path to SQLite WAL database."),
    ] = Path(DEFAULT_DB),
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
) -> None:
    """Discard staged Outbox items and execute LIFO compensating actions for a transaction."""
    manifest = _load_cli_manifest(config, demo=demo_mode)

    async def _run() -> None:
        executor, resource = _build_cli_executor(
            demo=demo_mode,
            demo_state=demo_state,
            upstream_cmd=upstream_cmd,
            upstream_url=upstream_url,
        )
        try:
            if resource is not None:
                await resource.start()
            with SQLiteWALStore(db) as store:
                engine = SagaEngine(store, manifest, executor)
                result = await engine.rollback(tx_id, reason=reason)
                render_rollback_result(console, result)
                if result.dlq_items:
                    render_dlq_table(console, result.dlq_items)
        finally:
            if resource is not None:
                await resource.close()

    try:
        asyncio.run(_run())
    except (TxUnwindError, RuntimeError) as exc:
        console.print(f"[bold red]Rollback failed:[/bold red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command()
def dlq(
    tx_id: Annotated[
        str | None,
        typer.Option("--tx", help="Filter DLQ items to a specific transaction ID."),
    ] = None,
    retry_id: Annotated[
        str | None,
        typer.Option(
            "--retry", help="Replay a specific DLQ item by ID against the upstream server."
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
        Path,
        typer.Option("--db", help="Path to SQLite WAL database."),
    ] = Path(DEFAULT_DB),
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Emit machine-readable JSON output."),
    ] = False,
) -> None:
    """Inspect or replay Dead Letter Queue entries from partial rollbacks."""
    if retry_id is not None:
        manifest = _load_cli_manifest(config, demo=demo_mode)

        async def _run_retry() -> None:
            executor, resource = _build_cli_executor(
                demo=demo_mode,
                demo_state=demo_state,
                upstream_cmd=upstream_cmd,
                upstream_url=upstream_url,
            )
            try:
                if resource is not None:
                    await resource.start()
                with SQLiteWALStore(db) as store:
                    engine = SagaEngine(store, manifest, executor)
                    updated = await engine.rollback_engine.retry_dlq_item(retry_id)
                    if as_json:
                        typer.echo(updated.model_dump_json(indent=2))
                    else:
                        render_dlq_table(console, [updated])
                        if updated.status == DLQStatus.RESOLVED:
                            console.print(
                                f"[bold green]✓ DLQ item {updated.dlq_id} resolved.[/bold green]"
                            )
                        else:
                            console.print(
                                f"[bold red]✗ DLQ retry failed:[/bold red] {updated.last_error}"
                            )
            finally:
                if resource is not None:
                    await resource.close()

        try:
            asyncio.run(_run_retry())
        except (TxUnwindError, KeyError, RuntimeError) as exc:
            console.print(f"[bold red]DLQ retry error:[/bold red] {exc}")
            raise typer.Exit(code=1) from exc
        return

    with SQLiteWALStore(db) as store:
        items = store.list_dlq_items(
            tx_id=tx_id,
            status=None if all_items else DLQStatus.OPEN,
        )
        if as_json:
            typer.echo(json.dumps([i.model_dump(mode="json") for i in items], indent=2))
        else:
            render_dlq_table(console, items)


@app.command()
def init(
    preset: Annotated[
        str | None,
        typer.Option(
            "--preset",
            "-p",
            help="Comma-separated starter presets (e.g. linear,gmail,stripe,slack,github).",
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
    selected = [p.strip().lower() for p in preset.split(",") if p.strip()] if preset else available
    unknown = [p for p in selected if p not in available]
    if unknown:
        console.print(
            f"[bold red]Unknown preset(s):[/bold red] {', '.join(unknown)}\n"
            f"Available presets: {', '.join(available) or '(none)'}"
        )
        raise typer.Exit(code=1)

    if output.exists() and not force:
        console.print(
            f"[bold red]Refusing to overwrite existing {output}.[/bold red] "
            "Pass --force to replace it."
        )
        raise typer.Exit(code=1)

    extends_block = (
        "extends:\n" + "".join(f"  - preset:{name}\n" for name in selected) if selected else ""
    )
    content = (
        "# txunwind declarative Saga manifest\n"
        "# Docs: https://github.com/txunwind/txunwind\n"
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
        f"[bold green]✓ Created {output}[/bold green] "
        f"(presets: {', '.join(selected) if selected else 'none'})"
    )


@app.command(
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
)
def proxy(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", "-c", help="Path to txunwind.yaml / saga.yaml manifest."),
    ] = None,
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
        Path,
        typer.Option("--db", help="Path to SQLite WAL database."),
    ] = Path(DEFAULT_DB),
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
      txunwind proxy --config txunwind.yaml -- python -m my_mcp_server
      txunwind proxy --config txunwind.yaml --transport http --upstream-url http://127.0.0.1:9000/mcp
    """
    manifest = _load_cli_manifest(config, demo=False)
    transport_norm = transport.strip().lower()

    if transport_norm == "stdio":
        upstream_args = list(ctx.args)
        if upstream_args and upstream_args[0] == "--":
            upstream_args = upstream_args[1:]
        if not upstream_args:
            console.print(
                "[bold red]Error:[/bold red] stdio proxy requires an upstream MCP server command after `--`.\n"
                "Example: txunwind proxy --config txunwind.yaml -- python -m txunwind.demo.mock_mcp_server"
            )
            raise typer.Exit(code=2)

        from txunwind.proxy.stdio import run_stdio_proxy

        asyncio.run(
            run_stdio_proxy(
                upstream_cmd=upstream_args,
                manifest=manifest,
                db_path=db,
                dry_run=dry_run,
                auto_session=auto_session,
                inject_meta_tools=inject_meta_tools,
            )
        )
    elif transport_norm == "http":
        if not upstream_url:
            console.print("[bold red]Error:[/bold red] --transport http requires --upstream-url.")
            raise typer.Exit(code=2)

        from txunwind.proxy.http import run_http_proxy

        run_http_proxy(
            upstream_url=upstream_url,
            manifest=manifest,
            db_path=db,
            host=host,
            port=port,
            dry_run=dry_run,
            auto_session=auto_session,
            inject_meta_tools=inject_meta_tools,
        )
    else:
        console.print(
            f"[bold red]Error:[/bold red] Unknown transport '{transport}'. Use 'stdio' or 'http'."
        )
        raise typer.Exit(code=2)


def main() -> None:
    """CLI entrypoint."""
    app()
