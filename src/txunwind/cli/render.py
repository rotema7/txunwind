"""Rich terminal renderers for txunwind CLI views."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from rich import box
from rich.panel import Panel
from rich.table import Table

from txunwind.models import (
    CommitResult,
    DeadLetterItem,
    OutboxItem,
    OutboxStatus,
    ReversibilityTier,
    RollbackResult,
    Step,
    StepStatus,
    Transaction,
    TransactionDiff,
    TransactionStatus,
)

if TYPE_CHECKING:
    from rich.console import Console

_TX_STATUS_STYLE: dict[TransactionStatus, str] = {
    TransactionStatus.ACTIVE: "cyan",
    TransactionStatus.AWAITING_APPROVAL: "bold yellow",
    TransactionStatus.COMMITTING: "blue",
    TransactionStatus.COMMITTED: "bold green",
    TransactionStatus.COMMIT_FAILED: "bold red",
    TransactionStatus.ROLLING_BACK: "magenta",
    TransactionStatus.ROLLED_BACK: "bold cyan",
    TransactionStatus.PARTIAL_ROLLBACK: "bold red",
}

_STEP_STATUS_STYLE: dict[StepStatus, str] = {
    StepStatus.PENDING: "dim",
    StepStatus.PRE_FETCHING: "blue",
    StepStatus.EXECUTING: "cyan",
    StepStatus.COMPLETED: "green",
    StepStatus.STAGED: "yellow",
    StepStatus.FAILED: "bold red",
    StepStatus.COMPENSATING: "magenta",
    StepStatus.COMPENSATED: "cyan",
    StepStatus.COMPENSATION_FAILED: "bold red",
    StepStatus.UNKNOWN: "bold yellow",
}

_TIER_STYLE: dict[ReversibilityTier, str] = {
    ReversibilityTier.READ_ONLY: "dim",
    ReversibilityTier.REVERSIBLE: "green",
    ReversibilityTier.COMPENSATABLE: "blue",
    ReversibilityTier.IRREVERSIBLE: "bold yellow",
}


def _compact_json(data: Any, limit: int = 88) -> str:
    if data is None:
        return "—"
    raw = json.dumps(data, sort_keys=True, separators=(", ", ": "), default=str)
    if len(raw) > limit:
        return raw[: limit - 1] + "…"
    return raw


def render_transaction_status(
    console: Console,
    tx: Transaction,
    steps: list[Step],
    outbox: list[OutboxItem],
    dlq: list[DeadLetterItem],
) -> None:
    """Render full status summary for a single transaction."""
    style = _TX_STATUS_STYLE.get(tx.status, "white")
    header_lines = [
        f"[bold]Transaction:[/bold] {tx.tx_id}",
        f"[bold]Status:[/bold]      [{style}]{tx.status.value}[/{style}]   "
        f"[bold]Mode:[/bold] {tx.mode.value}",
        f"[bold]Label:[/bold]       {tx.label or '—'}   "
        f"[bold]Steps:[/bold] {tx.step_count}   "
        f"[bold]Mutations:[/bold] {tx.mutation_count}",
        f"[bold]Created:[/bold]     {tx.created_at.isoformat()}",
    ]
    if tx.error:
        header_lines.append(f"[bold red]Error:[/bold red]       {tx.error}")

    console.print(Panel("\n".join(header_lines), title="txunwind status", border_style="cyan"))

    table = Table(title="Write-Ahead Log (Steps)", box=box.ROUNDED, expand=True)
    table.add_column("#", justify="right", style="dim", width=3)
    table.add_column("Tool", style="bold")
    table.add_column("Tier")
    table.add_column("Status")
    table.add_column("Input / Pre-State / Output")

    for step in steps:
        t_style = _TIER_STYLE.get(step.tier, "white")
        s_style = _STEP_STATUS_STYLE.get(step.status, "white")
        details: list[str] = [f"in={_compact_json(step.input_args, 64)}"]
        if step.pre_state is not None:
            details.append(f"pre={_compact_json(step.pre_state, 64)}")
        if step.output is not None:
            details.append(f"out={_compact_json(step.output, 64)}")
        if step.compensation_tool:
            details.append(
                f"undo={step.compensation_tool}({_compact_json(step.compensation_args, 48)})"
            )
        if step.error:
            details.append(f"[red]err={step.error}[/red]")

        table.add_row(
            str(step.step_index),
            step.tool_name,
            f"[{t_style}]{step.tier.value}[/{t_style}]",
            f"[{s_style}]{step.status.value}[/{s_style}]",
            "\n".join(details),
        )
    console.print(table)

    if outbox:
        obx_table = Table(title="Transactional Outbox", box=box.ROUNDED, expand=True)
        obx_table.add_column("Receipt", style="yellow")
        obx_table.add_column("Tool", style="bold")
        obx_table.add_column("Status")
        obx_table.add_column("Arguments")
        for item in outbox:
            obx_style = {
                OutboxStatus.STAGED: "bold yellow",
                OutboxStatus.DISPATCHED: "bold green",
                OutboxStatus.DISCARDED: "dim cyan",
                OutboxStatus.FAILED: "bold red",
                OutboxStatus.DISPATCHING: "blue",
            }.get(item.status, "white")
            obx_table.add_row(
                item.receipt_id,
                item.tool_name,
                f"[{obx_style}]{item.status.value}[/{obx_style}]",
                _compact_json(item.args, 80),
            )
        console.print(obx_table)

    if dlq:
        render_dlq_table(console, dlq)


def render_transactions_list(console: Console, txs: list[Transaction]) -> None:
    """Render a summary table of recent transactions."""
    if not txs:
        console.print("[dim]No transactions found in the WAL store.[/dim]")
        return

    table = Table(title="Recent Transactions", box=box.ROUNDED, expand=True)
    table.add_column("TX ID", style="bold")
    table.add_column("Status")
    table.add_column("Mode")
    table.add_column("Label")
    table.add_column("Steps", justify="right")
    table.add_column("Mutations", justify="right")
    table.add_column("Created (UTC)")

    for tx in txs:
        style = _TX_STATUS_STYLE.get(tx.status, "white")
        table.add_row(
            tx.tx_id,
            f"[{style}]{tx.status.value}[/{style}]",
            tx.mode.value,
            tx.label or "—",
            str(tx.step_count),
            str(tx.mutation_count),
            tx.created_at.strftime("%Y-%m-%d %H:%M:%S"),
        )
    console.print(table)


def render_diff(console: Console, diff: TransactionDiff) -> None:
    """Render a dry-run / pre-commit diff of mutations and staged irreversible actions."""
    tx = diff.transaction
    style = _TX_STATUS_STYLE.get(tx.status, "white")
    console.print(
        Panel(
            f"[bold]{tx.tx_id}[/bold]  [{style}]{tx.status.value}[/{style}]  "
            f"(mutations={len(diff.mutations)}, staged_outbox={len(diff.staged_outbox)}, "
            f"read_only={diff.read_only_count})",
            title="txunwind diff (Dry-Run & Commit Preview)",
            border_style="yellow",
        )
    )

    if diff.mutations:
        mut_table = Table(
            title="Executed Mutations (Rollback Plan Ready)", box=box.ROUNDED, expand=True
        )
        mut_table.add_column("#", justify="right", width=3)
        mut_table.add_column("Tool", style="bold")
        mut_table.add_column("Pre-State")
        mut_table.add_column("New State / Output")
        mut_table.add_column("Rollback Action", style="cyan")
        for step in diff.mutations:
            undo = (
                f"{step.compensation_tool}({_compact_json(step.compensation_args, 52)})"
                if step.compensation_tool
                else "—"
            )
            mut_table.add_row(
                str(step.step_index),
                step.tool_name,
                _compact_json(step.pre_state, 48),
                _compact_json(step.output, 48),
                undo,
            )
        console.print(mut_table)

    if diff.staged_outbox:
        out_table = Table(
            title="Staged Irreversible Actions (Will Fire on Commit)",
            box=box.ROUNDED,
            border_style="yellow",
            expand=True,
        )
        out_table.add_column("Receipt", style="bold yellow")
        out_table.add_column("Tool", style="bold")
        out_table.add_column("Payload")
        for item in diff.staged_outbox:
            out_table.add_row(item.receipt_id, item.tool_name, _compact_json(item.args, 90))
        console.print(out_table)
    else:
        console.print("[dim]No staged irreversible actions pending in Outbox.[/dim]")


def render_dlq_table(console: Console, items: list[DeadLetterItem]) -> None:
    """Render Dead Letter Queue entries requiring manual intervention."""
    if not items:
        console.print("[green]Dead Letter Queue is empty.[/green]")
        return

    table = Table(title="Dead Letter Queue (DLQ)", box=box.ROUNDED, border_style="red", expand=True)
    table.add_column("DLQ ID", style="bold red")
    table.add_column("TX ID")
    table.add_column("Step #", justify="right")
    table.add_column("Compensation")
    table.add_column("Attempts", justify="right")
    table.add_column("Status")
    table.add_column("Last Error")

    for item in items:
        table.add_row(
            item.dlq_id,
            item.tx_id,
            str(item.step_index),
            f"{item.compensation_tool}({_compact_json(item.compensation_args, 42)})",
            str(item.attempts),
            item.status.value,
            item.last_error[:80],
        )
    console.print(table)


def render_rollback_result(console: Console, result: RollbackResult) -> None:
    """Render summary of a completed rollback operation."""
    tx = result.transaction
    style = _TX_STATUS_STYLE.get(tx.status, "white")
    lines = [
        f"[bold]Transaction:[/bold]       {tx.tx_id}",
        f"[bold]Final Status:[/bold]      [{style}]{tx.status.value}[/{style}]",
        f"[bold]Outbox Discarded:[/bold]  {len(result.discarded_outbox)} staged action(s) cancelled",
        f"[bold]Steps Compensated:[/bold] {len(result.compensated_steps)} step(s) unwound (LIFO)",
        f"[bold]DLQ Enqueued:[/bold]      {len(result.dlq_items)}",
    ]
    console.print(Panel("\n".join(lines), title="Rollback Complete", border_style="cyan"))


def render_commit_result(console: Console, result: CommitResult) -> None:
    """Render summary of a completed commit operation."""
    tx = result.transaction
    lines = [
        f"[bold]Transaction:[/bold]       {tx.tx_id}",
        f"[bold]Final Status:[/bold]      [bold green]{tx.status.value}[/bold green]",
        f"[bold]Outbox Dispatched:[/bold] {len(result.dispatched)} action(s) executed",
    ]
    console.print(Panel("\n".join(lines), title="Commit Complete", border_style="green"))
