"""Rich terminal renderers for txunwind CLI views."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from rich import box
from rich.markup import escape
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from txunwind.models import (
    CommitResult,
    DeadLetterItem,
    OutboxItem,
    OutboxStatus,
    ReversibilityTier,
    RollbackResult,
    SagaManifest,
    Step,
    StepStatus,
    Transaction,
    TransactionDiff,
    TransactionStatus,
    TxEvent,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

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
    StepStatus.DISCARDED: "dim cyan",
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

_MUTATION_PRIORITY_KEYS: tuple[str, ...] = (
    "stage",
    "status",
    "state",
    "id",
    "invoice_id",
    "payment_id",
    "deal_id",
    "issue_id",
    "customer_id",
    "subscription_id",
    "amount_usd",
    "amount",
    "title",
    "name",
)

_OUTBOX_PRIORITY_KEYS: tuple[str, ...] = (
    "to",
    "recipient",
    "channel",
    "subject",
    "title",
    "amount_usd",
    "amount",
    "currency",
    "invoice_id",
    "customer_id",
    "id",
    "text",
    "body",
)


def _compact_json(
    data: Any,
    limit: int = 88,
    *,
    priority_keys: Sequence[str] = (),
) -> str:
    if data is None:
        return "—"
    if isinstance(data, dict) and priority_keys:
        ordered: dict[str, Any] = {}
        seen: set[str] = set()
        for key in priority_keys:
            if key in data and key not in seen:
                ordered[key] = data[key]
                seen.add(key)
        for key in sorted(data.keys(), key=str):
            if key not in seen:
                ordered[key] = data[key]
        raw = json.dumps(ordered, sort_keys=False, separators=(", ", ": "), default=str)
    else:
        raw = json.dumps(data, sort_keys=True, separators=(", ", ": "), default=str)
    if len(raw) > limit:
        return raw[: limit - 1] + "…"
    return raw


def _changed_keys(
    pre_state: dict[str, Any] | None,
    output: dict[str, Any] | None,
) -> tuple[str, ...]:
    if not isinstance(pre_state, dict) or not isinstance(output, dict):
        return ()
    all_keys = sorted(set(pre_state.keys()) | set(output.keys()), key=str)
    return tuple(k for k in all_keys if pre_state.get(k) != output.get(k))


def render_transaction_status(
    console: Console,
    tx: Transaction,
    steps: list[Step],
    outbox: list[OutboxItem],
    dlq: list[DeadLetterItem],
    *,
    events: list[TxEvent] | None = None,
) -> None:
    """Render full status summary for a single transaction."""
    style = _TX_STATUS_STYLE.get(tx.status, "white")
    label_text = escape(tx.label) if tx.label else "—"
    header_lines = [
        f"[bold]Transaction:[/bold]    {escape(tx.tx_id)}",
        f"[bold]Status:[/bold]         [{style}]{escape(tx.status.value)}[/{style}]   "
        f"[bold]Mode:[/bold] {escape(tx.mode.value)}",
        f"[bold]Label:[/bold]          {label_text}   "
        f"[bold]Steps:[/bold] {tx.step_count}   "
        f"[bold]Mutating Calls:[/bold] {tx.mutation_count}",
        f"[bold]Created:[/bold]        {tx.created_at.isoformat()}",
    ]
    if tx.completed_at is not None:
        header_lines.append(f"[bold]Completed:[/bold]      {tx.completed_at.isoformat()}")
    if tx.error:
        header_lines.append(f"[bold red]Error:[/bold red]          {escape(tx.error)}")

    console.print(Panel("\n".join(header_lines), title="txunwind status", border_style="cyan"))

    table = Table(title="Write-Ahead Log (Steps)", box=box.ROUNDED, expand=True)
    table.add_column("#", justify="right", style="dim", width=3)
    table.add_column("Tool", style="bold")
    table.add_column("Tier")
    table.add_column("Status")
    table.add_column("Details (Input / Pre-State / Output)")

    for step in steps:
        t_style = _TIER_STYLE.get(step.tier, "white")
        s_style = _STEP_STATUS_STYLE.get(step.status, "white")
        base_priority = (
            _OUTBOX_PRIORITY_KEYS
            if step.tier == ReversibilityTier.IRREVERSIBLE
            else _MUTATION_PRIORITY_KEYS
        )
        priority = _changed_keys(step.pre_state, step.output) + base_priority

        detail_text = Text()
        detail_text.append(f"in={_compact_json(step.input_args, 110, priority_keys=priority)}")
        if step.pre_state is not None:
            detail_text.append(f"\npre={_compact_json(step.pre_state, 96, priority_keys=priority)}")
        if step.output is not None:
            detail_text.append(f"\nout={_compact_json(step.output, 96, priority_keys=priority)}")
        if step.compensation_tool:
            detail_text.append(
                f"\nundo={step.compensation_tool}({_compact_json(step.compensation_args, 80)})",
                style="cyan",
            )
        if step.error:
            detail_text.append(f"\nerr={step.error}", style="red")

        table.add_row(
            str(step.step_index),
            Text(step.tool_name, style="bold"),
            f"[{t_style}]{escape(step.tier.value)}[/{t_style}]",
            f"[{s_style}]{escape(step.status.value)}[/{s_style}]",
            detail_text,
        )
    console.print(table)

    if outbox:
        obx_table = Table(title="Transactional Outbox", box=box.ROUNDED, expand=True)
        obx_table.add_column("Receipt", style="yellow", no_wrap=True)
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
            args_text = Text(_compact_json(item.args, 140, priority_keys=_OUTBOX_PRIORITY_KEYS))
            if item.error:
                args_text.append(f"\nerr={item.error}", style="red")
            obx_table.add_row(
                Text(item.receipt_id, style="yellow"),
                Text(item.tool_name, style="bold"),
                f"[{obx_style}]{escape(item.status.value)}[/{obx_style}]",
                args_text,
            )
        console.print(obx_table)

    if dlq:
        render_dlq_table(console, dlq)

    if events is not None:
        render_events_table(console, events)


def render_events_table(console: Console, events: list[TxEvent]) -> None:
    """Render append-only WAL audit trail events for a transaction."""
    if not events:
        console.print("[dim]No audit events recorded for this transaction.[/dim]")
        return

    table = Table(title="Audit Trail (Events)", box=box.ROUNDED, expand=True)
    table.add_column("#", justify="right", style="dim", width=4)
    table.add_column("Timestamp (UTC)", no_wrap=True)
    table.add_column("Event", style="bold")
    table.add_column("Payload")

    for ev in events:
        table.add_row(
            str(ev.event_id if ev.event_id is not None else "—"),
            ev.created_at.strftime("%Y-%m-%d %H:%M:%S"),
            Text(ev.event_type, style="bold"),
            Text(_compact_json(ev.payload, 120)),
        )
    console.print(table)


def render_transactions_list(console: Console, txs: list[Transaction]) -> None:
    """Render a summary table of recent transactions without clipping TX IDs."""
    if not txs:
        console.print("[dim]No transactions found in the WAL store.[/dim]")
        return

    table = Table(title="Recent Transactions", box=box.ROUNDED, expand=True)
    table.add_column("TX ID", style="bold", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Label / Created (UTC)")
    table.add_column("Steps", justify="right", no_wrap=True)

    for tx in txs:
        style = _TX_STATUS_STYLE.get(tx.status, "white")
        meta = Text()
        meta.append(tx.label or "—")
        if tx.mode.value != "normal":
            meta.append(f" [{tx.mode.value}]", style="dim")
        meta.append(f"\n{tx.created_at.strftime('%Y-%m-%d %H:%M:%S')}", style="dim")
        table.add_row(
            Text(tx.tx_id, style="bold"),
            f"[{style}]{escape(tx.status.value)}[/{style}]",
            meta,
            f"{tx.step_count} ({tx.mutation_count}m)",
        )
    console.print(table)


def render_diff(console: Console, diff: TransactionDiff) -> None:
    """Render a dry-run / pre-commit diff of mutations, failed steps, and staged Outbox actions."""
    tx = diff.transaction
    style = _TX_STATUS_STYLE.get(tx.status, "white")
    extra_parts: list[str] = []
    if diff.immediate_irreversible:
        extra_parts.append(f"immediate_irreversible={len(diff.immediate_irreversible)}")
    if diff.failed_steps:
        extra_parts.append(f"failed={len(diff.failed_steps)}")
    extra_suffix = f", {', '.join(extra_parts)}" if extra_parts else ""
    console.print(
        Panel(
            f"[bold]{escape(tx.tx_id)}[/bold]  [{style}]{escape(tx.status.value)}[/{style}]  "
            f"(executed_mutations={len(diff.mutations)}, staged_outbox={len(diff.staged_outbox)}, "
            f"read_only={diff.read_only_count}{extra_suffix})",
            title="txunwind diff (Dry-Run & Commit Preview)",
            border_style="yellow",
        )
    )

    if diff.mutations:
        mut_table = Table(
            title="Executed Mutations (Rollback Plan Ready)", box=box.ROUNDED, expand=True
        )
        mut_table.add_column("#", justify="right", width=3)
        mut_table.add_column("Tool", style="bold", overflow="fold")
        mut_table.add_column("Pre-State → New State", overflow="fold")
        mut_table.add_column("Rollback Action", style="cyan", overflow="fold")
        for step in diff.mutations:
            changed = _changed_keys(step.pre_state, step.output)
            priority = changed + _MUTATION_PRIORITY_KEYS

            state_text = Text()
            if step.pre_state is not None and step.output is not None and changed:
                changes_str = ", ".join(
                    f"{k}: {json.dumps(step.pre_state.get(k), default=str)} → "
                    f"{json.dumps(step.output.get(k), default=str)}"
                    for k in changed
                )
                state_text.append(changes_str, style="bold")
                state_text.append(
                    f"\npre={_compact_json(step.pre_state, 72, priority_keys=priority)}",
                    style="dim",
                )
            elif step.pre_state is not None:
                state_text.append(
                    f"pre={_compact_json(step.pre_state, 72, priority_keys=priority)}\n",
                    style="dim",
                )
                state_text.append(f"out={_compact_json(step.output, 88, priority_keys=priority)}")
            else:
                state_text.append(_compact_json(step.output, 96, priority_keys=priority))

            undo = (
                f"{step.compensation_tool}\n({_compact_json(step.compensation_args, 72)})"
                if step.compensation_tool
                else "—"
            )
            mut_table.add_row(
                str(step.step_index),
                Text(step.tool_name, style="bold"),
                state_text,
                Text(undo, style="cyan"),
            )
        console.print(mut_table)

    if diff.immediate_irreversible:
        imm_table = Table(
            title="Executed Irreversible Actions (Cannot Be Undone)",
            box=box.ROUNDED,
            border_style="bold red",
            expand=True,
        )
        imm_table.add_column("#", justify="right", width=3)
        imm_table.add_column("Tool", style="bold", overflow="fold")
        imm_table.add_column("Arguments", overflow="fold")
        imm_table.add_column("Output", overflow="fold")
        for step in diff.immediate_irreversible:
            imm_table.add_row(
                str(step.step_index),
                Text(step.tool_name, style="bold"),
                Text(_compact_json(step.input_args, 120, priority_keys=_OUTBOX_PRIORITY_KEYS)),
                Text(_compact_json(step.output, 120, priority_keys=_OUTBOX_PRIORITY_KEYS)),
            )
        console.print(imm_table)

    if diff.failed_steps:
        fail_table = Table(
            title="Failed / Interrupted Steps",
            box=box.ROUNDED,
            border_style="red",
            expand=True,
        )
        fail_table.add_column("#", justify="right", width=3)
        fail_table.add_column("Tool", style="bold")
        fail_table.add_column("Status")
        fail_table.add_column("Error")
        for step in diff.failed_steps:
            s_style = _STEP_STATUS_STYLE.get(step.status, "bold red")
            fail_table.add_row(
                str(step.step_index),
                Text(step.tool_name, style="bold"),
                f"[{s_style}]{escape(step.status.value)}[/{s_style}]",
                Text(step.error or "—", style="red"),
            )
        console.print(fail_table)

    if diff.staged_outbox:
        out_table = Table(
            title="Staged Irreversible Actions (Will Fire on Commit)",
            box=box.ROUNDED,
            border_style="yellow",
            expand=True,
        )
        out_table.add_column("Receipt", style="bold yellow", no_wrap=True)
        out_table.add_column("Tool", style="bold")
        out_table.add_column("Payload")
        for item in diff.staged_outbox:
            payload_str = _compact_json(item.args, 180, priority_keys=_OUTBOX_PRIORITY_KEYS)
            out_table.add_row(
                Text(item.receipt_id, style="bold yellow"),
                Text(item.tool_name, style="bold"),
                Text(payload_str),
            )
        console.print(out_table)
    else:
        console.print("[dim]No staged irreversible actions pending in Outbox.[/dim]")


def render_dlq_table(console: Console, items: list[DeadLetterItem]) -> None:
    """Render Dead Letter Queue entries with full copy-pasteable DLQ and TX IDs."""
    if not items:
        console.print("[green]Dead Letter Queue is empty.[/green]")
        return

    table = Table(title="Dead Letter Queue (DLQ)", box=box.ROUNDED, border_style="red", expand=True)
    table.add_column("DLQ / TX ID", no_wrap=True)
    table.add_column("Step", justify="right", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Compensation & Last Error")

    for item in items:
        ids = Text()
        ids.append(item.dlq_id, style="bold red")
        ids.append(f"\n{item.tx_id}", style="dim")

        comp = f"{item.compensation_tool}({_compact_json(item.compensation_args, 72)})"
        detail = Text()
        detail.append(comp, style="cyan")
        detail.append(f"\n{item.last_error[:160]}", style="red")

        table.add_row(
            ids,
            f"#{item.step_index} ({item.attempts}x)",
            Text(item.status.value),
            detail,
        )
    console.print(table)


def render_rollback_result(console: Console, result: RollbackResult) -> None:
    """Render summary of a completed or partial rollback operation."""
    tx = result.transaction
    style = _TX_STATUS_STYLE.get(tx.status, "white")
    is_partial = tx.status == TransactionStatus.PARTIAL_ROLLBACK or bool(result.dlq_items)
    lines = [
        f"[bold]Transaction:[/bold]       {escape(tx.tx_id)}",
        f"[bold]Final Status:[/bold]      [{style}]{escape(tx.status.value)}[/{style}]",
        f"[bold]Outbox Discarded:[/bold]  {len(result.discarded_outbox)} staged action(s) cancelled",
        f"[bold]Steps Compensated:[/bold] {len(result.compensated_steps)} step(s) unwound (LIFO)",
        f"[bold]DLQ Enqueued:[/bold]      {len(result.dlq_items)}",
    ]
    if result.already_dispatched_outbox:
        dispatched_tools = ", ".join(item.tool_name for item in result.already_dispatched_outbox)
        lines.append(
            f"[bold yellow]Already Dispatched:[/bold yellow] "
            f"{len(result.already_dispatched_outbox)} irreversible action(s) already executed "
            f"(cannot be undone: {escape(dispatched_tools)})"
        )
    if is_partial:
        lines.append(
            f"[bold yellow]Next Step:[/bold yellow]         "
            f"Inspect & replay DLQ items via `txunwind dlq --tx {escape(tx.tx_id)}`"
        )
    title = "Partial Rollback (DLQ Action Required)" if is_partial else "Rollback Complete"
    border = "bold red" if is_partial else "cyan"
    console.print(Panel("\n".join(lines), title=title, border_style=border))


def render_commit_result(console: Console, result: CommitResult) -> None:
    """Render summary of a completed commit operation."""
    tx = result.transaction
    style = _TX_STATUS_STYLE.get(tx.status, "bold green")
    lines = [
        f"[bold]Transaction:[/bold]       {escape(tx.tx_id)}",
        f"[bold]Final Status:[/bold]      [{style}]{escape(tx.status.value)}[/{style}]",
        f"[bold]Outbox Dispatched:[/bold] {len(result.dispatched)} action(s) executed",
    ]
    if result.failed:
        lines.append(
            f"[bold red]Outbox Failed:[/bold red]     {len(result.failed)} action(s) failed"
        )
    border = "bold red" if result.failed else "green"
    console.print(Panel("\n".join(lines), title="Commit Complete", border_style=border))


def render_presets_list(console: Console, summaries: list[dict[str, Any]]) -> None:
    """Render a summary table of all built-in starter presets."""
    table = Table(title="Built-In Starter Presets", box=box.ROUNDED, expand=True)
    table.add_column("Preset", style="bold cyan", no_wrap=True)
    table.add_column("Tools", justify="right", no_wrap=True)
    table.add_column("Read-Only", justify="right", style="dim")
    table.add_column("Reversible", justify="right", style="green")
    table.add_column("Compensatable", justify="right", style="blue")
    table.add_column("Irreversible", justify="right", style="bold yellow")

    for entry in summaries:
        tiers = entry["tiers"]
        table.add_row(
            Text(str(entry["name"]), style="bold cyan"),
            str(entry["tool_count"]),
            str(tiers.get("read_only", 0)),
            str(tiers.get("reversible", 0)),
            str(tiers.get("compensatable", 0)),
            str(tiers.get("irreversible", 0)),
        )
    console.print(table)
    console.print(
        "[dim]Inspect a preset: `txunwind presets <name>`  |  "
        "Generate manifest: `txunwind init --preset <name1>,<name2>`[/dim]"
    )


def render_preset_detail(console: Console, name: str, manifest: SagaManifest) -> None:
    """Render all tools declared inside a single built-in preset without truncating tool names."""
    table = Table(title=f"Preset: {escape(name)}", box=box.ROUNDED, expand=True)
    table.add_column("Tool", style="bold", no_wrap=True)
    table.add_column("Tier", no_wrap=True)
    table.add_column("Behavior & Description")

    for tool_name, policy in manifest.tools.items():
        t_style = _TIER_STYLE.get(policy.tier, "white")
        details = Text()
        if policy.description:
            details.append(policy.description)
        meta_parts: list[tuple[str, str]] = []
        if policy.compensate_with:
            meta_parts.append((f"undo={policy.compensate_with}", "cyan"))
        if policy.pre_fetch is not None:
            meta_parts.append((f"pre={policy.pre_fetch.tool}", "dim"))
        if policy.tier == ReversibilityTier.IRREVERSIBLE:
            mode = policy.execution_mode.value if policy.execution_mode else "defer_until_commit"
            meta_parts.append((mode, "yellow"))
        for idx, (label, style) in enumerate(meta_parts):
            if details.plain:
                details.append("\n" if idx == 0 else " · ")
            details.append(label, style=style)
        if not details.plain:
            details.append("—", style="dim")

        table.add_row(
            Text(tool_name, style="bold"),
            f"[{t_style}]{escape(policy.tier.value)}[/{t_style}]",
            details,
        )
    console.print(table)


def render_validation_result(
    console: Console,
    source: str,
    manifest: SagaManifest,
    warnings: list[str],
) -> None:
    """Render manifest validation summary and any non-fatal warnings."""
    tier_counts: dict[str, int] = {}
    for policy in manifest.tools.values():
        key = policy.tier.value
        tier_counts[key] = tier_counts.get(key, 0) + 1

    tier_summary = ", ".join(
        f"{t}={tier_counts.get(t, 0)}"
        for t in ("read_only", "reversible", "compensatable", "irreversible")
    )
    lines = [
        f"[bold]Manifest:[/bold]           {escape(source)}",
        f"[bold]Unclassified Policy:[/bold] {escape(manifest.unclassified_policy.value)}",
        f"[bold]Declared Tools:[/bold]     {len(manifest.tools)} ({tier_summary})",
        f"[bold]Warnings:[/bold]           {len(warnings)}",
    ]
    border = "yellow" if warnings else "green"
    console.print(Panel("\n".join(lines), title="Manifest Valid ✓", border_style=border))

    if warnings:
        for warning in warnings:
            console.print(f"  [yellow]![/yellow] {escape(warning)}")
