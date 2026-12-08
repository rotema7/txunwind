"""Interactive zero-API-key `txunwind demo` workflow runner."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from rich import box
from rich.console import Console
from rich.markup import escape
from rich.panel import Panel
from rich.table import Table

from txunwind.cli.render import render_diff
from txunwind.demo.mock_services import MockWorkspace, get_demo_manifest
from txunwind.engine import SagaEngine
from txunwind.errors import ToolExecutionError
from txunwind.models import RollbackResult, TransactionMode
from txunwind.store.sqlite import SQLiteWALStore


@dataclass(slots=True)
class DemoOutcome:
    """Structured outcome returned by run_demo for testing and inspection."""

    tx_id: str
    status: str
    before_state: dict[str, Any]
    peak_state: dict[str, Any]
    after_state: dict[str, Any]
    rollback_result: RollbackResult | None
    db_path: str
    state_file: str


async def _pause(fast: bool, seconds: float = 0.25) -> None:
    if not fast:
        await asyncio.sleep(seconds)


async def run_demo_async(
    *,
    dry_run: bool = False,
    fast: bool = False,
    db_path: str | Path = ".txunwind/demo.db",
    state_file: str | Path = ".txunwind/demo_state.json",
    console: Console | None = None,
) -> DemoOutcome:
    """Run the zero-API-key multi-service Saga demo in the terminal."""
    out = console or Console()
    workspace = MockWorkspace(state_file=state_file)
    workspace.reset()
    before_state = workspace.snapshot()

    manifest = get_demo_manifest()
    executor = workspace.build_executor()

    mode_label = "DRY-RUN STAGING" if dry_run else "AUTOMATIC LIFO ROLLBACK"
    out.print(
        Panel(
            "[bold]Zero-API-Key Agentic Saga Demo[/bold]\n"
            "Simulated services: [cyan]CRM[/cyan] · [blue]Billing[/blue] · "
            "[green]Tickets[/green] · [yellow]Email (Irreversible Outbox)[/yellow]\n"
            f"Scenario: [bold magenta]{mode_label}[/bold magenta]",
            title="txunwind demo",
            border_style="bright_cyan",
        )
    )

    with SQLiteWALStore(db_path) as store:
        engine = SagaEngine(store=store, manifest=manifest, executor=executor)
        tx = engine.begin(
            mode=TransactionMode.DRY_RUN if dry_run else TransactionMode.NORMAL,
            label="acme-enterprise-close",
        )
        out.print(f"\n[bold cyan]▶ Transaction started:[/bold cyan] [bold]{tx.tx_id}[/bold]\n")

        # Step 1: Reversible UPDATE with pre_fetch
        await _pause(fast)
        r1 = await engine.call_tool(
            tx.tx_id,
            "crm.update_deal",
            {"deal_id": "deal_acme_42", "stage": "closed_won"},
        )
        prev_stage = r1.step.pre_state.get("stage") if isinstance(r1.step.pre_state, dict) else None
        out.print(
            "  [bold green]✓ Step 1[/bold green] [bold]crm.update_deal[/bold] "
            "[green](reversible + pre_fetch)[/green]\n"
            f"           deal_acme_42: stage=[dim]{escape(repr(prev_stage))}[/dim] → "
            "[bold]'closed_won'[/bold] (pre_state captured)"
        )

        # Step 2: Compensatable invoice creation
        await _pause(fast)
        r2 = await engine.call_tool(
            tx.tx_id,
            "billing.create_invoice",
            {"deal_id": "deal_acme_42", "amount_usd": 24000},
        )
        invoice_id = str(r2.output["invoice_id"])
        out.print(
            "  [bold green]✓ Step 2[/bold green] [bold]billing.create_invoice[/bold] "
            "[blue](compensatable)[/blue]\n"
            f"           created invoice_id=[bold]{invoice_id}[/bold] ($24,000)"
        )

        # Step 3: Reversible ticket creation
        await _pause(fast)
        r3 = await engine.call_tool(
            tx.tx_id,
            "tickets.create_issue",
            {"project": "ONBOARD", "title": "Provision Acme Corp Enterprise Workspace"},
        )
        issue_id = str(r3.output["id"])
        out.print(
            "  [bold green]✓ Step 3[/bold green] [bold]tickets.create_issue[/bold] "
            "[green](reversible)[/green]\n"
            f"           created ticket=[bold]{issue_id}[/bold]"
        )

        # Step 4: Irreversible email -> staged in Outbox!
        await _pause(fast)
        r4 = await engine.call_tool(
            tx.tx_id,
            "email.send_email",
            {
                "to": "cfo@acme.example",
                "subject": f"Welcome to Acme Enterprise (Invoice {invoice_id})",
                "body": "Your workspace is provisioned and invoice is attached.",
            },
        )
        out.print(
            "  [bold yellow]⏸ Step 4[/bold yellow] [bold]email.send_email[/bold] "
            "[bold yellow](irreversible → DEFERRED TO OUTBOX)[/bold yellow]\n"
            f"           synthetic receipt=[yellow]{r4.receipt_id}[/yellow] "
            f"(actual emails sent so far: [bold green]{len(workspace.sent_emails)}[/bold green])"
        )

        peak_state = workspace.snapshot()

        if dry_run:
            engine.pause_for_approval(tx.tx_id)
            out.print()
            render_diff(out, engine.diff(tx.tx_id))
            demo_db_flag = f" --db {db_path}" if Path(db_path) != Path(".txunwind/demo.db") else ""
            state_flag = (
                f" --state-file {state_file}"
                if Path(state_file) != Path(".txunwind/demo_state.json")
                else ""
            )
            out.print("\n[bold yellow]Paused for human approval.[/bold yellow]")
            out.print(
                f"  Inspect:  [cyan]txunwind diff {tx.tx_id} --db {escape(str(db_path))}[/cyan]",
                soft_wrap=True,
            )
            out.print(
                f"  Commit:   [green]txunwind commit {tx.tx_id} --demo"
                f"{escape(demo_db_flag)}{escape(state_flag)}[/green]",
                soft_wrap=True,
            )
            out.print(
                f"  Rollback: [magenta]txunwind rollback {tx.tx_id} --demo"
                f"{escape(demo_db_flag)}{escape(state_flag)}[/magenta]\n",
                soft_wrap=True,
            )
            return DemoOutcome(
                tx_id=tx.tx_id,
                status=engine.get_transaction(tx.tx_id).status.value,
                before_state=before_state,
                peak_state=peak_state,
                after_state=workspace.snapshot(),
                rollback_result=None,
                db_path=str(db_path),
                state_file=str(state_file),
            )

        # Step 5: Agent hallucinates an invalid payment account ID -> failure!
        await _pause(fast, 0.35)
        try:
            await engine.call_tool(
                tx.tx_id,
                "billing.capture_payment",
                {"invoice_id": invoice_id, "account_id": "acct_INVALID_999"},
            )
        except ToolExecutionError as exc:
            out.print(
                "\n  [bold red]✗ Step 5[/bold red] [bold]billing.capture_payment[/bold] "
                "[bold red]FAILED (Agent hallucinated account_id)[/bold red]\n"
                f"           [red]{escape(str(exc))}[/red]"
            )

        # Trigger automatic Outbox discard + LIFO rollback
        await _pause(fast, 0.35)
        out.print(
            "\n[bold magenta]⏪ Triggering automatic Outbox discard & LIFO rollback...[/bold magenta]\n"
        )
        rollback_res = await engine.rollback(
            tx.tx_id, reason="Step 5 failed: invalid payment account_id"
        )

        for item in rollback_res.discarded_outbox:
            out.print(
                f"  [yellow]🗑 Discarded Outbox[/yellow]  [bold]{escape(item.tool_name)}[/bold] "
                f"({escape(item.receipt_id)}) — [green]customer email was NEVER sent[/green]"
            )
        for step in rollback_res.compensated_steps:
            out.print(
                f"  [cyan]↩ Unwound Step {step.step_index}[/cyan]   "
                f"[bold]{escape(step.compensation_tool or '')}[/bold]({escape(repr(step.compensation_args))})"
            )

        after_state = workspace.snapshot()

        # Before / Peak / After verification table
        summary = Table(
            title="External State Verification (Before → Mid-Flight → After Unwind)",
            box=box.ROUNDED,
            expand=True,
        )
        summary.add_column("Service Metric", style="bold")
        summary.add_column("Before Tx", justify="center")
        summary.add_column("Peak (Step 4)", justify="center", style="yellow")
        summary.add_column("After Unwind", justify="center", style="bold green")

        rows = [
            ("CRM deal_acme_42 stage", "deal_stage"),
            ("Billing active invoices", "active_invoices"),
            ("Billing voided invoices", "void_invoices"),
            ("Onboarding open tickets", "open_tickets"),
            ("External emails sent", "emails_sent"),
        ]
        for label, key in rows:
            summary.add_row(
                label,
                str(before_state[key]),
                str(peak_state[key]),
                str(after_state[key]),
            )

        out.print()
        out.print(summary)
        out.print(
            f"\n[bold green]✓ Transaction {tx.tx_id} cleanly rolled back.[/bold green] "
            "Zero external damage."
        )
        out.print(
            f"  Inspect WAL: [cyan]txunwind status {tx.tx_id} --db {escape(str(db_path))}[/cyan]",
            soft_wrap=True,
        )
        out.print(
            "  Try dry-run: [cyan]txunwind demo --dry-run[/cyan]\n",
            soft_wrap=True,
        )

        return DemoOutcome(
            tx_id=tx.tx_id,
            status=rollback_res.transaction.status.value,
            before_state=before_state,
            peak_state=peak_state,
            after_state=after_state,
            rollback_result=rollback_res,
            db_path=str(db_path),
            state_file=str(state_file),
        )


def run_demo(
    *,
    dry_run: bool = False,
    fast: bool = False,
    db_path: str | Path = ".txunwind/demo.db",
    state_file: str | Path = ".txunwind/demo_state.json",
    console: Console | None = None,
) -> DemoOutcome:
    """Synchronous wrapper around run_demo_async."""
    return asyncio.run(
        run_demo_async(
            dry_run=dry_run,
            fast=fast,
            db_path=db_path,
            state_file=state_file,
            console=console,
        )
    )
