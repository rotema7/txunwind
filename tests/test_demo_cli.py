"""End-to-end tests for the zero-API-key demo and CLI commands."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from typer.testing import CliRunner

from txunwind.cli.app import app
from txunwind.demo.mock_services import MockWorkspace
from txunwind.demo.runner import run_demo

if TYPE_CHECKING:
    from pathlib import Path

runner = CliRunner()


def test_demo_automatic_rollback_restores_clean_state(tmp_path: Path) -> None:
    db_file = tmp_path / "demo.db"
    state_file = tmp_path / "demo_state.json"

    outcome = run_demo(dry_run=False, fast=True, db_path=db_file, state_file=state_file)
    assert outcome.status == "rolled_back"
    assert outcome.before_state["deal_stage"] == "proposal"
    assert outcome.peak_state["deal_stage"] == "closed_won"
    assert outcome.peak_state["active_invoices"] == 1
    assert outcome.peak_state["open_tickets"] == 1
    assert outcome.peak_state["emails_sent"] == 0  # deferred in Outbox!

    # After automatic LIFO unwind:
    assert outcome.after_state["deal_stage"] == "proposal"
    assert outcome.after_state["active_invoices"] == 0
    assert outcome.after_state["void_invoices"] == 1
    assert outcome.after_state["open_tickets"] == 0
    assert outcome.after_state["emails_sent"] == 0  # NEVER sent!


def test_cli_demo_dry_run_then_diff_and_commit_and_rollback(tmp_path: Path) -> None:
    db_file = tmp_path / "demo.db"
    state_file = tmp_path / "demo_state.json"

    # 1. Run dry-run demo via CLI
    res_demo = runner.invoke(
        app,
        ["demo", "--dry-run", "--fast", "--db", str(db_file), "--state-file", str(state_file)],
    )
    assert res_demo.exit_code == 0, res_demo.output

    # 2. List transactions via `status --json`
    res_list = runner.invoke(app, ["status", "--db", str(db_file), "--json"])
    assert res_list.exit_code == 0, res_list.output
    txs = json.loads(res_list.output)
    assert len(txs) == 1
    tx_id = txs[0]["tx_id"]
    assert txs[0]["status"] == "awaiting_approval"

    # 3. Inspect diff via CLI
    res_diff = runner.invoke(app, ["diff", tx_id, "--db", str(db_file), "--json"])
    assert res_diff.exit_code == 0, res_diff.output
    diff_data = json.loads(res_diff.output)
    assert len(diff_data["mutations"]) == 3
    assert len(diff_data["staged_outbox"]) == 1
    assert MockWorkspace(state_file=state_file).snapshot()["emails_sent"] == 0

    # 4. Commit via CLI --demo flushes the staged Outbox email!
    res_commit = runner.invoke(
        app,
        ["commit", tx_id, "--db", str(db_file), "--demo", "--state-file", str(state_file)],
    )
    assert res_commit.exit_code == 0, res_commit.output
    assert MockWorkspace(state_file=state_file).snapshot()["emails_sent"] == 1

    # 5. Manual CLI rollback of the committed transaction still unwinds reversible/compensatable steps!
    res_rb = runner.invoke(
        app,
        ["rollback", tx_id, "--db", str(db_file), "--demo", "--state-file", str(state_file)],
    )
    assert res_rb.exit_code == 0, res_rb.output
    snap = MockWorkspace(state_file=state_file).snapshot()
    assert snap["deal_stage"] == "proposal"
    assert snap["active_invoices"] == 0
    assert snap["open_tickets"] == 0

    # 6. Status & DLQ commands succeed cleanly
    res_status = runner.invoke(app, ["status", tx_id, "--db", str(db_file)])
    assert res_status.exit_code == 0, res_status.output
    res_dlq = runner.invoke(app, ["dlq", "--db", str(db_file), "--json"])
    assert res_dlq.exit_code == 0, res_dlq.output
    assert json.loads(res_dlq.output) == []
