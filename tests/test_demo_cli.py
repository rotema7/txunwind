"""End-to-end tests for the zero-API-key demo, CLI ergonomics, renderers, and guards."""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
from typing import TYPE_CHECKING

from rich.console import Console
from typer.testing import CliRunner

from txunwind.cli.app import app
from txunwind.cli.render import (
    _STEP_STATUS_STYLE,
    render_diff,
    render_dlq_table,
    render_rollback_result,
    render_transaction_status,
    render_transactions_list,
)
from txunwind.demo.mock_services import MockWorkspace, get_demo_manifest
from txunwind.demo.runner import run_demo
from txunwind.engine import CallableToolExecutor, SagaEngine
from txunwind.models import (
    DeadLetterItem,
    ExecutionMode,
    ReversibilityTier,
    SagaManifest,
    StepStatus,
    ToolPolicy,
)
from txunwind.store.sqlite import SQLiteWALStore

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

runner = CliRunner()


def test_demo_manifest_classifies_destructive_tools_as_irreversible() -> None:
    manifest = get_demo_manifest()
    for tool_name in ("billing.void_invoice", "billing.refund_payment", "tickets.delete_issue"):
        policy = manifest.tools[tool_name]
        assert policy.tier == ReversibilityTier.IRREVERSIBLE
        assert policy.execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT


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

    # 1. Run dry-run demo via CLI and verify printed commands include --state-file
    res_demo = runner.invoke(
        app,
        ["demo", "--dry-run", "--fast", "--db", str(db_file), "--state-file", str(state_file)],
    )
    assert res_demo.exit_code == 0, res_demo.output
    assert f"--state-file {state_file}" in res_demo.output

    # 2. List transactions via `status --json`
    res_list = runner.invoke(app, ["status", "--db", str(db_file), "--json"])
    assert res_list.exit_code == 0, res_list.output
    txs = json.loads(res_list.output)
    assert len(txs) == 1
    tx_id = txs[0]["tx_id"]
    assert txs[0]["status"] == "awaiting_approval"

    # 3. Inspect diff via short prefix AND --latest
    res_diff_prefix = runner.invoke(app, ["diff", tx_id[:10], "--db", str(db_file), "--json"])
    assert res_diff_prefix.exit_code == 0, res_diff_prefix.output
    diff_data = json.loads(res_diff_prefix.output)
    assert diff_data["transaction"]["tx_id"] == tx_id
    assert len(diff_data["mutations"]) == 3
    assert len(diff_data["staged_outbox"]) == 1
    assert MockWorkspace(state_file=state_file).snapshot()["emails_sent"] == 0

    res_diff_latest = runner.invoke(app, ["diff", "--latest", "--db", str(db_file), "--json"])
    assert res_diff_latest.exit_code == 0, res_diff_latest.output
    assert json.loads(res_diff_latest.output)["transaction"]["tx_id"] == tx_id

    # 4. Commit via CLI --demo --json flushes the staged Outbox email!
    res_commit = runner.invoke(
        app,
        [
            "commit",
            tx_id,
            "--db",
            str(db_file),
            "--demo",
            "--state-file",
            str(state_file),
            "--json",
        ],
    )
    assert res_commit.exit_code == 0, res_commit.output
    commit_data = json.loads(res_commit.output)
    assert commit_data["transaction"]["status"] == "committed"
    assert len(commit_data["dispatched"]) == 1
    assert MockWorkspace(state_file=state_file).snapshot()["emails_sent"] == 1

    # 5. Manual CLI rollback via --latest --json still unwinds reversible/compensatable steps!
    res_rb = runner.invoke(
        app,
        [
            "rollback",
            "--latest",
            "--db",
            str(db_file),
            "--demo",
            "--state-file",
            str(state_file),
            "--json",
        ],
    )
    assert res_rb.exit_code == 0, res_rb.output
    rb_data = json.loads(res_rb.output)
    assert rb_data["transaction"]["status"] == "rolled_back"
    assert len(rb_data["compensated_steps"]) == 3
    snap = MockWorkspace(state_file=state_file).snapshot()
    assert snap["deal_stage"] == "proposal"
    assert snap["active_invoices"] == 0
    assert snap["open_tickets"] == 0

    # 6. Status --events, --status filter, and DLQ commands succeed cleanly
    res_status = runner.invoke(
        app, ["status", tx_id[:12], "--events", "--db", str(db_file), "--json"]
    )
    assert res_status.exit_code == 0, res_status.output
    status_data = json.loads(res_status.output)
    assert len(status_data["events"]) >= 5

    res_filtered = runner.invoke(
        app, ["status", "--status", "rolled_back", "--db", str(db_file), "--json"]
    )
    assert res_filtered.exit_code == 0, res_filtered.output
    assert len(json.loads(res_filtered.output)) == 1

    res_filtered_empty = runner.invoke(
        app, ["status", "--status", "awaiting_approval", "--db", str(db_file), "--json"]
    )
    assert res_filtered_empty.exit_code == 0, res_filtered_empty.output
    assert json.loads(res_filtered_empty.output) == []

    res_dlq = runner.invoke(app, ["dlq", "--db", str(db_file), "--json"])
    assert res_dlq.exit_code == 0, res_dlq.output
    assert json.loads(res_dlq.output) == []


def test_preflight_blocks_noop_commit_rollback_and_dlq_without_mutating_db(tmp_path: Path) -> None:
    db_file = tmp_path / "demo.db"
    state_file = tmp_path / "demo_state.json"

    outcome = run_demo(dry_run=True, fast=True, db_path=db_file, state_file=state_file)
    tx_id = outcome.tx_id

    # Commit without upstream target must fail fast (exit 2) and leave DB untouched
    res_commit = runner.invoke(app, ["commit", tx_id, "--db", str(db_file)])
    assert res_commit.exit_code == 2
    assert "--demo" in res_commit.output

    # Rollback without upstream target must fail fast (exit 2) and leave DB untouched
    res_rb = runner.invoke(app, ["rollback", tx_id, "--db", str(db_file)])
    assert res_rb.exit_code == 2
    assert "--demo" in res_rb.output

    # Mutually exclusive upstream flags fail fast (exit 2)
    res_mutex = runner.invoke(
        app,
        ["commit", tx_id, "--db", str(db_file), "--demo", "--upstream-url", "http://127.0.0.1:9"],
    )
    assert res_mutex.exit_code == 2

    # Transaction & outbox must remain completely untouched
    with SQLiteWALStore(db_file) as store:
        tx = store.get_transaction(tx_id)
        assert tx is not None
        assert tx.status.value == "awaiting_approval"
        assert store.list_dlq_items(tx_id=tx_id) == []
        outbox = store.list_outbox_items(tx_id)
        assert len(outbox) == 1
        assert outbox[0].status.value == "staged"

    # DLQ --retry without upstream target fails fast (exit 2)
    res_dlq = runner.invoke(app, ["dlq", "--retry", "dlq_fake", "--db", str(db_file)])
    assert res_dlq.exit_code == 2


def test_partial_rollback_and_dlq_retry_exit_codes_and_prefix_lookup(tmp_path: Path) -> None:
    db_file = tmp_path / "demo.db"
    state_file = tmp_path / "demo_state.json"
    wrong_state = tmp_path / "empty_state.json"

    outcome = run_demo(dry_run=True, fast=True, db_path=db_file, state_file=state_file)
    tx_id = outcome.tx_id

    # Rollback against an empty state file forces billing.void_invoice to fail into DLQ
    res_partial = runner.invoke(
        app,
        ["rollback", tx_id, "--db", str(db_file), "--demo", "--state-file", str(wrong_state)],
    )
    assert res_partial.exit_code == 1
    assert "Partial Rollback" in res_partial.output

    res_dlq_list = runner.invoke(app, ["dlq", "--tx", tx_id[:10], "--db", str(db_file), "--json"])
    assert res_dlq_list.exit_code == 0, res_dlq_list.output
    dlq_items = json.loads(res_dlq_list.output)
    assert len(dlq_items) == 1
    dlq_id = dlq_items[0]["dlq_id"]

    # Failed DLQ retry exits 1 (not 0)
    res_retry_fail = runner.invoke(
        app,
        [
            "dlq",
            "--retry",
            dlq_id[:10],
            "--db",
            str(db_file),
            "--demo",
            "--state-file",
            str(wrong_state),
        ],
    )
    assert res_retry_fail.exit_code == 1

    # Retrying with the real state file via `latest` resolves the DLQ item and exits 0
    res_retry_ok = runner.invoke(
        app,
        [
            "dlq",
            "--retry",
            "latest",
            "--db",
            str(db_file),
            "--demo",
            "--state-file",
            str(state_file),
        ],
    )
    assert res_retry_ok.exit_code == 0, res_retry_ok.output
    assert "resolved" in res_retry_ok.output


def test_readonly_commands_do_not_create_missing_db_and_respect_envvar(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    missing_db = tmp_path / "nonexistent" / "txunwind.db"

    res_status = runner.invoke(app, ["status", "--db", str(missing_db)])
    assert res_status.exit_code == 0
    assert not missing_db.exists()
    assert not missing_db.parent.exists()

    res_dlq = runner.invoke(app, ["dlq", "--db", str(missing_db), "--json"])
    assert res_dlq.exit_code == 0
    assert json.loads(res_dlq.output) == []
    assert not missing_db.exists()

    # After `demo --dry-run` (writes .txunwind/demo.db), `status` hints demo.db and doesn't create txunwind.db
    res_demo = runner.invoke(app, ["demo", "--dry-run", "--fast"])
    assert res_demo.exit_code == 0, res_demo.output
    assert (tmp_path / ".txunwind" / "demo.db").is_file()
    assert not (tmp_path / ".txunwind" / "txunwind.db").exists()

    res_hint = runner.invoke(app, ["status"])
    assert res_hint.exit_code == 0
    assert ".txunwind/demo.db" in res_hint.output
    assert not (tmp_path / ".txunwind" / "txunwind.db").exists()

    # `--demo` on commit automatically defaults --db to .txunwind/demo.db
    res_commit_demo = runner.invoke(app, ["commit", "--latest", "--demo"])
    assert res_commit_demo.exit_code == 0, res_commit_demo.output
    assert not (tmp_path / ".txunwind" / "txunwind.db").exists()

    # TXUNWIND_DB envvar works across read commands
    monkeypatch.setenv("TXUNWIND_DB", str(tmp_path / ".txunwind" / "demo.db"))
    res_env = runner.invoke(app, ["status", "--json"])
    assert res_env.exit_code == 0, res_env.output
    assert len(json.loads(res_env.output)) == 1


def test_ambiguous_prefix_and_missing_config_and_proxy_flag_validation(tmp_path: Path) -> None:
    db_file = tmp_path / "ambig.db"
    with SQLiteWALStore(db_file) as store:
        eng = SagaEngine(store, SagaManifest(), CallableToolExecutor())
        eng.begin(label="first")
        eng.begin(label="second")

    res_ambig = runner.invoke(app, ["status", "tx_", "--db", str(db_file)])
    assert res_ambig.exit_code == 1
    assert "Ambiguous" in res_ambig.output

    # Missing --config prints clean error without Python traceback
    for args in (
        ["commit", "--latest", "--config", str(tmp_path / "nope.yaml"), "--db", str(db_file)],
        ["rollback", "--latest", "--config", str(tmp_path / "nope.yaml"), "--db", str(db_file)],
        ["proxy", "--config", str(tmp_path / "nope.yaml"), "--", "python", "-c", "pass"],
    ):
        res = runner.invoke(app, args)
        assert res.exit_code == 1
        assert "Traceback" not in res.output
        assert "Manifest error:" in res.output

    # Misspelled option before `--` is rejected cleanly by proxy (not exec'd as subprocess)
    res_typo = runner.invoke(app, ["proxy", "--transprot", "http"])
    assert res_typo.exit_code == 2
    assert "No such option" in res_typo.output

    # --demo + --config mutually exclusive on proxy
    res_proxy_mutex = runner.invoke(
        app, ["proxy", "--demo", "--config", str(tmp_path / "a.yaml"), "--", "python"]
    )
    assert res_proxy_mutex.exit_code == 2


def test_renderers_escape_rich_markup_and_preserve_80col_readability(tmp_path: Path) -> None:
    db_file = tmp_path / "markup.db"
    manifest = SagaManifest(
        tools={
            "svc.ok": ToolPolicy(
                tier=ReversibilityTier.REVERSIBLE,
                compensate_with="svc.undo",
                arg_mapping={"id": "$.input.id"},
            ),
            "svc.fail": ToolPolicy(
                tier=ReversibilityTier.REVERSIBLE,
                compensate_with="svc.undo",
                arg_mapping={"id": "$.input.id"},
            ),
            "svc.email": ToolPolicy(tier=ReversibilityTier.IRREVERSIBLE),
        }
    )

    def ok(id: str, note: str) -> dict[str, str]:
        del id, note
        return {"stage": "closed_won", "msg": "[bold red]INJECTED[/bold red] and [/red]"}

    def fail(id: str) -> dict[str, str]:
        del id
        raise RuntimeError("HTTP [500] Error [/red] unexpected")

    async def _seed() -> str:
        with SQLiteWALStore(db_file) as store:
            eng = SagaEngine(
                store, manifest, CallableToolExecutor({"svc.ok": ok, "svc.fail": fail})
            )
            tx = eng.begin(label="[bold]bad[/red]label")
            await eng.call_tool(tx.tx_id, "svc.ok", {"id": "1", "note": "[URGENT] [/cyan]"})
            with contextlib.suppress(Exception):
                await eng.call_tool(tx.tx_id, "svc.fail", {"id": "2"})
            await eng.call_tool(
                tx.tx_id,
                "svc.email",
                {
                    "body": "Long body text that alphabetically sorts before recipient",
                    "to": "cfo@acme.example",
                    "subject": "[URGENT] [/yellow] Invoice",
                },
            )
            return tx.tx_id

    tx_id = asyncio.run(_seed())

    buf = io.StringIO()
    narrow = Console(file=buf, width=80, force_terminal=False)
    with SQLiteWALStore(db_file) as store:
        eng = SagaEngine(store, manifest, CallableToolExecutor())
        tx = store.get_transaction(tx_id)
        assert tx is not None
        txs = store.list_transactions()
        steps = store.list_steps(tx_id)
        outbox = store.list_outbox_items(tx_id)
        tx_diff = eng.diff(tx_id)

        render_transactions_list(narrow, txs)
        render_transaction_status(narrow, tx, steps, outbox, [], events=store.list_events(tx_id))
        render_diff(narrow, tx_diff)

    rendered = buf.getvalue()
    assert tx_id in rendered
    assert "cfo@acme.example" in rendered
    assert "Failed / Interrupted Steps" in rendered
    assert "[/yellow]" in rendered
    assert "[/red]" in rendered

    # Also verify demo dry-run diff + non-empty DLQ table at 80 cols show full IDs & values
    demo_db = tmp_path / "demo80.db"
    demo_state = tmp_path / "demo80_state.json"
    outcome = run_demo(dry_run=True, fast=True, db_path=demo_db, state_file=demo_state)
    buf2 = io.StringIO()
    narrow2 = Console(file=buf2, width=80, force_terminal=False)
    sample_dlq = DeadLetterItem(
        tx_id=outcome.tx_id,
        step_id="stp_0123456789abcdef012345",
        step_index=2,
        original_tool="billing.create_invoice",
        compensation_tool="billing.void_invoice",
        compensation_args={"invoice_id": "inv_0001"},
        attempts=3,
        last_error="HTTP [404] [/red] Invoice 'inv_0001' not found",
    )
    with SQLiteWALStore(demo_db) as store:
        eng = SagaEngine(store, get_demo_manifest(), CallableToolExecutor())
        render_diff(narrow2, eng.diff(outcome.tx_id))
        render_dlq_table(narrow2, [sample_dlq])
    diff_out = buf2.getvalue()
    assert "proposal" in diff_out
    assert "closed_won" in diff_out
    assert "cfo@acme.example" in diff_out
    assert sample_dlq.dlq_id in diff_out
    assert outcome.tx_id in diff_out
    assert "[/red]" in diff_out


def test_renderers_surface_immediate_irreversible_dispatched_outbox_and_discarded_style(
    tmp_path: Path,
) -> None:
    assert _STEP_STATUS_STYLE[StepStatus.DISCARDED] == "dim cyan"

    # 1. render_diff surfaces immediate_irreversible steps in header & warning table
    db_file = tmp_path / "imm.db"
    manifest = SagaManifest(
        tools={
            "email.send_now": ToolPolicy(
                tier=ReversibilityTier.IRREVERSIBLE,
                execution_mode=ExecutionMode.IMMEDIATE,
            ),
        }
    )

    async def _run_immediate() -> str:
        with SQLiteWALStore(db_file) as store:
            eng = SagaEngine(
                store,
                manifest,
                CallableToolExecutor(
                    {"email.send_now": lambda to, subject: {"message_id": "m1", "to": to}}
                ),
            )
            tx = eng.begin(label="immediate-test")
            await eng.call_tool(
                tx.tx_id,
                "email.send_now",
                {"to": "ceo@acme.example", "subject": "[ALERT] [/red] sent"},
            )
            return tx.tx_id

    imm_tx_id = asyncio.run(_run_immediate())
    buf_imm = io.StringIO()
    con_imm = Console(file=buf_imm, width=100, force_terminal=False)
    with SQLiteWALStore(db_file) as store:
        eng = SagaEngine(store, manifest, CallableToolExecutor())
        render_diff(con_imm, eng.diff(imm_tx_id))
    imm_rendered = buf_imm.getvalue()
    assert "immediate_irreversible=1" in imm_rendered
    assert "Executed Irreversible Actions (Cannot Be Undone)" in imm_rendered
    assert "email.send_now" in imm_rendered
    assert "ceo@acme.example" in imm_rendered
    assert "[/red]" in imm_rendered

    # 2. render_rollback_result warns when rolling back a committed tx with dispatched Outbox
    demo_db = tmp_path / "post_commit_rb.db"
    demo_state = tmp_path / "post_commit_rb_state.json"
    outcome = run_demo(dry_run=True, fast=True, db_path=demo_db, state_file=demo_state)

    async def _commit_then_rollback() -> str:
        workspace = MockWorkspace(state_file=demo_state)
        with SQLiteWALStore(demo_db) as store:
            eng = SagaEngine(store, get_demo_manifest(), workspace.build_executor())
            await eng.commit(outcome.tx_id)
            rb_res = await eng.rollback(outcome.tx_id, reason="post-commit unwind")
            buf_rb = io.StringIO()
            con_rb = Console(file=buf_rb, width=100, force_terminal=False)
            render_rollback_result(con_rb, rb_res)
            return buf_rb.getvalue()

    rb_rendered = asyncio.run(_commit_then_rollback())
    assert "Already Dispatched:" in rb_rendered
    assert "1 irreversible action(s) already executed" in rb_rendered
    assert "email.send_email" in rb_rendered
