"""Unit tests for LIFO rollback, pre-state restoration, retry backoff, and DLQ recovery."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

import txunwind
from txunwind.engine import CallableToolExecutor, SagaEngine
from txunwind.errors import (
    DLQItemNotFoundError,
    PreFetchError,
    ToolExecutionError,
    TransactionStateError,
)
from txunwind.manifest import load_manifest_from_yaml
from txunwind.models import (
    DeadLetterItem,
    DLQStatus,
    OutboxStatus,
    StepStatus,
    TransactionStatus,
)
from txunwind.store.sqlite import SQLiteWALStore

MANIFEST_YAML = """
version: "1"
retry:
  max_attempts: 3
  base_delay_seconds: 0.1
  max_delay_seconds: 1.0
  jitter: false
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
  billing.create_invoice:
    tier: compensatable
    compensate_with: billing.void_invoice
    arg_mapping:
      invoice_id: "$.output.invoice_id"
  linear.create_issue:
    tier: reversible
    compensate_with: linear.delete_issue
    arg_mapping:
      issue_id: "$.output.id"
  gmail.send_email:
    tier: irreversible
    execution_mode: defer_until_commit
  crm.finalize_contract:
    tier: reversible
    compensate_with: crm.cancel_contract
    arg_mapping:
      contract_id: "$.output.id"
"""


@pytest.mark.asyncio
async def test_lifo_rollback_discards_outbox_and_restores_exact_pre_state() -> None:
    deals = {"deal_1": {"deal_id": "deal_1", "stage": "negotiation"}}
    invoices: dict[str, str] = {}
    issues: dict[str, str] = {}
    emails_sent: list[dict[str, Any]] = []
    undo_order: list[str] = []

    def get_deal(deal_id: str) -> dict[str, Any]:
        return dict(deals[deal_id])

    def update_deal(deal_id: str, stage: str) -> dict[str, Any]:
        if stage == "negotiation":
            undo_order.append(f"crm.update_deal({stage})")
        deals[deal_id]["stage"] = stage
        return dict(deals[deal_id])

    def create_invoice(deal_id: str, amount: int) -> dict[str, Any]:
        invoices["inv_1"] = "open"
        return {"invoice_id": "inv_1", "deal_id": deal_id, "amount": amount}

    def void_invoice(invoice_id: str) -> dict[str, Any]:
        undo_order.append(f"billing.void_invoice({invoice_id})")
        invoices[invoice_id] = "void"
        return {"invoice_id": invoice_id, "status": "void"}

    def create_issue(title: str) -> dict[str, Any]:
        issues["LIN-7"] = title
        return {"id": "LIN-7", "title": title}

    def delete_issue(issue_id: str) -> dict[str, Any]:
        undo_order.append(f"linear.delete_issue({issue_id})")
        issues.pop(issue_id, None)
        return {"deleted": issue_id}

    def send_email(to: str, subject: str) -> dict[str, Any]:
        emails_sent.append({"to": to, "subject": subject})
        return {"sent": True}

    def finalize_contract(deal_id: str) -> dict[str, Any]:
        raise RuntimeError(f"Upstream 500: contract service unavailable for {deal_id}")

    executor = CallableToolExecutor(
        {
            "crm.get_deal": get_deal,
            "crm.update_deal": update_deal,
            "billing.create_invoice": create_invoice,
            "billing.void_invoice": void_invoice,
            "linear.create_issue": create_issue,
            "linear.delete_issue": delete_issue,
            "gmail.send_email": send_email,
            "crm.finalize_contract": finalize_contract,
        }
    )

    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(MANIFEST_YAML), executor)
        tx = engine.begin(label="enterprise-close")

        await engine.call_tool(tx.tx_id, "crm.get_deal", {"deal_id": "deal_1"})
        await engine.call_tool(tx.tx_id, "crm.update_deal", {"deal_id": "deal_1", "stage": "won"})
        await engine.call_tool(
            tx.tx_id, "billing.create_invoice", {"deal_id": "deal_1", "amount": 12000}
        )
        await engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "Provision tenant"})
        await engine.call_tool(
            tx.tx_id, "gmail.send_email", {"to": "buyer@acme.test", "subject": "Welcome!"}
        )

        # Step 5 fails!
        with pytest.raises(ToolExecutionError):
            await engine.call_tool(tx.tx_id, "crm.finalize_contract", {"deal_id": "deal_1"})

        result = await engine.rollback(tx.tx_id, reason="step 5 failed")
        assert result.transaction.status == TransactionStatus.ROLLED_BACK
        assert len(result.discarded_outbox) == 1
        assert result.discarded_outbox[0].status == OutboxStatus.DISCARDED
        assert emails_sent == []  # Irreversible email was NEVER sent!
        assert undo_order == [
            "linear.delete_issue(LIN-7)",
            "billing.void_invoice(inv_1)",
            "crm.update_deal(negotiation)",
        ]
        assert deals["deal_1"]["stage"] == "negotiation"
        assert invoices["inv_1"] == "void"
        assert issues == {}


@pytest.mark.asyncio
async def test_compensation_retry_backoff_dlq_and_continued_lifo_rollback() -> None:
    sleeps: list[float] = []
    alerts: list[DeadLetterItem] = []
    void_attempts = 0
    delete_attempts = 0
    crm_restored = False
    allow_delete_to_succeed = False

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    def void_invoice(invoice_id: str) -> dict[str, Any]:
        nonlocal void_attempts
        void_attempts += 1
        if void_attempts == 1:
            raise RuntimeError("Transient 503")
        return {"invoice_id": invoice_id, "status": "void"}

    def delete_issue(issue_id: str) -> dict[str, Any]:
        nonlocal delete_attempts
        delete_attempts += 1
        if not allow_delete_to_succeed:
            raise RuntimeError("Permanent 500 with Bearer secret_token_xyz")
        return {"deleted": issue_id}

    def update_deal(deal_id: str, stage: str) -> dict[str, Any]:
        nonlocal crm_restored
        if stage == "lead":
            crm_restored = True
        return {"deal_id": deal_id, "stage": stage}

    executor = CallableToolExecutor(
        {
            "crm.get_deal": lambda deal_id: {"deal_id": deal_id, "stage": "lead"},
            "crm.update_deal": update_deal,
            "billing.create_invoice": lambda amount: {"invoice_id": "inv_42"},
            "billing.void_invoice": void_invoice,
            "linear.create_issue": lambda title: {"id": "LIN-99"},
            "linear.delete_issue": delete_issue,
        }
    )

    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(
            store,
            load_manifest_from_yaml(MANIFEST_YAML),
            executor,
            alert_handler=alerts.append,
            sleep_fn=fake_sleep,
        )
        tx = engine.begin()
        await engine.call_tool(tx.tx_id, "crm.update_deal", {"deal_id": "d_9", "stage": "won"})
        await engine.call_tool(tx.tx_id, "billing.create_invoice", {"amount": 250})
        await engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "Task"})

        res = await engine.rollback(tx.tx_id)
        # Step 3 (linear.delete_issue) fails 3x -> DLQ; Steps 2 & 1 STILL roll back!
        assert res.transaction.status == TransactionStatus.PARTIAL_ROLLBACK
        assert delete_attempts == 3
        assert void_attempts == 2
        assert crm_restored is True
        assert len(res.compensated_steps) == 2
        assert len(res.dlq_items) == 1
        assert len(alerts) == 1
        # Verify exponential backoff delays (0.1, 0.2 for step 3; 0.1 for step 2)
        assert sleeps == [0.1, 0.2, 0.1]
        # Verify secret in error message was redacted before DLQ storage
        dlq = res.dlq_items[0]
        assert "secret_token_xyz" not in dlq.last_error
        assert "[REDACTED]" in dlq.last_error

        # Now upstream Linear recovers -> manual DLQ retry resolves tx to ROLLED_BACK
        allow_delete_to_succeed = True
        resolved = await engine.rollback_engine.retry_dlq_item(dlq.dlq_id)
        assert resolved.status == DLQStatus.RESOLVED
        assert engine.get_transaction(tx.tx_id).status == TransactionStatus.ROLLED_BACK


@pytest.mark.asyncio
async def test_prefetch_failure_aborts_before_mutating() -> None:
    mutated = False

    def fail_get(deal_id: str) -> dict[str, Any]:
        raise RuntimeError(f"CRM unavailable for {deal_id}")

    def update_deal(deal_id: str, stage: str) -> dict[str, Any]:
        nonlocal mutated
        mutated = True
        return {"deal_id": deal_id, "stage": stage}

    executor = CallableToolExecutor({"crm.get_deal": fail_get, "crm.update_deal": update_deal})
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(MANIFEST_YAML), executor)
        tx = engine.begin()
        with pytest.raises(PreFetchError):
            await engine.call_tool(tx.tx_id, "crm.update_deal", {"deal_id": "d_1", "stage": "won"})
        assert mutated is False
        steps = store.list_steps(tx.tx_id)
        assert steps[0].status == StepStatus.FAILED


@pytest.mark.asyncio
async def test_partial_rollback_rerun_dlq_guards_and_ignore_resolve() -> None:
    fail_delete = True
    delete_calls = 0

    def delete_issue(issue_id: str) -> dict[str, Any]:
        nonlocal delete_calls
        delete_calls += 1
        if fail_delete:
            raise RuntimeError("upstream 500")
        return {"deleted": issue_id}

    executor = CallableToolExecutor(
        {
            "linear.create_issue": lambda title: {"id": "LIN-1", "title": title},
            "linear.delete_issue": delete_issue,
        }
    )
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(MANIFEST_YAML), executor)
        tx = engine.begin()
        await engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "t"})

        rb1 = await engine.rollback(tx.tx_id)
        assert rb1.transaction.status == TransactionStatus.PARTIAL_ROLLBACK
        dlq_id = rb1.dlq_items[0].dlq_id

        # Re-running rollback on PARTIAL_ROLLBACK must NEVER falsely mark ROLLED_BACK
        rb2 = await engine.rollback(tx.tx_id)
        assert rb2.transaction.status == TransactionStatus.PARTIAL_ROLLBACK
        assert len(store.list_dlq_items(tx_id=tx.tx_id, status=DLQStatus.OPEN)) == 1

        # Missing DLQ item raises DLQItemNotFoundError (not bare KeyError)
        with pytest.raises(DLQItemNotFoundError):
            await engine.retry_dlq_item("dlq_does_not_exist")

        # Resolve via retry -> emits tx.rolled_back and upgrades tx
        fail_delete = False
        resolved = await engine.retry_dlq_item(dlq_id)
        assert resolved.status == DLQStatus.RESOLVED
        assert engine.get_transaction(tx.tx_id).status == TransactionStatus.ROLLED_BACK
        event_types = [e.event_type for e in store.list_events(tx.tx_id)]
        assert "tx.rolled_back" in event_types

        # Re-retrying ALREADY RESOLVED DLQ item is rejected without re-executing upstream!
        calls_before = delete_calls
        with pytest.raises(TransactionStateError, match="open"):
            await engine.retry_dlq_item(dlq_id)
        assert delete_calls == calls_before

        # Test ignore_dlq_item and resolve_dlq_item on fresh partial rollbacks
        fail_delete = True
        tx_ign = engine.begin()
        await engine.call_tool(tx_ign.tx_id, "linear.create_issue", {"title": "ign"})
        rb_ign = await engine.rollback(tx_ign.tx_id)
        ign_item = engine.ignore_dlq_item(rb_ign.dlq_items[0].dlq_id, reason="accepted")
        assert ign_item.status == DLQStatus.IGNORED
        assert engine.get_transaction(tx_ign.tx_id).status == TransactionStatus.ROLLED_BACK

        tx_res = engine.begin()
        await engine.call_tool(tx_res.tx_id, "linear.create_issue", {"title": "res"})
        rb_res = await engine.rollback(tx_res.tx_id)
        res_item = engine.resolve_dlq_item(rb_res.dlq_items[0].dlq_id, note="fixed in dashboard")
        assert res_item.status == DLQStatus.RESOLVED
        assert engine.get_transaction(tx_res.tx_id).status == TransactionStatus.ROLLED_BACK


@pytest.mark.asyncio
async def test_alert_handler_exception_does_not_abort_remaining_lifo_rollback() -> None:
    voided: list[str] = []

    def broken_alert(_item: DeadLetterItem) -> None:
        raise ConnectionError("Slack webhook 503")

    def void_invoice(invoice_id: str) -> dict[str, Any]:
        voided.append(invoice_id)
        return {"void": invoice_id}

    def fail_delete(issue_id: str) -> dict[str, Any]:
        raise RuntimeError(f"500 for {issue_id}")

    executor = CallableToolExecutor(
        {
            "billing.create_invoice": lambda amount: {"invoice_id": "inv_1"},
            "billing.void_invoice": void_invoice,
            "linear.create_issue": lambda title: {"id": "LIN-2"},
            "linear.delete_issue": fail_delete,
        }
    )
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(
            store,
            load_manifest_from_yaml(MANIFEST_YAML),
            executor,
            alert_handler=broken_alert,
        )
        tx = engine.begin()
        await engine.call_tool(tx.tx_id, "billing.create_invoice", {"amount": 100})
        await engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "x"})

        rb = await engine.rollback(tx.tx_id)
        assert rb.transaction.status == TransactionStatus.PARTIAL_ROLLBACK
        assert voided == ["inv_1"]
        assert len(rb.compensated_steps) == 1
        assert len(rb.dlq_items) == 1


@pytest.mark.asyncio
async def test_concurrent_call_tool_plus_rollback_and_concurrent_rollback_safety() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    created: list[str] = []
    deleted: list[str] = []

    async def slow_create(title: str) -> dict[str, Any]:
        started.set()
        await release.wait()
        created.append("LIN-LATE")
        return {"id": "LIN-LATE", "title": title}

    async def delete_issue(issue_id: str) -> dict[str, Any]:
        deleted.append(issue_id)
        return {"deleted": issue_id}

    executor = CallableToolExecutor(
        {"linear.create_issue": slow_create, "linear.delete_issue": delete_issue}
    )
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(MANIFEST_YAML), executor)
        tx = engine.begin()
        task = asyncio.create_task(
            engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "a"})
        )
        await started.wait()
        rb = await engine.rollback(tx.tx_id)
        assert rb.transaction.status == TransactionStatus.ROLLED_BACK
        release.set()
        with pytest.raises(TransactionStateError, match="rolled back"):
            await task
        # Late-arriving mutation was automatically compensated!
        assert created == ["LIN-LATE"]
        assert deleted == ["LIN-LATE"]

    # Concurrent rollback() calls must NOT double-compensate
    gate = asyncio.Event()
    del_calls: list[str] = []

    async def slow_delete(issue_id: str) -> dict[str, Any]:
        del_calls.append(issue_id)
        if len(del_calls) == 1:
            await gate.wait()
        return {"deleted": issue_id}

    exec2 = CallableToolExecutor(
        {"linear.create_issue": lambda title: {"id": title}, "linear.delete_issue": slow_delete}
    )
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(MANIFEST_YAML), exec2)
        tx2 = engine.begin()
        await engine.call_tool(tx2.tx_id, "linear.create_issue", {"title": "ID-1"})
        await engine.call_tool(tx2.tx_id, "linear.create_issue", {"title": "ID-2"})

        t1 = asyncio.create_task(engine.rollback(tx2.tx_id))
        await asyncio.sleep(0.01)
        with pytest.raises(TransactionStateError, match="already in progress"):
            await engine.rollback(tx2.tx_id)
        gate.set()
        res = await t1
        assert res.transaction.status == TransactionStatus.ROLLED_BACK
        assert del_calls == ["ID-2", "ID-1"]


@pytest.mark.asyncio
async def test_unknown_and_compensating_steps_not_silently_skipped_and_redacted_comp_safe() -> None:
    manifest = """
version: 1
retry:
  max_attempts: 1
  base_delay_seconds: 0
  max_delay_seconds: 0
  jitter: false
tools:
  invite.create:
    tier: reversible
    compensate_with: invite.revoke
    arg_mapping:
      invite_token: "$.output.invite_token"
  mail.send:
    tier: irreversible
"""
    revoked: list[str] = []

    def revoke_invite(invite_token: str) -> dict[str, Any]:
        revoked.append(invite_token)
        return {"ok": True}

    executor = CallableToolExecutor(
        {
            "invite.create": lambda: {"invite_token": "inv_real_secret_123"},
            "invite.revoke": revoke_invite,
            "mail.send": lambda to: {"sent": to},
        }
    )
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(manifest), executor)

        # 1. Same-process rollback sends real token while WAL stores [REDACTED]
        tx1 = engine.begin()
        r1 = await engine.call_tool(tx1.tx_id, "invite.create", {})
        assert r1.step.compensation_args == {"invite_token": "[REDACTED]"}
        rb1 = await engine.rollback(tx1.tx_id)
        assert rb1.transaction.status == TransactionStatus.ROLLED_BACK
        assert revoked == ["inv_real_secret_123"]

        # 2. Cross-process rollback (cold engine) refuses to send literal "[REDACTED]" -> DLQ,
        # recoverable via retry_dlq_item(..., override_args=...)
        revoked.clear()
        tx2 = engine.begin()
        await engine.call_tool(tx2.tx_id, "invite.create", {})
        cold_engine = SagaEngine(store, load_manifest_from_yaml(manifest), executor)
        rb2 = await cold_engine.rollback(tx2.tx_id)
        assert rb2.transaction.status == TransactionStatus.PARTIAL_ROLLBACK
        assert revoked == []
        assert len(rb2.dlq_items) == 1
        resolved = await cold_engine.retry_dlq_item(
            rb2.dlq_items[0].dlq_id,
            override_args={"invite_token": "inv_real_secret_123"},
        )
        assert resolved.status == DLQStatus.RESOLVED
        assert revoked == ["inv_real_secret_123"]

        # 3. UNKNOWN / COMPENSATING steps after crash are enqueued to DLQ, never silently ROLLED_BACK
        tx3 = engine.begin()
        r3 = await engine.call_tool(tx3.tx_id, "invite.create", {})
        s3 = store.get_step(r3.step.step_id)
        assert s3 is not None
        s3.status = StepStatus.UNKNOWN
        store.update_step(s3)
        rb3 = await cold_engine.rollback(tx3.tx_id)
        assert rb3.transaction.status == TransactionStatus.PARTIAL_ROLLBACK
        assert len(rb3.dlq_items) == 1

        # 4. Discarded outbox updates parent step to DISCARDED; post-commit rollback reports dispatched outbox
        tx4 = engine.begin()
        r_mail = await engine.call_tool(tx4.tx_id, "mail.send", {"to": "a@b.com"})
        rb4 = await engine.rollback(tx4.tx_id)
        assert rb4.transaction.status == TransactionStatus.ROLLED_BACK
        assert store.get_step(r_mail.step.step_id).status == StepStatus.DISCARDED  # type: ignore[union-attr]

        tx5 = engine.begin()
        await engine.call_tool(tx5.tx_id, "mail.send", {"to": "b@c.com"})
        await engine.commit(tx5.tx_id)
        rb5 = await engine.rollback(tx5.tx_id)
        assert len(rb5.already_dispatched_outbox) == 1

    # Verify top-level exports
    assert hasattr(txunwind, "get_active_transaction")
    assert txunwind.DLQItemNotFoundError is DLQItemNotFoundError


@pytest.mark.asyncio
async def test_lazy_compensation_metadata_persisted_before_invocation() -> None:
    observed_in_db: dict[str, Any] = {}

    with SQLiteWALStore(":memory:") as store:

        def delete_issue(issue_id: str) -> dict[str, Any]:
            # Inspect the WAL row while compensation is in-flight to verify metadata was flushed
            steps = store.list_steps(tx.tx_id)
            observed_in_db["status"] = steps[0].status
            observed_in_db["compensation_tool"] = steps[0].compensation_tool
            observed_in_db["compensation_args"] = steps[0].compensation_args
            return {"deleted": issue_id}

        executor = CallableToolExecutor(
            {
                "linear.create_issue": lambda title: {"id": "LIN-LAZY", "title": title},
                "linear.delete_issue": delete_issue,
            }
        )
        engine = SagaEngine(store, load_manifest_from_yaml(MANIFEST_YAML), executor)
        tx = engine.begin()
        res = await engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "lazy"})

        # Clear pre-computed compensation metadata so rollback must lazily resolve from manifest
        step = store.get_step(res.step.step_id)
        assert step is not None
        step.compensation_tool = None
        step.compensation_args = None
        store.update_step(step)

        rb = await engine.rollback(tx.tx_id)
        assert rb.transaction.status == TransactionStatus.ROLLED_BACK
        assert observed_in_db == {
            "status": StepStatus.COMPENSATING,
            "compensation_tool": "linear.delete_issue",
            "compensation_args": {"issue_id": "LIN-LAZY"},
        }
