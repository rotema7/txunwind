"""Unit tests for LIFO rollback, pre-state restoration, retry backoff, and DLQ recovery."""

from __future__ import annotations

from typing import Any

import pytest

from txunwind.engine import CallableToolExecutor, SagaEngine
from txunwind.errors import PreFetchError, ToolExecutionError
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
