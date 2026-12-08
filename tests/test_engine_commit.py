"""Unit tests for SagaEngine execution, pre-state capture, Outbox staging, idempotency, and commit."""

from __future__ import annotations

from typing import Any

import pytest

from txunwind.engine import CallableToolExecutor, SagaEngine
from txunwind.errors import (
    CommitError,
    IdempotencyConflictError,
    RedactionPolicyError,
    UnclassifiedToolError,
)
from txunwind.manifest import load_manifest_from_yaml
from txunwind.models import (
    OutboxStatus,
    StepStatus,
    TransactionMode,
    TransactionStatus,
)
from txunwind.store.sqlite import SQLiteWALStore

SAMPLE_MANIFEST = """
version: "1"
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
  linear.create_issue:
    tier: reversible
    dedupe_within_tx: return_cached
    compensate_with: linear.delete_issue
    arg_mapping:
      issue_id: "$.output.id"
  billing.charge:
    tier: compensatable
    dedupe_within_tx: reject
    compensate_with: billing.refund
    arg_mapping:
      charge_id: "$.output.charge_id"
  gmail.send_email:
    tier: irreversible
    execution_mode: defer_until_commit
"""


@pytest.mark.asyncio
async def test_happy_path_four_tiers_and_outbox_commit() -> None:
    deals = {"d_1": {"deal_id": "d_1", "stage": "proposal"}}
    sent_emails: list[dict[str, Any]] = []
    call_log: list[str] = []

    def get_deal(deal_id: str) -> dict[str, Any]:
        call_log.append("crm.get_deal")
        return dict(deals[deal_id])

    def update_deal(deal_id: str, stage: str) -> dict[str, Any]:
        call_log.append("crm.update_deal")
        deals[deal_id]["stage"] = stage
        return dict(deals[deal_id])

    def create_issue(title: str) -> dict[str, Any]:
        call_log.append("linear.create_issue")
        return {"id": "LIN-101", "title": title}

    def charge(amount: int) -> dict[str, Any]:
        call_log.append("billing.charge")
        return {"charge_id": "ch_900", "amount": amount}

    def send_email(to: str, subject: str) -> dict[str, Any]:
        call_log.append("gmail.send_email")
        sent_emails.append({"to": to, "subject": subject})
        return {"message_id": "msg_1"}

    executor = CallableToolExecutor(
        {
            "crm.get_deal": get_deal,
            "crm.update_deal": update_deal,
            "linear.create_issue": create_issue,
            "billing.charge": charge,
            "gmail.send_email": send_email,
        }
    )

    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(SAMPLE_MANIFEST), executor)
        tx = engine.begin(mode=TransactionMode.DRY_RUN, label="close-deal")

        # 1. Read-only
        r1 = await engine.call_tool(tx.tx_id, "crm.get_deal", {"deal_id": "d_1"})
        assert r1.output["stage"] == "proposal"

        # 2. Reversible UPDATE with automatic pre_fetch
        r2 = await engine.call_tool(
            tx.tx_id, "crm.update_deal", {"deal_id": "d_1", "stage": "closed_won"}
        )
        assert r2.step.pre_state == {"deal_id": "d_1", "stage": "proposal"}
        assert r2.step.compensation_args == {"deal_id": "d_1", "stage": "proposal"}

        # 3. Reversible CREATE
        r3 = await engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "Onboard"})
        assert r3.step.compensation_args == {"issue_id": "LIN-101"}

        # 4. Compensatable
        r4 = await engine.call_tool(tx.tx_id, "billing.charge", {"amount": 500})
        assert r4.step.compensation_args == {"charge_id": "ch_900"}

        # 5. Irreversible -> staged in Outbox, NOT executed yet
        r5 = await engine.call_tool(
            tx.tx_id,
            "gmail.send_email",
            {"to": "ceo@example.com", "subject": "Deal Won"},
        )
        assert r5.staged is True
        assert r5.receipt_id is not None and r5.receipt_id.startswith("stg_")
        assert r5.output["status"] == "staged_for_commit"
        assert sent_emails == []

        # Pause for human review & inspect diff
        paused = engine.pause_for_approval(tx.tx_id)
        assert paused.status == TransactionStatus.AWAITING_APPROVAL
        diff = engine.diff(tx.tx_id)
        assert diff.read_only_count == 1
        assert len(diff.mutations) == 3
        assert len(diff.staged_outbox) == 1

        # Commit flushes the staged Outbox
        commit_res = await engine.commit(tx.tx_id)
        assert commit_res.transaction.status == TransactionStatus.COMMITTED
        assert len(commit_res.dispatched) == 1
        assert sent_emails == [{"to": "ceo@example.com", "subject": "Deal Won"}]


@pytest.mark.asyncio
async def test_partial_outbox_commit_failure_and_retry_without_duplicates() -> None:
    sent: list[str] = []
    fail_second = True

    def send_email(to: str) -> dict[str, Any]:
        nonlocal fail_second
        if to == "b@example.com" and fail_second:
            fail_second = False
            raise RuntimeError("SMTP 421 try again later")
        sent.append(to)
        return {"sent_to": to}

    executor = CallableToolExecutor({"gmail.send_email": send_email})
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(SAMPLE_MANIFEST), executor)
        tx = engine.begin()
        await engine.call_tool(tx.tx_id, "gmail.send_email", {"to": "a@example.com"})
        await engine.call_tool(tx.tx_id, "gmail.send_email", {"to": "b@example.com"})

        with pytest.raises(CommitError) as exc_info:
            await engine.commit(tx.tx_id)
        assert len(exc_info.value.dispatched_ids) == 1
        assert len(exc_info.value.failed_ids) == 1
        assert sent == ["a@example.com"]
        assert engine.get_transaction(tx.tx_id).status == TransactionStatus.COMMIT_FAILED

        # Retry only failed outbox items -> a@example.com is NOT sent twice!
        retry_res = await engine.commit(tx.tx_id, retry_failed=True)
        assert retry_res.transaction.status == TransactionStatus.COMMITTED
        assert sent == ["a@example.com", "b@example.com"]
        items = store.list_outbox_items(tx.tx_id)
        assert all(i.status == OutboxStatus.DISPATCHED for i in items)


@pytest.mark.asyncio
async def test_idempotency_step_key_and_loop_dedupe_policies() -> None:
    issue_calls = 0
    charge_calls = 0

    def create_issue(title: str) -> dict[str, Any]:
        nonlocal issue_calls
        issue_calls += 1
        return {"id": f"LIN-{issue_calls}", "title": title}

    def charge(amount: int) -> dict[str, Any]:
        nonlocal charge_calls
        charge_calls += 1
        return {"charge_id": f"ch_{charge_calls}"}

    executor = CallableToolExecutor({"linear.create_issue": create_issue, "billing.charge": charge})
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(SAMPLE_MANIFEST), executor)
        tx = engine.begin()

        # return_cached dedupe prevents duplicate mutation when agent loops
        first = await engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "Fix bug"})
        second = await engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "Fix bug"})
        assert issue_calls == 1
        assert second.deduped is True
        assert second.output == first.output

        # explicit step_key retry returns cached result
        c1 = await engine.call_tool(tx.tx_id, "billing.charge", {"amount": 99}, step_key="inv-1")
        c2 = await engine.call_tool(tx.tx_id, "billing.charge", {"amount": 99}, step_key="inv-1")
        assert charge_calls == 1
        assert c2.deduped is True
        assert c2.output == c1.output

        # reject dedupe raises on duplicate fingerprint without step_key
        with pytest.raises(IdempotencyConflictError):
            await engine.call_tool(tx.tx_id, "billing.charge", {"amount": 99})


@pytest.mark.asyncio
async def test_redaction_strips_secrets_from_wal_and_blocks_secret_outbox() -> None:
    def create_issue(title: str, api_key: str) -> dict[str, Any]:
        del api_key
        return {"id": "LIN-1", "title": title, "debug_token": "ghp_1234567890abcdefghijklmno"}

    executor = CallableToolExecutor({"linear.create_issue": create_issue})
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(SAMPLE_MANIFEST), executor)
        tx = engine.begin()

        await engine.call_tool(
            tx.tx_id,
            "linear.create_issue",
            {"title": "Secret test", "api_key": "sk_live_1234567890abcdef1234"},
        )
        steps = store.list_steps(tx.tx_id)
        assert steps[0].input_args["api_key"] == "[REDACTED]"
        assert steps[0].output is not None
        assert steps[0].output["debug_token"] == "[REDACTED]"
        assert "$.input.api_key" in steps[0].redacted_paths

        # Staging an irreversible tool with a secret in args fails closed
        with pytest.raises(RedactionPolicyError):
            await engine.call_tool(
                tx.tx_id,
                "gmail.send_email",
                {"to": "a@b.com", "body": "Here is my key sk_live_1234567890abcdef1234"},
            )
        assert store.list_outbox_items(tx.tx_id) == []
        failed = store.list_steps(tx.tx_id)[-1]
        assert failed.status == StepStatus.FAILED
        assert "sk_live_" not in str(failed.input_args)


@pytest.mark.asyncio
async def test_unclassified_tool_policies() -> None:
    executor = CallableToolExecutor({"unknown.tool": lambda x: {"ok": x}})

    with SQLiteWALStore(":memory:") as store:
        deny_engine = SagaEngine(
            store, load_manifest_from_yaml('version: "1"\nunclassified_policy: deny\n'), executor
        )
        tx1 = deny_engine.begin()
        with pytest.raises(UnclassifiedToolError):
            await deny_engine.call_tool(tx1.tx_id, "unknown.tool", {"x": 1})

        defer_engine = SagaEngine(
            store,
            load_manifest_from_yaml('version: "1"\nunclassified_policy: defer_irreversible\n'),
            executor,
        )
        tx2 = defer_engine.begin()
        res = await defer_engine.call_tool(tx2.tx_id, "unknown.tool", {"x": 1})
        assert res.staged is True
