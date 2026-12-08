"""Unit tests for SagaEngine execution, pre-state capture, Outbox staging, idempotency, and commit."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from pydantic import BaseModel

from txunwind.engine import CallableToolExecutor, SagaEngine
from txunwind.errors import (
    CommitError,
    IdempotencyConflictError,
    RedactionPolicyError,
    ToolExecutionError,
    UnclassifiedToolError,
)
from txunwind.manifest import load_manifest_from_yaml
from txunwind.models import (
    OutboxStatus,
    StepStatus,
    TransactionLimits,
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


@pytest.mark.asyncio
async def test_step_key_retry_after_failure_and_payload_conflict() -> None:
    attempts = 0

    def flaky_charge(amount: int) -> dict[str, Any]:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient gateway error")
        return {"charge_id": f"ch_{attempts}", "amount": amount}

    executor = CallableToolExecutor({"billing.charge": flaky_charge})
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(SAMPLE_MANIFEST), executor)
        # Even with max_steps=1, retrying the same failed step_key must succeed without IntegrityError!
        tx = engine.begin(limits=TransactionLimits(max_steps=1, max_mutations=1))
        with pytest.raises(ToolExecutionError):
            await engine.call_tool(tx.tx_id, "billing.charge", {"amount": 50}, step_key="pay-1")

        # Retrying same step_key with DIFFERENT args raises IdempotencyConflictError
        with pytest.raises(IdempotencyConflictError):
            await engine.call_tool(tx.tx_id, "billing.charge", {"amount": 99}, step_key="pay-1")

        # Retrying same step_key with SAME args reuses the failed step slot and succeeds
        res = await engine.call_tool(tx.tx_id, "billing.charge", {"amount": 50}, step_key="pay-1")
        assert res.step.status == StepStatus.COMPLETED
        assert res.output == {"charge_id": "ch_2", "amount": 50}
        tx_after = engine.get_transaction(tx.tx_id)
        assert tx_after.step_count == 1
        assert tx_after.mutation_count == 1
        assert len(store.list_steps(tx.tx_id)) == 1


@pytest.mark.asyncio
async def test_concurrent_duplicate_calls_respect_reject_and_return_cached() -> None:
    charge_calls = 0
    issue_calls = 0

    async def slow_charge(amount: int) -> dict[str, Any]:
        nonlocal charge_calls
        charge_calls += 1
        await asyncio.sleep(0.02)
        return {"charge_id": f"ch_{charge_calls}", "amount": amount}

    async def slow_issue(title: str) -> dict[str, Any]:
        nonlocal issue_calls
        issue_calls += 1
        await asyncio.sleep(0.02)
        return {
            "id": f"LIN-{issue_calls}",
            "title": title,
            "invite_token": "tok_secret_1",
            "receipt_id": "stripe_rcpt_9",
        }

    executor = CallableToolExecutor(
        {"billing.charge": slow_charge, "linear.create_issue": slow_issue}
    )
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(SAMPLE_MANIFEST), executor)
        tx = engine.begin()

        # dedupe_within_tx: reject must execute ONLY ONCE under concurrent calls
        results = await asyncio.gather(
            engine.call_tool(tx.tx_id, "billing.charge", {"amount": 100}),
            engine.call_tool(tx.tx_id, "billing.charge", {"amount": 100}),
            return_exceptions=True,
        )
        assert charge_calls == 1
        assert sum(isinstance(r, IdempotencyConflictError) for r in results) == 1

        # dedupe_within_tx: return_cached awaits in-flight call, returns identical raw output,
        # and does NOT falsely set receipt_id on a non-staged tool!
        r1, r2 = await asyncio.gather(
            engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "Concurrent"}),
            engine.call_tool(tx.tx_id, "linear.create_issue", {"title": "Concurrent"}),
        )
        assert issue_calls == 1
        assert r1.output == r2.output
        assert r2.output["invite_token"] == "tok_secret_1"
        assert r1.receipt_id is None
        assert r2.receipt_id is None
        assert r1.deduped is False
        assert r2.deduped is True


@pytest.mark.asyncio
async def test_commit_syncs_step_status_recovers_committing_crash_and_supports_resume() -> None:
    sent: list[dict[str, Any]] = []

    def send_email(**kw: Any) -> dict[str, Any]:
        sent.append(kw)
        return {"message_id": f"msg_{len(sent)}"}

    class UserModel(BaseModel):
        id: str
        api_key: str

    manifest_yaml = (
        SAMPLE_MANIFEST
        + """
  audit.immediate:
    tier: irreversible
    execution_mode: immediate
"""
    )
    executor = CallableToolExecutor(
        {
            "gmail.send_email": send_email,
            "crm.get_deal": lambda deal_id: UserModel(
                id=deal_id, api_key="sk_live_1234567890abcdef1234"
            ),
            "audit.immediate": lambda msg: {"logged": msg},
        }
    )
    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(manifest_yaml), executor)
        # tx.label containing secret is redacted in WAL
        tx = engine.begin(label="Reset sk_live_1234567890abcdef1234")
        assert "sk_live_" not in (tx.label or "")

        # BaseModel returned by tool is normalized and redacted in SQLite WAL
        await engine.call_tool(tx.tx_id, "crm.get_deal", {"deal_id": "d_1"})
        raw_out_json = store._conn.execute(
            "SELECT output_json FROM steps WHERE tx_id = ?", (tx.tx_id,)
        ).fetchone()[0]
        assert "sk_live_" not in raw_out_json

        # Benign prose + pagination key + boolean auth flag must NOT be blocked from Outbox!
        r_mail = await engine.call_tool(
            tx.tx_id,
            "gmail.send_email",
            {
                "to": "a@b.com",
                "body": "I am the bearer of good news.",
                "page_token": "p2",
                "require_auth": False,
            },
        )
        assert r_mail.staged is True

        # pause_for_approval -> resume -> immediate irreversible visible in diff
        engine.pause_for_approval(tx.tx_id)
        resumed = engine.resume(tx.tx_id)
        assert resumed.status == TransactionStatus.ACTIVE
        await engine.call_tool(tx.tx_id, "audit.immediate", {"msg": "ok"})
        diff = engine.diff(tx.tx_id)
        assert len(diff.immediate_irreversible) == 1
        assert diff.read_only_count == 1

        # Simulate crash mid-commit (COMMITTING + DISPATCHING) -> recover_interrupted -> retry commit!
        store.transition_transaction_status(
            tx.tx_id,
            allowed_from=(TransactionStatus.ACTIVE,),
            new_status=TransactionStatus.COMMITTING,
        )
        obx = store.list_outbox_items(tx.tx_id)[0]
        obx.status = OutboxStatus.DISPATCHING
        store.update_outbox_item(obx)

        rec = store.recover_interrupted(tx.tx_id)
        assert rec["failed_commits"] == 1
        assert rec["failed_outbox"] == 1

        commit_res = await engine.commit(tx.tx_id, retry_failed=True)
        assert commit_res.transaction.status == TransactionStatus.COMMITTED
        step_after = store.get_step(r_mail.step.step_id)
        assert step_after is not None
        assert step_after.status == StepStatus.COMPLETED
        assert step_after.output == {"message_id": "msg_1"}
