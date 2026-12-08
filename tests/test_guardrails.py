"""Unit tests for transaction guardrail enforcement."""

from __future__ import annotations

import asyncio
import threading
from datetime import datetime
from typing import TYPE_CHECKING

import pytest

from txunwind.engine import CallableToolExecutor, SagaEngine
from txunwind.engine.guardrails import check_guardrails
from txunwind.errors import GuardrailViolationError
from txunwind.manifest import load_manifest_from_yaml
from txunwind.models import ReversibilityTier, ToolPolicy, Transaction, TransactionLimits
from txunwind.store.sqlite import SQLiteWALStore

if TYPE_CHECKING:
    from pathlib import Path

MANIFEST = """
version: "1"
tools:
  a.read:
    tier: read_only
  a.write:
    tier: reversible
    compensate_with: a.undo
    arg_mapping:
      id: "$.output.id"
  a.send:
    tier: irreversible
"""


@pytest.mark.asyncio
async def test_step_mutation_outbox_and_timeout_guardrails() -> None:
    executor = CallableToolExecutor(
        {
            "a.read": lambda: {"ok": True},
            "a.write": lambda: {"id": "1"},
            "a.send": lambda: {"sent": True},
        }
    )

    with SQLiteWALStore(":memory:") as store:
        engine = SagaEngine(store, load_manifest_from_yaml(MANIFEST), executor)

        # max_steps
        tx_steps = engine.begin(limits=TransactionLimits(max_steps=2))
        await engine.call_tool(tx_steps.tx_id, "a.read")
        await engine.call_tool(tx_steps.tx_id, "a.read")
        with pytest.raises(GuardrailViolationError, match="max_steps"):
            await engine.call_tool(tx_steps.tx_id, "a.read")

        # max_mutations
        tx_mut = engine.begin(limits=TransactionLimits(max_mutations=1))
        await engine.call_tool(tx_mut.tx_id, "a.read")
        await engine.call_tool(tx_mut.tx_id, "a.write")
        with pytest.raises(GuardrailViolationError, match="max_mutations"):
            await engine.call_tool(tx_mut.tx_id, "a.write")

        # max_staged_outbox
        tx_obx = engine.begin(limits=TransactionLimits(max_staged_outbox=1))
        await engine.call_tool(tx_obx.tx_id, "a.send")
        with pytest.raises(GuardrailViolationError, match="max_staged_outbox"):
            await engine.call_tool(tx_obx.tx_id, "a.send")

        # timeout_seconds
        tx_timeout = engine.begin(limits=TransactionLimits(timeout_seconds=0.01))
        await asyncio.sleep(0.02)
        with pytest.raises(GuardrailViolationError, match="timeout"):
            await engine.call_tool(tx_timeout.tx_id, "a.read")


def test_multithreaded_max_steps_guardrail_has_no_toctou_bypass(tmp_path: Path) -> None:
    db_file = tmp_path / "race.db"
    executor = CallableToolExecutor({"a.read": lambda **_: {"ok": True}})
    big_args = {f"k{i}": f"v_{i}" for i in range(50)}

    with SQLiteWALStore(db_file) as store:
        engine = SagaEngine(store, load_manifest_from_yaml(MANIFEST), executor)
        for _ in range(3):
            tx = engine.begin(limits=TransactionLimits(max_steps=3))
            barrier = threading.Barrier(8)
            succeeded = 0
            lock = threading.Lock()

            def worker(
                target_tx_id: str = tx.tx_id,
                bar: threading.Barrier = barrier,
                lk: threading.Lock = lock,
            ) -> None:
                nonlocal succeeded
                bar.wait()
                try:
                    asyncio.run(engine.call_tool(target_tx_id, "a.read", big_args))
                    with lk:
                        succeeded += 1
                except GuardrailViolationError:
                    pass

            threads = [threading.Thread(target=worker) for _ in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            refreshed = store.get_transaction(tx.tx_id)
            assert succeeded == 3
            assert refreshed is not None and refreshed.step_count == 3


def test_guardrails_handle_naive_created_at_datetime() -> None:
    tx = Transaction(
        limits=TransactionLimits(timeout_seconds=0.01),
        created_at=datetime(2020, 1, 1, 0, 0, 0),
    )
    with pytest.raises(GuardrailViolationError, match="timeout"):
        check_guardrails(tx, ToolPolicy(tier=ReversibilityTier.READ_ONLY))
