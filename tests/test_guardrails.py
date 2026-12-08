"""Unit tests for transaction guardrail enforcement."""

from __future__ import annotations

import asyncio

import pytest

from txunwind.engine import CallableToolExecutor, SagaEngine
from txunwind.errors import GuardrailViolationError
from txunwind.manifest import load_manifest_from_yaml
from txunwind.models import TransactionLimits
from txunwind.store.sqlite import SQLiteWALStore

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
