"""LIFO rollback engine with exponential backoff, Dead Letter Queue, and structured alerting."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import random
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from txunwind.errors import (
    JsonPathError,
    TransactionNotFoundError,
    TransactionStateError,
)
from txunwind.jsonpath import resolve_arg_mapping
from txunwind.models import (
    DeadLetterItem,
    DLQStatus,
    OutboxItem,
    OutboxStatus,
    ReversibilityTier,
    RollbackResult,
    SagaManifest,
    Step,
    StepStatus,
    TransactionStatus,
    TxEvent,
    utc_now,
)
from txunwind.redaction import Redactor

if TYPE_CHECKING:
    from txunwind.engine.executor import AlertHandler, ToolExecutor
    from txunwind.store.base import WALStore

logger = logging.getLogger("txunwind.dlq")

SleepFn = Callable[[float], Awaitable[None]]

_ROLLBACKABLE_TX_STATES = {
    TransactionStatus.ACTIVE,
    TransactionStatus.AWAITING_APPROVAL,
    TransactionStatus.COMMITTED,
    TransactionStatus.COMMIT_FAILED,
    TransactionStatus.PARTIAL_ROLLBACK,
    TransactionStatus.ROLLING_BACK,
}


class RollbackEngine:
    """Executes Outbox discard + LIFO compensation with retries and DLQ fallback."""

    def __init__(
        self,
        store: WALStore,
        manifest: SagaManifest,
        executor: ToolExecutor,
        *,
        alert_handler: AlertHandler | None = None,
        sleep_fn: SleepFn | None = None,
    ) -> None:
        self.store = store
        self.manifest = manifest
        self.executor = executor
        self.redactor = Redactor(manifest.redaction)
        self.alert_handler = alert_handler
        self._sleep = sleep_fn or asyncio.sleep

    async def rollback(
        self,
        tx_id: str,
        *,
        reason: str | None = None,
        idempotent: bool = False,
    ) -> RollbackResult:
        """Discard staged Outbox actions and run LIFO compensating actions for a transaction."""
        tx = self.store.get_transaction(tx_id)
        if tx is None:
            raise TransactionNotFoundError(tx_id)

        if tx.status == TransactionStatus.ROLLED_BACK:
            if idempotent:
                return RollbackResult(transaction=tx)
            raise TransactionStateError(f"Transaction '{tx_id}' is already rolled back.")

        if tx.status not in _ROLLBACKABLE_TX_STATES:
            raise TransactionStateError(
                f"Cannot roll back transaction '{tx_id}' in status '{tx.status.value}'."
            )

        clean_reason = self.redactor.redact_text(reason)[0] if reason else None
        tx.status = TransactionStatus.ROLLING_BACK
        if clean_reason:
            tx.error = clean_reason
        self.store.update_transaction(tx)
        self.store.append_event(
            TxEvent(
                tx_id=tx_id,
                event_type="tx.rollback_started",
                payload={"reason": clean_reason},
            )
        )

        # 1. Discard all un-dispatched Outbox items immediately.
        discarded = self._discard_outbox(tx_id)

        # 2. Compensate completed reversible/compensatable steps in strict LIFO order.
        steps = self.store.list_steps(tx_id, reverse=True)
        compensated: list[Step] = []
        dlq_items: list[DeadLetterItem] = []
        skipped: list[Step] = []

        for step in steps:
            if not self._is_compensatable_step(step):
                skipped.append(step)
                continue

            dlq_item = await self._compensate_step(tx_id, step)
            if dlq_item is None:
                compensated.append(step)
            else:
                dlq_items.append(dlq_item)

        # 3. Finalize transaction state.
        tx = self.store.get_transaction(tx_id) or tx
        tx.completed_at = utc_now()
        if dlq_items:
            tx.status = TransactionStatus.PARTIAL_ROLLBACK
            tx.error = (
                f"Partial rollback: {len(compensated)} compensated, {len(dlq_items)} moved to DLQ"
            )
            self.store.update_transaction(tx)
            self.store.append_event(
                TxEvent(
                    tx_id=tx_id,
                    event_type="tx.partial_rollback",
                    payload={
                        "compensated_count": len(compensated),
                        "dlq_count": len(dlq_items),
                        "discarded_outbox_count": len(discarded),
                    },
                )
            )
        else:
            tx.status = TransactionStatus.ROLLED_BACK
            self.store.update_transaction(tx)
            self.store.append_event(
                TxEvent(
                    tx_id=tx_id,
                    event_type="tx.rolled_back",
                    payload={
                        "compensated_count": len(compensated),
                        "discarded_outbox_count": len(discarded),
                    },
                )
            )

        return RollbackResult(
            transaction=tx,
            discarded_outbox=discarded,
            compensated_steps=compensated,
            dlq_items=dlq_items,
            skipped_steps=skipped,
        )

    async def retry_dlq_item(self, dlq_id: str) -> DeadLetterItem:
        """Manually replay a Dead Letter Queue compensation action."""
        item = self.store.get_dlq_item(dlq_id)
        if item is None:
            raise KeyError(f"DLQ item '{dlq_id}' not found.")

        step = self.store.get_step(item.step_id)
        idempotency_key = (
            f"{step.idempotency_key}:compensate" if step is not None else f"{item.dlq_id}:retry"
        )
        item.attempts += 1
        try:
            raw_out = await self.executor.invoke(
                item.compensation_tool,
                dict(item.compensation_args),
                tx_id=item.tx_id,
                idempotency_key=idempotency_key,
            )
        except Exception as exc:
            err_text, _ = self.redactor.redact_text(str(exc))
            item.last_error = err_text
            item.error_history.append(err_text)
            item.status = DLQStatus.OPEN
            self.store.update_dlq_item(item)
            self.store.append_event(
                TxEvent(
                    tx_id=item.tx_id,
                    step_id=item.step_id,
                    event_type="dlq.retry_failed",
                    payload={"dlq_id": item.dlq_id, "error": err_text},
                )
            )
            return item

        clean_out, _ = self.redactor.redact_dict(raw_out)
        item.status = DLQStatus.RESOLVED
        item.resolved_at = utc_now()
        self.store.update_dlq_item(item)

        if step is not None:
            step.status = StepStatus.COMPENSATED
            step.compensation_output = clean_out
            step.compensation_attempts = item.attempts
            self.store.update_step(step)

        self.store.append_event(
            TxEvent(
                tx_id=item.tx_id,
                step_id=item.step_id,
                event_type="dlq.resolved",
                payload={"dlq_id": item.dlq_id, "compensation_tool": item.compensation_tool},
            )
        )

        # If all DLQ items for this transaction are now resolved, upgrade tx to ROLLED_BACK.
        remaining_open = self.store.list_dlq_items(tx_id=item.tx_id, status=DLQStatus.OPEN)
        tx = self.store.get_transaction(item.tx_id)
        if (
            tx is not None
            and tx.status == TransactionStatus.PARTIAL_ROLLBACK
            and not remaining_open
        ):
            tx.status = TransactionStatus.ROLLED_BACK
            tx.error = None
            self.store.update_transaction(tx)

        return item

    def _discard_outbox(self, tx_id: str) -> list[OutboxItem]:
        discarded: list[OutboxItem] = []
        for item in self.store.list_outbox_items(tx_id):
            if item.status in (OutboxStatus.STAGED, OutboxStatus.FAILED):
                item.status = OutboxStatus.DISCARDED
                self.store.update_outbox_item(item)
                self.store.append_event(
                    TxEvent(
                        tx_id=tx_id,
                        step_id=item.step_id,
                        event_type="outbox.discarded",
                        payload={
                            "outbox_id": item.outbox_id,
                            "receipt_id": item.receipt_id,
                            "tool_name": item.tool_name,
                        },
                    )
                )
                discarded.append(item)
        return discarded

    @staticmethod
    def _is_compensatable_step(step: Step) -> bool:
        return (
            step.tier in (ReversibilityTier.REVERSIBLE, ReversibilityTier.COMPENSATABLE)
            and step.status == StepStatus.COMPLETED
        )

    def _resolve_compensation(self, step: Step) -> tuple[str, dict[str, Any]]:
        if step.compensation_tool and step.compensation_args is not None:
            return step.compensation_tool, dict(step.compensation_args)

        policy = self.manifest.resolve_tool(step.tool_name)
        if policy is None or not policy.compensate_with:
            raise ValueError(
                f"No compensation tool configured for '{step.tool_name}' (step {step.step_index})."
            )

        context: dict[str, Any] = {
            "input": step.input_args,
            "output": step.output or {},
            "pre_state": step.pre_state or {},
        }
        mapped = resolve_arg_mapping(policy.arg_mapping, context)
        return policy.compensate_with, mapped

    async def _compensate_step(self, tx_id: str, step: Step) -> DeadLetterItem | None:
        retry = self.manifest.retry
        try:
            comp_tool, comp_args = self._resolve_compensation(step)
        except (ValueError, JsonPathError) as exc:
            err_text, _ = self.redactor.redact_text(str(exc))
            step.status = StepStatus.COMPENSATION_FAILED
            step.error = err_text
            step.compensation_attempts = max(step.compensation_attempts, 1)
            self.store.update_step(step)
            return await self._enqueue_dlq(
                step=step,
                comp_tool=step.compensation_tool or "<unresolved>",
                comp_args=step.compensation_args or {},
                attempts=step.compensation_attempts,
                error_history=[err_text],
            )

        clean_comp_args, _ = self.redactor.redact_dict(comp_args)
        step.compensation_tool = comp_tool
        step.compensation_args = clean_comp_args
        step.status = StepStatus.COMPENSATING
        self.store.update_step(step)

        error_history: list[str] = []
        idempotency_key = f"{step.idempotency_key}:compensate"

        for attempt in range(1, retry.max_attempts + 1):
            step.compensation_attempts = attempt
            try:
                raw_output = await self.executor.invoke(
                    comp_tool,
                    dict(comp_args),
                    tx_id=tx_id,
                    idempotency_key=idempotency_key,
                )
            except Exception as exc:
                err_text, _ = self.redactor.redact_text(str(exc))
                error_history.append(err_text)
                self.store.update_step(step)
                self.store.append_event(
                    TxEvent(
                        tx_id=tx_id,
                        step_id=step.step_id,
                        event_type="step.compensation_retry",
                        payload={
                            "attempt": attempt,
                            "max_attempts": retry.max_attempts,
                            "compensation_tool": comp_tool,
                            "error": err_text,
                        },
                    )
                )
                if attempt < retry.max_attempts:
                    delay = self._compute_backoff(attempt)
                    if delay > 0:
                        await self._sleep(delay)
            else:
                clean_output, _ = self.redactor.redact_dict(raw_output)
                step.status = StepStatus.COMPENSATED
                step.compensation_output = clean_output
                self.store.update_step(step)
                self.store.append_event(
                    TxEvent(
                        tx_id=tx_id,
                        step_id=step.step_id,
                        event_type="step.compensated",
                        payload={
                            "step_index": step.step_index,
                            "original_tool": step.tool_name,
                            "compensation_tool": comp_tool,
                            "attempts": attempt,
                        },
                    )
                )
                return None

        # Exhausted all retries -> move to Dead Letter Queue.
        step.status = StepStatus.COMPENSATION_FAILED
        step.error = error_history[-1] if error_history else "Compensation failed"
        self.store.update_step(step)
        return await self._enqueue_dlq(
            step=step,
            comp_tool=comp_tool,
            comp_args=clean_comp_args,
            attempts=retry.max_attempts,
            error_history=error_history,
        )

    def _compute_backoff(self, attempt: int) -> float:
        retry = self.manifest.retry
        delay: float = min(retry.max_delay_seconds, retry.base_delay_seconds * (2 ** (attempt - 1)))
        if retry.jitter and delay > 0:
            delay = delay * random.uniform(0.5, 1.0)
        return delay

    async def _enqueue_dlq(
        self,
        *,
        step: Step,
        comp_tool: str,
        comp_args: dict[str, Any],
        attempts: int,
        error_history: list[str],
    ) -> DeadLetterItem:
        dlq_item = DeadLetterItem(
            tx_id=step.tx_id,
            step_id=step.step_id,
            step_index=step.step_index,
            original_tool=step.tool_name,
            compensation_tool=comp_tool,
            compensation_args=comp_args,
            pre_state=step.pre_state,
            original_output=step.output,
            attempts=attempts,
            last_error=error_history[-1] if error_history else "Unknown compensation failure",
            error_history=error_history,
        )
        self.store.create_dlq_item(dlq_item)
        self.store.append_event(
            TxEvent(
                tx_id=step.tx_id,
                step_id=step.step_id,
                event_type="dlq.enqueued",
                payload={
                    "dlq_id": dlq_item.dlq_id,
                    "original_tool": dlq_item.original_tool,
                    "compensation_tool": dlq_item.compensation_tool,
                    "attempts": dlq_item.attempts,
                    "last_error": dlq_item.last_error,
                },
            )
        )
        await self._emit_dlq_alert(dlq_item)
        return dlq_item

    async def _emit_dlq_alert(self, item: DeadLetterItem) -> None:
        alert_payload = {
            "alert": "txunwind.dlq.enqueued",
            "severity": "critical",
            "dlq_id": item.dlq_id,
            "tx_id": item.tx_id,
            "step_id": item.step_id,
            "step_index": item.step_index,
            "original_tool": item.original_tool,
            "compensation_tool": item.compensation_tool,
            "attempts": item.attempts,
            "last_error": item.last_error,
        }
        logger.error(json.dumps(alert_payload, sort_keys=True))
        if self.alert_handler is not None:
            result = self.alert_handler(item)
            if inspect.isawaitable(result):
                await result
