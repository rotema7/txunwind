"""LIFO rollback engine with exponential backoff, Dead Letter Queue, and structured alerting."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import random
import threading
from collections.abc import Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, Any

from txunwind.errors import (
    DLQItemNotFoundError,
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
from txunwind.store.base import _UNSET

if TYPE_CHECKING:
    from txunwind.engine.executor import AlertHandler, ToolExecutor
    from txunwind.store.base import WALStore

logger = logging.getLogger("txunwind.dlq")

SleepFn = Callable[[float], Awaitable[None]]

_ROLLBACKABLE_TX_STATES = frozenset(
    {
        TransactionStatus.ACTIVE,
        TransactionStatus.AWAITING_APPROVAL,
        TransactionStatus.COMMITTED,
        TransactionStatus.COMMIT_FAILED,
        TransactionStatus.PARTIAL_ROLLBACK,
        TransactionStatus.ROLLING_BACK,
    }
)

_COMPENSATABLE_TIERS = (ReversibilityTier.REVERSIBLE, ReversibilityTier.COMPENSATABLE)
_UNRESOLVED_TOOL = "<unresolved>"


def _contains_value(obj: Any, needle: str) -> bool:
    if isinstance(obj, str):
        return needle in obj
    if isinstance(obj, Mapping):
        return any(_contains_value(v, needle) for v in obj.values())
    if isinstance(obj, (list, tuple)):
        return any(_contains_value(v, needle) for v in obj)
    return False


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
        unredacted_comp_args: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        self.store = store
        self.manifest = manifest
        self.executor = executor
        self.redactor = Redactor(manifest.redaction)
        self.alert_handler = alert_handler
        self._sleep = sleep_fn or asyncio.sleep
        self._unredacted_comp_args: dict[str, dict[str, Any]] = (
            unredacted_comp_args if unredacted_comp_args is not None else {}
        )
        self._active_lock = threading.Lock()
        self._active_rollbacks: set[str] = set()

    async def rollback(
        self,
        tx_id: str,
        *,
        reason: str | None = None,
        idempotent: bool = False,
    ) -> RollbackResult:
        """Discard staged Outbox actions and run LIFO compensating actions for a transaction."""
        with self._active_lock:
            if tx_id in self._active_rollbacks:
                raise TransactionStateError(
                    f"Rollback is already in progress for transaction '{tx_id}'."
                )
            self._active_rollbacks.add(tx_id)

        try:
            return await self._rollback_locked(tx_id, reason=reason, idempotent=idempotent)
        finally:
            with self._active_lock:
                self._active_rollbacks.discard(tx_id)

    async def _rollback_locked(
        self,
        tx_id: str,
        *,
        reason: str | None = None,
        idempotent: bool = False,
    ) -> RollbackResult:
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
        with self.store.transaction():
            tx = self.store.transition_transaction_status(
                tx_id,
                allowed_from=_ROLLBACKABLE_TX_STATES,
                new_status=TransactionStatus.ROLLING_BACK,
                error=clean_reason if clean_reason is not None else _UNSET,
            )
            self.store.append_event(
                TxEvent(
                    tx_id=tx_id,
                    event_type="tx.rollback_started",
                    payload={"reason": clean_reason},
                )
            )

        # 1. Discard all un-dispatched Outbox items immediately (and track already-dispatched).
        discarded, already_dispatched = self._discard_outbox(tx_id)

        # 2. Compensate completed reversible/compensatable steps in strict LIFO order.
        # Exclude READ_ONLY steps in SQL to keep memory bounded on read-heavy transactions.
        steps = self.store.list_steps(
            tx_id,
            reverse=True,
            exclude_tiers=(ReversibilityTier.READ_ONLY,),
        )
        existing_open_dlq = self.store.list_dlq_items(tx_id=tx_id, status=DLQStatus.OPEN)
        existing_dlq_step_ids = {item.step_id for item in existing_open_dlq}

        compensated: list[Step] = []
        dlq_items: list[DeadLetterItem] = []
        skipped: list[Step] = []
        unresolved_steps: list[Step] = []

        for step in steps:
            if self._is_compensatable_step(step):
                if not self.store.claim_step_for_compensation(step.step_id):
                    skipped.append(step)
                    continue
                step.status = StepStatus.COMPENSATING
                dlq_item = await self._compensate_step(tx_id, step, already_claimed=True)
                if dlq_item is None:
                    compensated.append(step)
                else:
                    dlq_items.append(dlq_item)
                    existing_dlq_step_ids.add(step.step_id)
                continue

            # Interrupted / failed mutating steps must NOT be silently ignored to mark ROLLED_BACK.
            if step.tier in _COMPENSATABLE_TIERS and step.status in (
                StepStatus.UNKNOWN,
                StepStatus.COMPENSATING,
                StepStatus.COMPENSATION_FAILED,
            ):
                unresolved_steps.append(step)
                if step.status == StepStatus.COMPENSATING:
                    step.status = StepStatus.COMPENSATION_FAILED
                    step.error = step.error or "Process interrupted during compensation"
                    step.compensation_attempts = max(step.compensation_attempts, 1)
                    self.store.update_step(step)
                if step.step_id not in existing_dlq_step_ids:
                    dlq_item = await self._enqueue_unresolved_step_dlq(step)
                    dlq_items.append(dlq_item)
                    existing_dlq_step_ids.add(step.step_id)
                skipped.append(step)
                continue

            skipped.append(step)

        # Clear cached in-memory compensation args for all steps of this transaction.
        for step in steps:
            self._unredacted_comp_args.pop(step.step_id, None)

        # 3. Finalize transaction state without falsely clearing unresolved DLQ / failed steps.
        open_dlq = self.store.list_dlq_items(tx_id=tx_id, status=DLQStatus.OPEN)
        has_unresolved = bool(dlq_items or open_dlq or unresolved_steps)
        now = utc_now()

        with self.store.transaction():
            if has_unresolved:
                err_msg = (
                    f"Partial rollback: {len(compensated)} compensated, "
                    f"{len(open_dlq)} open DLQ item(s)"
                )
                tx = self.store.transition_transaction_status(
                    tx_id,
                    allowed_from=(TransactionStatus.ROLLING_BACK,),
                    new_status=TransactionStatus.PARTIAL_ROLLBACK,
                    error=err_msg,
                    completed_at=now,
                )
                self.store.append_event(
                    TxEvent(
                        tx_id=tx_id,
                        event_type="tx.partial_rollback",
                        payload={
                            "compensated_count": len(compensated),
                            "dlq_count": len(dlq_items),
                            "open_dlq_count": len(open_dlq),
                            "discarded_outbox_count": len(discarded),
                        },
                    )
                )
            else:
                tx = self.store.transition_transaction_status(
                    tx_id,
                    allowed_from=(TransactionStatus.ROLLING_BACK,),
                    new_status=TransactionStatus.ROLLED_BACK,
                    error=clean_reason,
                    completed_at=now,
                )
                self.store.append_event(
                    TxEvent(
                        tx_id=tx_id,
                        event_type="tx.rolled_back",
                        payload={
                            "compensated_count": len(compensated),
                            "discarded_outbox_count": len(discarded),
                            "already_dispatched_outbox_count": len(already_dispatched),
                        },
                    )
                )

        return RollbackResult(
            transaction=tx,
            discarded_outbox=discarded,
            already_dispatched_outbox=already_dispatched,
            compensated_steps=compensated,
            dlq_items=dlq_items,
            skipped_steps=skipped,
        )

    async def compensate_late_step(self, tx_id: str, step: Step) -> DeadLetterItem | None:
        """Compensate a mutating step whose upstream call finished after rollback began."""
        if not self._is_compensatable_step(step):
            return None
        if not self.store.claim_step_for_compensation(step.step_id):
            return None
        step.status = StepStatus.COMPENSATING
        try:
            dlq_item = await self._compensate_step(tx_id, step, already_claimed=True)
        finally:
            self._unredacted_comp_args.pop(step.step_id, None)

        if dlq_item is not None:
            tx = self.store.get_transaction(tx_id)
            if tx is not None and tx.status == TransactionStatus.ROLLED_BACK:
                with self.store.transaction():
                    self.store.transition_transaction_status(
                        tx_id,
                        allowed_from=(TransactionStatus.ROLLED_BACK,),
                        new_status=TransactionStatus.PARTIAL_ROLLBACK,
                        error=f"Late in-flight mutation '{step.tool_name}' failed compensation (DLQ {dlq_item.dlq_id})",
                    )
        return dlq_item

    async def retry_dlq_item(
        self,
        dlq_id: str,
        *,
        override_args: Mapping[str, Any] | None = None,
    ) -> DeadLetterItem:
        """Manually replay an OPEN Dead Letter Queue compensation action."""
        item = self.store.get_dlq_item(dlq_id)
        if item is None:
            raise DLQItemNotFoundError(dlq_id)
        if item.status != DLQStatus.OPEN:
            raise TransactionStateError(
                f"Cannot retry DLQ item '{dlq_id}' in status '{item.status.value}'; "
                "only 'open' items can be retried."
            )

        step = self.store.get_step(item.step_id)
        comp_tool = item.compensation_tool
        comp_args: dict[str, Any] = (
            dict(override_args) if override_args is not None else dict(item.compensation_args)
        )

        # If compensation was previously unresolved (e.g. manifest typo fixed later),
        # try re-resolving against the current manifest before giving up.
        if comp_tool == _UNRESOLVED_TOOL and step is not None:
            try:
                resolved_tool, resolved_args = self._resolve_compensation(step)
                comp_tool = resolved_tool
                if override_args is None:
                    comp_args = resolved_args
                item.compensation_tool = comp_tool
                clean_args, _ = self.redactor.redact_dict(comp_args)
                item.compensation_args = clean_args
            except (ValueError, JsonPathError) as exc:
                err_text, _ = self.redactor.redact_text(str(exc))
                item.attempts += 1
                item.last_error = err_text
                item.error_history.append(err_text)
                with self.store.transaction():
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

        if comp_tool == _UNRESOLVED_TOOL:
            err_text = "Compensation tool is unresolved; fix manifest or mark DLQ resolved/ignored."
            item.attempts += 1
            item.last_error = err_text
            item.error_history.append(err_text)
            with self.store.transaction():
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

        # Guard against accidentally sending literal "[REDACTED]" placeholders to upstream.
        if (
            override_args is None
            and self.redactor.policy.enabled
            and _contains_value(comp_args, self.redactor.policy.replacement)
        ):
            err_text = (
                f"Refusing to invoke '{comp_tool}' with redacted placeholder "
                f"{self.redactor.policy.replacement!r}; pass explicit override_args."
            )
            item.attempts += 1
            item.last_error = err_text
            item.error_history.append(err_text)
            with self.store.transaction():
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

        idempotency_key = (
            f"{step.idempotency_key}:compensate" if step is not None else f"{item.dlq_id}:retry"
        )
        item.attempts += 1
        try:
            raw_out = await self.executor.invoke(
                comp_tool,
                dict(comp_args),
                tx_id=item.tx_id,
                idempotency_key=idempotency_key,
            )
        except Exception as exc:
            err_text, _ = self.redactor.redact_text(str(exc))
            item.last_error = err_text
            item.error_history.append(err_text)
            item.status = DLQStatus.OPEN
            with self.store.transaction():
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
        now = utc_now()
        item.status = DLQStatus.RESOLVED
        item.resolved_at = now
        with self.store.transaction():
            self.store.update_dlq_item(item)
            if step is not None:
                step.status = StepStatus.COMPENSATED
                step.compensation_tool = comp_tool
                step.compensation_output = clean_out
                step.compensation_attempts = item.attempts
                self.store.update_step(step)
            self.store.append_event(
                TxEvent(
                    tx_id=item.tx_id,
                    step_id=item.step_id,
                    event_type="dlq.resolved",
                    payload={"dlq_id": item.dlq_id, "compensation_tool": comp_tool},
                )
            )
            self._maybe_finalize_partial_rollback(item.tx_id, resolved_dlq_id=item.dlq_id)

        return item

    def ignore_dlq_item(self, dlq_id: str, *, reason: str | None = None) -> DeadLetterItem:
        """Mark an OPEN DLQ item as IGNORED after operator review."""
        item = self.store.get_dlq_item(dlq_id)
        if item is None:
            raise DLQItemNotFoundError(dlq_id)
        if item.status != DLQStatus.OPEN:
            raise TransactionStateError(
                f"Cannot ignore DLQ item '{dlq_id}' in status '{item.status.value}'; "
                "only 'open' items can be ignored."
            )

        clean_reason = self.redactor.redact_text(reason)[0] if reason else None
        item.status = DLQStatus.IGNORED
        item.resolved_at = utc_now()
        with self.store.transaction():
            self.store.update_dlq_item(item)
            self.store.append_event(
                TxEvent(
                    tx_id=item.tx_id,
                    step_id=item.step_id,
                    event_type="dlq.ignored",
                    payload={"dlq_id": item.dlq_id, "reason": clean_reason},
                )
            )
            self._maybe_finalize_partial_rollback(item.tx_id, resolved_dlq_id=item.dlq_id)
        return item

    def resolve_dlq_item(self, dlq_id: str, *, note: str | None = None) -> DeadLetterItem:
        """Mark an OPEN DLQ item as RESOLVED after manual out-of-band remediation."""
        item = self.store.get_dlq_item(dlq_id)
        if item is None:
            raise DLQItemNotFoundError(dlq_id)
        if item.status != DLQStatus.OPEN:
            raise TransactionStateError(
                f"Cannot resolve DLQ item '{dlq_id}' in status '{item.status.value}'; "
                "only 'open' items can be resolved."
            )

        clean_note = self.redactor.redact_text(note)[0] if note else None
        item.status = DLQStatus.RESOLVED
        item.resolved_at = utc_now()
        step = self.store.get_step(item.step_id)
        with self.store.transaction():
            self.store.update_dlq_item(item)
            if step is not None and step.status != StepStatus.COMPENSATED:
                step.status = StepStatus.COMPENSATED
                self.store.update_step(step)
            self.store.append_event(
                TxEvent(
                    tx_id=item.tx_id,
                    step_id=item.step_id,
                    event_type="dlq.resolved",
                    payload={
                        "dlq_id": item.dlq_id,
                        "manual": True,
                        "note": clean_note,
                    },
                )
            )
            self._maybe_finalize_partial_rollback(item.tx_id, resolved_dlq_id=item.dlq_id)
        return item

    def _maybe_finalize_partial_rollback(self, tx_id: str, *, resolved_dlq_id: str) -> None:
        """Upgrade a PARTIAL_ROLLBACK tx to ROLLED_BACK once all open DLQ items are closed."""
        remaining_open = self.store.list_dlq_items(tx_id=tx_id, status=DLQStatus.OPEN)
        if remaining_open:
            return
        pending_mut = [
            s
            for s in self.store.list_steps(
                tx_id,
                exclude_tiers=(ReversibilityTier.READ_ONLY,),
                statuses=(StepStatus.COMPLETED, StepStatus.COMPENSATING, StepStatus.UNKNOWN),
            )
            if s.tier in _COMPENSATABLE_TIERS
        ]
        if pending_mut:
            return
        tx = self.store.get_transaction(tx_id)
        if tx is None or tx.status != TransactionStatus.PARTIAL_ROLLBACK:
            return
        self.store.transition_transaction_status(
            tx_id,
            allowed_from=(TransactionStatus.PARTIAL_ROLLBACK,),
            new_status=TransactionStatus.ROLLED_BACK,
            error=None,
            completed_at=utc_now(),
        )
        self.store.append_event(
            TxEvent(
                tx_id=tx_id,
                event_type="tx.rolled_back",
                payload={"resolved_via_dlq": resolved_dlq_id},
            )
        )

    def _discard_outbox(self, tx_id: str) -> tuple[list[OutboxItem], list[OutboxItem]]:
        discarded: list[OutboxItem] = []
        already_dispatched: list[OutboxItem] = []
        items = self.store.list_outbox_items(tx_id)
        if not items:
            return discarded, already_dispatched

        to_discard: list[OutboxItem] = []
        for item in items:
            if item.status in (OutboxStatus.STAGED, OutboxStatus.FAILED):
                to_discard.append(item)
            elif item.status == OutboxStatus.DISPATCHED:
                already_dispatched.append(item)

        if to_discard:
            now = utc_now()
            with self.store.transaction():
                for item in to_discard:
                    item.status = OutboxStatus.DISCARDED
                    self.store.update_outbox_item(item)
                    step = self.store.get_step(item.step_id)
                    if step is not None and step.status in (StepStatus.STAGED, StepStatus.FAILED):
                        step.status = StepStatus.DISCARDED
                        step.completed_at = step.completed_at or now
                        self.store.update_step(step)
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

        return discarded, already_dispatched

    @staticmethod
    def _is_compensatable_step(step: Step) -> bool:
        return step.tier in _COMPENSATABLE_TIERS and step.status == StepStatus.COMPLETED

    def _resolve_compensation(self, step: Step) -> tuple[str, dict[str, Any]]:
        # Prefer in-memory unredacted compensation args when available (same-process rollback),
        # so WAL stays redacted while upstream receives real arguments.
        unredacted = self._unredacted_comp_args.get(step.step_id)
        if step.compensation_tool and unredacted is not None:
            return step.compensation_tool, dict(unredacted)

        if step.compensation_tool and step.compensation_args is not None:
            if self.redactor.policy.enabled and any(
                p.startswith("$.compensation") for p in step.redacted_paths
            ):
                redacted = [p for p in step.redacted_paths if p.startswith("$.compensation")]
                raise ValueError(
                    f"Cannot execute compensation '{step.compensation_tool}' for step "
                    f"{step.step_index}: arguments were redacted in WAL at {', '.join(redacted)}."
                )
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
        if (
            self.redactor.policy.enabled
            and step.redacted_paths
            and _contains_value(mapped, self.redactor.policy.replacement)
        ):
            raise ValueError(
                f"Cannot execute compensation '{policy.compensate_with}' for step "
                f"{step.step_index}: mapped arguments contain redacted WAL placeholder "
                f"{self.redactor.policy.replacement!r}."
            )
        return policy.compensate_with, mapped

    async def _enqueue_unresolved_step_dlq(self, step: Step) -> DeadLetterItem:
        comp_tool = step.compensation_tool or _UNRESOLVED_TOOL
        comp_args = dict(step.compensation_args or {})
        if comp_tool == _UNRESOLVED_TOOL:
            policy = self.manifest.resolve_tool(step.tool_name)
            if policy is not None and policy.compensate_with:
                comp_tool = policy.compensate_with
        reason = (
            step.error
            or f"Step '{step.tool_name}' ended in status '{step.status.value}' and requires manual reconciliation."
        )
        return await self._enqueue_dlq(
            step=step,
            comp_tool=comp_tool,
            comp_args=comp_args,
            attempts=max(step.compensation_attempts, 1),
            error_history=[reason],
        )

    async def _compensate_step(
        self,
        tx_id: str,
        step: Step,
        *,
        already_claimed: bool = False,
    ) -> DeadLetterItem | None:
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
                comp_tool=step.compensation_tool or _UNRESOLVED_TOOL,
                comp_args=step.compensation_args or {},
                attempts=step.compensation_attempts,
                error_history=[err_text],
            )

        clean_comp_args, _ = self.redactor.redact_dict(comp_args)
        metadata_changed = (
            step.compensation_tool != comp_tool or step.compensation_args != clean_comp_args
        )
        step.compensation_tool = comp_tool
        step.compensation_args = clean_comp_args
        step.status = StepStatus.COMPENSATING
        if not already_claimed or metadata_changed:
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
                with self.store.transaction():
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
                with self.store.transaction():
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
        with self.store.transaction():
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
            try:
                result = self.alert_handler(item)
                if inspect.isawaitable(result):
                    await result
            except Exception:
                # Alert webhook failures must NEVER abort the remaining LIFO rollback steps.
                logger.exception("DLQ alert_handler raised an exception for %s", item.dlq_id)
