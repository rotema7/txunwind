"""Core Saga execution engine: WAL logging, pre-state capture, Outbox staging, and commit."""

from __future__ import annotations

import asyncio
import copy
from typing import TYPE_CHECKING, Any

from txunwind.engine.guardrails import check_guardrails
from txunwind.engine.rollback import RollbackEngine, SleepFn
from txunwind.errors import (
    CommitError,
    IdempotencyConflictError,
    JsonPathError,
    PreFetchError,
    RedactionPolicyError,
    ToolExecutionError,
    TransactionNotFoundError,
    TransactionStateError,
    UnclassifiedToolError,
)
from txunwind.idempotency import (
    canonical_json,
    compute_fingerprint_from_canonical,
    compute_idempotency_key,
    compute_idempotency_key_from_canonical,
)
from txunwind.jsonpath import resolve_arg_mapping
from txunwind.models import (
    CommitResult,
    DeadLetterItem,
    DedupePolicy,
    ExecutionMode,
    OutboxItem,
    OutboxStatus,
    ReversibilityTier,
    RollbackResult,
    SagaManifest,
    Step,
    StepStatus,
    ToolCallResult,
    ToolPolicy,
    Transaction,
    TransactionDiff,
    TransactionLimits,
    TransactionMode,
    TransactionStatus,
    TxEvent,
    UnclassifiedToolPolicy,
    new_id,
    utc_now,
)
from txunwind.redaction import Redactor

if TYPE_CHECKING:
    from collections.abc import Mapping

    from txunwind.engine.executor import AlertHandler, ToolExecutor
    from txunwind.store.base import WALStore

_MAX_MEMORY_CACHE_ENTRIES = 1024


def _copy_args_for_invoke(raw_args: dict[str, Any], *, deep: bool) -> dict[str, Any]:
    if not deep:
        return dict(raw_args)
    if any(isinstance(v, (dict, list, set)) for v in raw_args.values()):
        return copy.deepcopy(raw_args)
    return dict(raw_args)


class SagaEngine:
    """Orchestrates transactional agent tool calls backed by a WAL, Outbox, and LIFO rollback."""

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
        # In-memory caches scoped to this engine instance (never persisted plaintext to WAL):
        # - _unredacted_comp_args lets same-process rollback pass real tokens while WAL stays redacted.
        # - _raw_outputs lets return_cached dedupe return identical output to the first call.
        self._unredacted_comp_args: dict[str, dict[str, Any]] = {}
        self._raw_outputs: dict[str, dict[str, Any]] = {}
        self._tx_step_ids: dict[str, list[str]] = {}
        self._inflight_events: dict[str, asyncio.Event] = {}
        self.rollback_engine = RollbackEngine(
            store=store,
            manifest=manifest,
            executor=executor,
            alert_handler=alert_handler,
            sleep_fn=sleep_fn,
            unredacted_comp_args=self._unredacted_comp_args,
        )

    def _remember_step_cache(
        self,
        tx_id: str,
        step_id: str,
        *,
        raw_output: dict[str, Any] | None = None,
        comp_args: dict[str, Any] | None = None,
    ) -> None:
        if len(self._raw_outputs) >= _MAX_MEMORY_CACHE_ENTRIES:
            self._raw_outputs.clear()
        if len(self._unredacted_comp_args) >= _MAX_MEMORY_CACHE_ENTRIES:
            self._unredacted_comp_args.clear()
        if raw_output is not None:
            self._raw_outputs[step_id] = raw_output
        if comp_args is not None:
            self._unredacted_comp_args[step_id] = comp_args
        self._tx_step_ids.setdefault(tx_id, []).append(step_id)

    def _clear_tx_caches(self, tx_id: str) -> None:
        for step_id in self._tx_step_ids.pop(tx_id, ()):
            self._raw_outputs.pop(step_id, None)
            self._unredacted_comp_args.pop(step_id, None)

    def begin(
        self,
        *,
        mode: TransactionMode = TransactionMode.NORMAL,
        session_id: str | None = None,
        label: str | None = None,
        limits: TransactionLimits | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> Transaction:
        """Start a new transaction and record it in the WAL."""
        clean_meta, _ = self.redactor.redact_dict(metadata or {})
        clean_label = self.redactor.redact_text(label)[0] if label else None
        tx = Transaction(
            mode=mode,
            session_id=session_id,
            label=clean_label,
            limits=limits or self.manifest.defaults.model_copy(deep=True),
            metadata=clean_meta,
        )
        with self.store.transaction():
            self.store.create_transaction(tx)
            self.store.append_event(
                TxEvent(
                    tx_id=tx.tx_id,
                    event_type="tx.started",
                    payload={
                        "mode": tx.mode.value,
                        "label": tx.label,
                        "session_id": tx.session_id,
                    },
                )
            )
        return tx

    def get_transaction(self, tx_id: str) -> Transaction:
        """Fetch a transaction or raise TransactionNotFoundError."""
        tx = self.store.get_transaction(tx_id)
        if tx is None:
            raise TransactionNotFoundError(tx_id)
        return tx

    def resolve_policy(self, tool_name: str) -> ToolPolicy:
        """Resolve the ToolPolicy for a tool name according to the manifest and unclassified_policy."""
        policy = self.manifest.resolve_tool(tool_name)
        if policy is not None:
            return policy

        if self.manifest.unclassified_policy == UnclassifiedToolPolicy.DENY:
            raise UnclassifiedToolError(tool_name)
        if self.manifest.unclassified_policy == UnclassifiedToolPolicy.DEFER_IRREVERSIBLE:
            return ToolPolicy(
                tier=ReversibilityTier.IRREVERSIBLE,
                execution_mode=ExecutionMode.DEFER_UNTIL_COMMIT,
            )
        return ToolPolicy(
            tier=ReversibilityTier.READ_ONLY,
            execution_mode=ExecutionMode.IMMEDIATE,
        )

    async def call_tool(
        self,
        tx_id: str,
        tool_name: str,
        args: Mapping[str, Any] | None = None,
        *,
        step_key: str | None = None,
    ) -> ToolCallResult:
        """Intercept and execute (or stage) a tool call inside an active transaction."""
        raw_args = dict(args or {})
        policy = self.resolve_policy(tool_name)

        # Serialize args once for hashing and redact inputs before entering WAL transaction.
        canonical_args = canonical_json(raw_args)
        fingerprint = compute_fingerprint_from_canonical(tx_id, tool_name, canonical_args)
        explicit_idem_key: str | None = None
        if step_key is not None:
            explicit_idem_key = compute_idempotency_key(
                tx_id, 0, tool_name, raw_args, step_key=step_key
            )

        redacted_input, redacted_paths = self.redactor.redact_dict(raw_args, path="$.input")
        is_mutation = policy.tier != ReversibilityTier.READ_ONLY
        is_deferred_irreversible = (
            policy.tier == ReversibilityTier.IRREVERSIBLE
            and policy.execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
        )

        # Atomic admission: status check + idempotency/dedupe check + guardrail check +
        # step reservation + initial WAL write (or Outbox staging) in ONE SQLite transaction.
        cached_result: ToolCallResult | None = None
        wait_inflight_step_id: str | None = None
        redaction_block_paths: list[str] | None = None
        staged_result: ToolCallResult | None = None
        step: Step | None = None

        with self.store.transaction():
            tx = self.get_transaction(tx_id)
            if tx.status != TransactionStatus.ACTIVE:
                raise TransactionStateError(
                    f"Cannot execute tool '{tool_name}' on transaction '{tx_id}' in status "
                    f"'{tx.status.value}'."
                )

            reused_step: Step | None = None

            # 1. Explicit caller step_key idempotency check.
            if explicit_idem_key is not None:
                existing = self.store.find_step_by_idempotency_key(tx_id, explicit_idem_key)
                if existing is not None:
                    if existing.call_fingerprint != fingerprint:
                        raise IdempotencyConflictError(tx_id, tool_name, fingerprint)
                    if existing.status in (StepStatus.COMPLETED, StepStatus.STAGED):
                        cached_result = self._cached_result(existing)
                    elif existing.status == StepStatus.FAILED:
                        # Reuse the failed step row on retry without leaking step_count/IntegrityError.
                        reused_step = existing
                    else:
                        raise IdempotencyConflictError(tx_id, tool_name, fingerprint)

            # 2. Within-transaction duplicate/loop detection by call_fingerprint (incl. in-flight).
            if (
                cached_result is None
                and reused_step is None
                and policy.dedupe_within_tx != DedupePolicy.NONE
            ):
                prior = self.store.find_step_by_fingerprint(
                    tx_id, fingerprint, include_inflight=True
                )
                if prior is not None:
                    if prior.status in (StepStatus.COMPLETED, StepStatus.STAGED):
                        if policy.dedupe_within_tx == DedupePolicy.RETURN_CACHED:
                            self.store.append_event(
                                TxEvent(
                                    tx_id=tx_id,
                                    step_id=prior.step_id,
                                    event_type="step.deduped",
                                    payload={
                                        "tool_name": tool_name,
                                        "fingerprint": fingerprint[:16],
                                    },
                                )
                            )
                            cached_result = self._cached_result(prior)
                        else:
                            raise IdempotencyConflictError(tx_id, tool_name, fingerprint)
                    else:
                        # Matching call is currently in-flight (PENDING/PRE_FETCHING/EXECUTING).
                        if policy.dedupe_within_tx == DedupePolicy.RETURN_CACHED:
                            wait_inflight_step_id = prior.step_id
                        else:
                            raise IdempotencyConflictError(tx_id, tool_name, fingerprint)

            if cached_result is None and wait_inflight_step_id is None:
                # 3. Enforce guardrail limits (only query COUNT(*) for deferred irreversible tools).
                staged_count = 0
                if is_deferred_irreversible and tx.limits.max_staged_outbox is not None:
                    staged_count = self.store.count_outbox_items(tx_id, status=OutboxStatus.STAGED)
                if reused_step is not None:
                    # Retrying a failed step_key reuses its already-reserved step/mutation slot;
                    # still enforce timeout and staged outbox limits.
                    retry_tx = tx.model_copy(
                        update={
                            "limits": tx.limits.model_copy(
                                update={"max_steps": None, "max_mutations": None}
                            )
                        }
                    )
                    check_guardrails(retry_tx, policy, staged_outbox_count=staged_count)
                else:
                    check_guardrails(tx, policy, staged_outbox_count=staged_count)

                # 4. Reserve monotonic step index atomically (skipped when retrying a failed step_key).
                if reused_step is not None:
                    step_index = reused_step.step_index
                    idempotency_key = reused_step.idempotency_key
                else:
                    step_index = self.store.reserve_step_index(
                        tx_id,
                        is_mutation=is_mutation,
                        max_steps=tx.limits.max_steps,
                        max_mutations=tx.limits.max_mutations if is_mutation else None,
                    )
                    if explicit_idem_key is not None:
                        idempotency_key = explicit_idem_key
                    else:
                        idempotency_key = compute_idempotency_key_from_canonical(
                            tx_id, step_index, tool_name, canonical_args
                        )

                # 5. Branch A: Deferred Outbox staging for irreversible tools (single atomic tx).
                if is_deferred_irreversible:
                    if self.manifest.redaction.block_outbox_if_redacted and redacted_paths:
                        self._record_redaction_blocked_step(
                            tx_id=tx_id,
                            step_index=step_index,
                            tool_name=tool_name,
                            policy=policy,
                            redacted_input=redacted_input,
                            redacted_paths=redacted_paths,
                            idempotency_key=idempotency_key,
                            fingerprint=fingerprint,
                            reused_step=reused_step,
                        )
                        redaction_block_paths = list(redacted_paths)
                    else:
                        staged_result = self._stage_irreversible_in_tx(
                            tx_id=tx_id,
                            step_index=step_index,
                            tool_name=tool_name,
                            policy=policy,
                            raw_args=raw_args,
                            redacted_input=redacted_input,
                            redacted_paths=redacted_paths,
                            idempotency_key=idempotency_key,
                            fingerprint=fingerprint,
                            reused_step=reused_step,
                        )
                else:
                    # 6. Branch B: Write WAL entry directly in PRE_FETCHING or EXECUTING.
                    initial_status = (
                        StepStatus.PRE_FETCHING
                        if policy.pre_fetch is not None
                        else StepStatus.EXECUTING
                    )
                    if reused_step is not None:
                        reused_step.status = initial_status
                        reused_step.error = None
                        reused_step.output = None
                        reused_step.pre_state = None
                        reused_step.compensation_tool = None
                        reused_step.compensation_args = None
                        reused_step.compensation_output = None
                        reused_step.redacted_paths = list(redacted_paths)
                        reused_step.started_at = utc_now()
                        reused_step.completed_at = None
                        step = self.store.update_step(reused_step)
                    else:
                        step = self.store.create_step(
                            Step(
                                tx_id=tx_id,
                                step_index=step_index,
                                tool_name=tool_name,
                                tier=policy.tier,
                                status=initial_status,
                                idempotency_key=idempotency_key,
                                call_fingerprint=fingerprint,
                                input_args=redacted_input,
                                redacted_paths=list(redacted_paths),
                            )
                        )
                    self._inflight_events[step.step_id] = asyncio.Event()

        if cached_result is not None:
            return cached_result
        if redaction_block_paths is not None:
            raise RedactionPolicyError(tool_name, redaction_block_paths)
        if staged_result is not None:
            return staged_result
        if wait_inflight_step_id is not None:
            return await self._await_inflight_dedupe(
                tx_id, tool_name, fingerprint, wait_inflight_step_id
            )

        assert step is not None
        try:
            # Optional Pre-State Capture for UPDATE operations.
            raw_pre_state: dict[str, Any] | None = None
            if policy.pre_fetch is not None:
                raw_pre_state = await self._run_pre_fetch(
                    step=step,
                    policy=policy,
                    raw_args=raw_args,
                )

            # Execute upstream tool (defensive copy prevents tool mutating nested raw_args).
            invoke_args = _copy_args_for_invoke(
                raw_args,
                deep=policy.tier in (ReversibilityTier.REVERSIBLE, ReversibilityTier.COMPENSATABLE),
            )
            try:
                raw_output = await self.executor.invoke(
                    tool_name,
                    invoke_args,
                    tx_id=tx_id,
                    idempotency_key=step.idempotency_key,
                )
            except Exception as exc:
                err_text, _ = self.redactor.redact_text(str(exc))
                step.status = StepStatus.FAILED
                step.error = err_text
                step.completed_at = utc_now()
                with self.store.transaction():
                    self.store.update_step(step)
                    self.store.append_event(
                        TxEvent(
                            tx_id=tx_id,
                            step_id=step.step_id,
                            event_type="step.failed",
                            payload={
                                "step_index": step.step_index,
                                "tool_name": tool_name,
                                "error": err_text,
                            },
                        )
                    )
                raise ToolExecutionError(tool_name, err_text, cause=exc) from exc

            clean_output, out_redacted = self.redactor.redact_dict(raw_output, path="$.output")
            step.output = clean_output
            step.redacted_paths.extend(out_redacted)

            # Pre-compute compensation payload for reversible/compensatable tools.
            comp_mapping_err: str | None = None
            raw_comp_args: dict[str, Any] | None = None
            if (
                policy.tier in (ReversibilityTier.REVERSIBLE, ReversibilityTier.COMPENSATABLE)
                and policy.compensate_with
            ):
                step.compensation_tool = policy.compensate_with
                try:
                    comp_context: dict[str, Any] = {
                        "input": raw_args,
                        "output": raw_output,
                        "pre_state": raw_pre_state or {},
                    }
                    comp_args = resolve_arg_mapping(policy.arg_mapping, comp_context)
                    raw_comp_args = dict(comp_args)
                    clean_comp_args, comp_redacted = self.redactor.redact_dict(
                        comp_args, path="$.compensation"
                    )
                    step.compensation_args = clean_comp_args
                    step.redacted_paths.extend(comp_redacted)
                except JsonPathError as exc:
                    comp_mapping_err, _ = self.redactor.redact_text(str(exc))

            self._remember_step_cache(
                tx_id,
                step.step_id,
                raw_output=raw_output,
                comp_args=raw_comp_args,
            )

            step.status = StepStatus.COMPLETED
            step.completed_at = utc_now()
            rolled_back_midflight = False
            with self.store.transaction():
                tx_now = self.get_transaction(tx_id)
                rolled_back_midflight = tx_now.status in (
                    TransactionStatus.ROLLING_BACK,
                    TransactionStatus.ROLLED_BACK,
                    TransactionStatus.PARTIAL_ROLLBACK,
                )
                if comp_mapping_err is not None:
                    self.store.append_event(
                        TxEvent(
                            tx_id=tx_id,
                            step_id=step.step_id,
                            event_type="step.compensation_mapping_warning",
                            payload={"tool_name": tool_name, "error": comp_mapping_err},
                        )
                    )
                self.store.update_step(step)
                self.store.append_event(
                    TxEvent(
                        tx_id=tx_id,
                        step_id=step.step_id,
                        event_type="step.completed",
                        payload={
                            "step_index": step.step_index,
                            "tool_name": tool_name,
                            "tier": policy.tier.value,
                            "has_pre_state": step.pre_state is not None,
                        },
                    )
                )

            if rolled_back_midflight:
                if policy.tier in (ReversibilityTier.REVERSIBLE, ReversibilityTier.COMPENSATABLE):
                    await self.rollback_engine.compensate_late_step(tx_id, step)
                raise TransactionStateError(
                    f"Transaction '{tx_id}' was rolled back while tool '{tool_name}' was in flight."
                )

            return ToolCallResult(step=step, output=raw_output, staged=False)
        finally:
            evt = self._inflight_events.pop(step.step_id, None)
            if evt is not None:
                evt.set()

    async def _await_inflight_dedupe(
        self,
        tx_id: str,
        tool_name: str,
        fingerprint: str,
        step_id: str,
    ) -> ToolCallResult:
        evt = self._inflight_events.get(step_id)
        if evt is None:
            raise IdempotencyConflictError(tx_id, tool_name, fingerprint)
        await evt.wait()
        prior = self.store.get_step(step_id)
        if prior is not None and prior.status in (StepStatus.COMPLETED, StepStatus.STAGED):
            self.store.append_event(
                TxEvent(
                    tx_id=tx_id,
                    step_id=prior.step_id,
                    event_type="step.deduped",
                    payload={"tool_name": tool_name, "fingerprint": fingerprint[:16]},
                )
            )
            return self._cached_result(prior)
        if prior is not None and prior.status == StepStatus.FAILED:
            raise ToolExecutionError(tool_name, prior.error or "In-flight duplicate call failed.")
        raise IdempotencyConflictError(tx_id, tool_name, fingerprint)

    def pause_for_approval(self, tx_id: str) -> Transaction:
        """Move an ACTIVE transaction to AWAITING_APPROVAL for dry-run inspection before commit."""
        with self.store.transaction():
            tx = self.store.transition_transaction_status(
                tx_id,
                allowed_from=(TransactionStatus.ACTIVE,),
                new_status=TransactionStatus.AWAITING_APPROVAL,
            )
            self.store.append_event(
                TxEvent(tx_id=tx_id, event_type="tx.awaiting_approval", payload={})
            )
        return tx

    def resume(self, tx_id: str) -> Transaction:
        """Move an AWAITING_APPROVAL transaction back to ACTIVE to continue executing steps."""
        with self.store.transaction():
            tx = self.store.transition_transaction_status(
                tx_id,
                allowed_from=(TransactionStatus.AWAITING_APPROVAL,),
                new_status=TransactionStatus.ACTIVE,
            )
            self.store.append_event(TxEvent(tx_id=tx_id, event_type="tx.resumed", payload={}))
        return tx

    async def commit(self, tx_id: str, *, retry_failed: bool = False) -> CommitResult:
        """Flush staged Outbox items in FIFO order and finalize the transaction."""
        allowed = {TransactionStatus.ACTIVE, TransactionStatus.AWAITING_APPROVAL}
        if retry_failed:
            allowed.add(TransactionStatus.COMMIT_FAILED)

        with self.store.transaction():
            tx = self.store.transition_transaction_status(
                tx_id,
                allowed_from=allowed,
                new_status=TransactionStatus.COMMITTING,
                error=None,
            )
            self.store.append_event(
                TxEvent(
                    tx_id=tx_id,
                    event_type="tx.committing",
                    payload={"retry_failed": retry_failed},
                )
            )

        target_statuses = {OutboxStatus.STAGED}
        if retry_failed:
            target_statuses.add(OutboxStatus.FAILED)

        pending_items = [
            item for item in self.store.list_outbox_items(tx_id) if item.status in target_statuses
        ]

        dispatched: list[OutboxItem] = []
        failed: list[OutboxItem] = []

        for item in pending_items:
            item.status = OutboxStatus.DISPATCHING
            item.attempts += 1
            self.store.update_outbox_item(item)
            try:
                raw_out = await self.executor.invoke(
                    item.tool_name,
                    dict(item.args),
                    tx_id=tx_id,
                    idempotency_key=f"{item.outbox_id}:flush",
                )
            except Exception as exc:
                err_text, _ = self.redactor.redact_text(str(exc))
                item.status = OutboxStatus.FAILED
                item.error = err_text
                with self.store.transaction():
                    self.store.update_outbox_item(item)
                    step = self.store.get_step(item.step_id)
                    if step is not None:
                        step.status = StepStatus.FAILED
                        step.error = err_text
                        self.store.update_step(step)
                    self.store.append_event(
                        TxEvent(
                            tx_id=tx_id,
                            step_id=item.step_id,
                            event_type="outbox.failed",
                            payload={
                                "outbox_id": item.outbox_id,
                                "tool_name": item.tool_name,
                                "error": err_text,
                            },
                        )
                    )
                failed.append(item)
            else:
                clean_out, _ = self.redactor.redact_dict(raw_out)
                now = utc_now()
                item.status = OutboxStatus.DISPATCHED
                item.execution_output = clean_out
                item.error = None
                item.flushed_at = now
                with self.store.transaction():
                    self.store.update_outbox_item(item)
                    step = self.store.get_step(item.step_id)
                    if step is not None:
                        step.status = StepStatus.COMPLETED
                        step.output = clean_out
                        step.error = None
                        step.completed_at = now
                        self.store.update_step(step)
                    self.store.append_event(
                        TxEvent(
                            tx_id=tx_id,
                            step_id=item.step_id,
                            event_type="outbox.dispatched",
                            payload={
                                "outbox_id": item.outbox_id,
                                "receipt_id": item.receipt_id,
                                "tool_name": item.tool_name,
                            },
                        )
                    )
                dispatched.append(item)

        if failed:
            err_msg = (
                f"Outbox flush partially failed: {len(dispatched)} dispatched, {len(failed)} failed"
            )
            with self.store.transaction():
                tx = self.store.transition_transaction_status(
                    tx_id,
                    allowed_from=(TransactionStatus.COMMITTING,),
                    new_status=TransactionStatus.COMMIT_FAILED,
                    error=err_msg,
                )
                self.store.append_event(
                    TxEvent(
                        tx_id=tx_id,
                        event_type="tx.commit_failed",
                        payload={
                            "dispatched_count": len(dispatched),
                            "failed_count": len(failed),
                        },
                    )
                )
            raise CommitError(
                tx_id=tx_id,
                dispatched_ids=[i.outbox_id for i in dispatched],
                failed_ids=[i.outbox_id for i in failed],
            )

        with self.store.transaction():
            tx = self.store.transition_transaction_status(
                tx_id,
                allowed_from=(TransactionStatus.COMMITTING,),
                new_status=TransactionStatus.COMMITTED,
                error=None,
                completed_at=utc_now(),
            )
            self.store.append_event(
                TxEvent(
                    tx_id=tx_id,
                    event_type="tx.committed",
                    payload={"dispatched_outbox_count": len(dispatched)},
                )
            )
        self._clear_tx_caches(tx_id)
        return CommitResult(transaction=tx, dispatched=dispatched, failed=failed)

    async def rollback(
        self,
        tx_id: str,
        *,
        reason: str | None = None,
        idempotent: bool = False,
    ) -> RollbackResult:
        """Trigger Outbox discard and LIFO compensation rollback."""
        try:
            return await self.rollback_engine.rollback(tx_id, reason=reason, idempotent=idempotent)
        finally:
            self._clear_tx_caches(tx_id)

    async def retry_dlq_item(
        self,
        dlq_id: str,
        *,
        override_args: Mapping[str, Any] | None = None,
    ) -> DeadLetterItem:
        """Retry an OPEN DLQ item via the RollbackEngine."""
        return await self.rollback_engine.retry_dlq_item(dlq_id, override_args=override_args)

    def ignore_dlq_item(self, dlq_id: str, *, reason: str | None = None) -> DeadLetterItem:
        """Mark an OPEN DLQ item as IGNORED."""
        return self.rollback_engine.ignore_dlq_item(dlq_id, reason=reason)

    def resolve_dlq_item(self, dlq_id: str, *, note: str | None = None) -> DeadLetterItem:
        """Mark an OPEN DLQ item as manually RESOLVED."""
        return self.rollback_engine.resolve_dlq_item(dlq_id, note=note)

    def diff(self, tx_id: str) -> TransactionDiff:
        """Build a structured diff of executed mutations and staged Outbox actions."""
        tx = self.get_transaction(tx_id)
        # Count READ_ONLY steps in SQL without deserializing their potentially large payloads.
        read_only_count = self.store.count_steps(tx_id, tier=ReversibilityTier.READ_ONLY)
        steps = self.store.list_steps(
            tx_id,
            reverse=False,
            exclude_tiers=(ReversibilityTier.READ_ONLY,),
        )
        outbox = self.store.list_outbox_items(tx_id, status=OutboxStatus.STAGED)

        mutations = [
            s
            for s in steps
            if s.tier in (ReversibilityTier.REVERSIBLE, ReversibilityTier.COMPENSATABLE)
            and s.status
            in (StepStatus.COMPLETED, StepStatus.COMPENSATED, StepStatus.COMPENSATION_FAILED)
        ]
        immediate_irreversible = [
            s
            for s in steps
            if s.tier == ReversibilityTier.IRREVERSIBLE and s.status == StepStatus.COMPLETED
        ]
        failed_steps = [s for s in steps if s.status in (StepStatus.FAILED, StepStatus.UNKNOWN)]

        return TransactionDiff(
            transaction=tx,
            mutations=mutations,
            immediate_irreversible=immediate_irreversible,
            staged_outbox=outbox,
            read_only_count=read_only_count,
            failed_steps=failed_steps,
        )

    def _record_redaction_blocked_step(
        self,
        *,
        tx_id: str,
        step_index: int,
        tool_name: str,
        policy: ToolPolicy,
        redacted_input: dict[str, Any],
        redacted_paths: list[str],
        idempotency_key: str,
        fingerprint: str,
        reused_step: Step | None,
    ) -> Step:
        err_msg = "Blocked staging irreversible outbox action containing redacted secret(s)."
        if reused_step is not None:
            reused_step.status = StepStatus.FAILED
            reused_step.error = err_msg
            reused_step.redacted_paths = list(redacted_paths)
            reused_step.completed_at = utc_now()
            failed_step = self.store.update_step(reused_step)
        else:
            failed_step = self.store.create_step(
                Step(
                    tx_id=tx_id,
                    step_index=step_index,
                    tool_name=tool_name,
                    tier=policy.tier,
                    status=StepStatus.FAILED,
                    idempotency_key=idempotency_key,
                    call_fingerprint=fingerprint,
                    input_args=redacted_input,
                    error=err_msg,
                    redacted_paths=list(redacted_paths),
                    completed_at=utc_now(),
                )
            )
        self.store.append_event(
            TxEvent(
                tx_id=tx_id,
                step_id=failed_step.step_id,
                event_type="outbox.blocked_redaction",
                payload={"tool_name": tool_name, "redacted_paths": redacted_paths},
            )
        )
        return failed_step

    def _stage_irreversible_in_tx(
        self,
        *,
        tx_id: str,
        step_index: int,
        tool_name: str,
        policy: ToolPolicy,
        raw_args: dict[str, Any],
        redacted_input: dict[str, Any],
        redacted_paths: list[str],
        idempotency_key: str,
        fingerprint: str,
        reused_step: Step | None,
    ) -> ToolCallResult:
        receipt_id = new_id("stg")
        receipt: dict[str, Any] = {
            "status": "staged_for_commit",
            "receipt_id": receipt_id,
            "tx_id": tx_id,
            "tool": tool_name,
            "deferred": True,
            "message": (
                f"Action '{tool_name}' staged in transactional Outbox; "
                "will execute upon transaction commit."
            ),
        }
        if policy.synthetic_receipt_template:
            receipt.update(policy.synthetic_receipt_template)
            receipt["receipt_id"] = receipt_id
            receipt["status"] = receipt.get("status", "staged_for_commit")

        now = utc_now()
        if reused_step is not None:
            reused_step.status = StepStatus.STAGED
            reused_step.output = receipt
            reused_step.error = None
            reused_step.redacted_paths = list(redacted_paths)
            reused_step.completed_at = now
            step = self.store.update_step(reused_step)
        else:
            step = self.store.create_step(
                Step(
                    tx_id=tx_id,
                    step_index=step_index,
                    tool_name=tool_name,
                    tier=policy.tier,
                    status=StepStatus.STAGED,
                    idempotency_key=idempotency_key,
                    call_fingerprint=fingerprint,
                    input_args=redacted_input,
                    output=receipt,
                    redacted_paths=list(redacted_paths),
                    completed_at=now,
                )
            )
        outbox_args = redacted_input if self.manifest.redaction.enabled else dict(raw_args)
        outbox_item = self.store.create_outbox_item(
            OutboxItem(
                receipt_id=receipt_id,
                tx_id=tx_id,
                step_id=step.step_id,
                step_index=step_index,
                tool_name=tool_name,
                args=outbox_args,
                status=OutboxStatus.STAGED,
                synthetic_receipt=receipt,
            )
        )
        self.store.append_event(
            TxEvent(
                tx_id=tx_id,
                step_id=step.step_id,
                event_type="outbox.staged",
                payload={
                    "outbox_id": outbox_item.outbox_id,
                    "receipt_id": receipt_id,
                    "step_index": step_index,
                    "tool_name": tool_name,
                },
            )
        )
        return ToolCallResult(
            step=step,
            output=receipt,
            staged=True,
            receipt_id=receipt_id,
        )

    async def _run_pre_fetch(
        self,
        *,
        step: Step,
        policy: ToolPolicy,
        raw_args: dict[str, Any],
    ) -> dict[str, Any] | None:
        assert policy.pre_fetch is not None
        pre_spec = policy.pre_fetch

        try:
            pre_args = resolve_arg_mapping(pre_spec.arg_mapping, {"input": raw_args})
            raw_pre_state = await self.executor.invoke(
                pre_spec.tool,
                pre_args,
                tx_id=step.tx_id,
                idempotency_key=f"{step.idempotency_key}:prefetch",
            )
        except Exception as exc:
            err_text, _ = self.redactor.redact_text(str(exc))
            with self.store.transaction():
                self.store.append_event(
                    TxEvent(
                        tx_id=step.tx_id,
                        step_id=step.step_id,
                        event_type="step.prefetch_failed",
                        payload={
                            "tool_name": step.tool_name,
                            "pre_fetch_tool": pre_spec.tool,
                            "on_failure": pre_spec.on_failure,
                            "error": err_text,
                        },
                    )
                )
                if pre_spec.on_failure == "abort":
                    step.status = StepStatus.FAILED
                    step.error = f"Pre-fetch '{pre_spec.tool}' failed: {err_text}"
                    step.completed_at = utc_now()
                    self.store.update_step(step)
                else:
                    tx_now = self.get_transaction(step.tx_id)
                    if tx_now.status != TransactionStatus.ACTIVE:
                        step.status = StepStatus.FAILED
                        step.error = (
                            f"Transaction transitioned to '{tx_now.status.value}' during pre-fetch"
                        )
                        step.completed_at = utc_now()
                        self.store.update_step(step)
                    else:
                        step.status = StepStatus.EXECUTING
                        self.store.update_step(step)
            if pre_spec.on_failure == "abort":
                raise PreFetchError(step.tool_name, pre_spec.tool, exc) from exc
            if step.status == StepStatus.FAILED:
                raise TransactionStateError(
                    f"Cannot execute tool '{step.tool_name}' on transaction '{step.tx_id}': "
                    f"{step.error}"
                ) from None
            return None

        clean_pre, pre_redacted = self.redactor.redact_dict(raw_pre_state, path="$.pre_state")
        step.pre_state = clean_pre
        step.redacted_paths.extend(pre_redacted)
        aborted_status: str | None = None

        with self.store.transaction():
            tx_now = self.get_transaction(step.tx_id)
            if tx_now.status != TransactionStatus.ACTIVE:
                aborted_status = tx_now.status.value
                step.status = StepStatus.FAILED
                step.error = (
                    f"Transaction transitioned to '{aborted_status}' during pre-fetch; "
                    "upstream mutation aborted."
                )
                step.completed_at = utc_now()
                self.store.update_step(step)
            else:
                step.status = StepStatus.EXECUTING
                self.store.update_step(step)
                self.store.append_event(
                    TxEvent(
                        tx_id=step.tx_id,
                        step_id=step.step_id,
                        event_type="step.pre_state_captured",
                        payload={"pre_fetch_tool": pre_spec.tool},
                    )
                )

        if aborted_status is not None:
            raise TransactionStateError(
                f"Cannot execute tool '{step.tool_name}' on transaction '{step.tx_id}' "
                f"in status '{aborted_status}'."
            )
        return raw_pre_state

    def _cached_result(self, step: Step) -> ToolCallResult:
        raw_cached = self._raw_outputs.get(step.step_id)
        out = dict(raw_cached) if raw_cached is not None else dict(step.output or {})
        is_staged = step.status == StepStatus.STAGED
        receipt_id = str(out["receipt_id"]) if is_staged and "receipt_id" in out else None
        return ToolCallResult(
            step=step,
            output=out,
            staged=is_staged,
            deduped=True,
            receipt_id=receipt_id,
        )
