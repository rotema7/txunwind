"""Core Saga execution engine: WAL logging, pre-state capture, Outbox staging, and commit."""

from __future__ import annotations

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
from txunwind.idempotency import compute_call_fingerprint, compute_idempotency_key
from txunwind.jsonpath import resolve_arg_mapping
from txunwind.models import (
    CommitResult,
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
        self.rollback_engine = RollbackEngine(
            store=store,
            manifest=manifest,
            executor=executor,
            alert_handler=alert_handler,
            sleep_fn=sleep_fn,
        )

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
        tx = Transaction(
            mode=mode,
            session_id=session_id,
            label=label,
            limits=limits or self.manifest.defaults.model_copy(deep=True),
            metadata=clean_meta,
        )
        self.store.create_transaction(tx)
        self.store.append_event(
            TxEvent(
                tx_id=tx.tx_id,
                event_type="tx.started",
                payload={"mode": tx.mode.value, "label": tx.label, "session_id": tx.session_id},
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
        tx = self.get_transaction(tx_id)
        if tx.status != TransactionStatus.ACTIVE:
            raise TransactionStateError(
                f"Cannot execute tool '{tool_name}' on transaction '{tx_id}' in status "
                f"'{tx.status.value}'."
            )

        policy = self.resolve_policy(tool_name)

        # 1. Explicit caller step_key idempotency check (does not consume a new step_index).
        explicit_idem_key: str | None = None
        if step_key is not None:
            explicit_idem_key = compute_idempotency_key(
                tx_id, 0, f"{tool_name}#{step_key}", raw_args
            )
            existing = self.store.find_step_by_idempotency_key(tx_id, explicit_idem_key)
            if existing is not None and existing.status in (
                StepStatus.COMPLETED,
                StepStatus.STAGED,
            ):
                return self._cached_result(existing)

        # 2. Within-transaction duplicate/loop detection by call_fingerprint.
        fingerprint = compute_call_fingerprint(tx_id, tool_name, raw_args)
        if policy.dedupe_within_tx != DedupePolicy.NONE:
            prior = self.store.find_step_by_fingerprint(tx_id, fingerprint)
            if prior is not None:
                if policy.dedupe_within_tx == DedupePolicy.RETURN_CACHED:
                    self.store.append_event(
                        TxEvent(
                            tx_id=tx_id,
                            step_id=prior.step_id,
                            event_type="step.deduped",
                            payload={"tool_name": tool_name, "fingerprint": fingerprint[:16]},
                        )
                    )
                    return self._cached_result(prior)
                raise IdempotencyConflictError(tx_id, tool_name, fingerprint)

        # 3. Enforce guardrail limits (steps, mutations, staged outbox, timeout).
        staged_items = self.store.list_outbox_items(tx_id, status=OutboxStatus.STAGED)
        check_guardrails(tx, policy, staged_outbox_count=len(staged_items))

        # 4. Redact input arguments before WAL persistence.
        redacted_input, redacted_paths = self.redactor.redact_dict(raw_args, path="$.input")

        # 5. Reserve monotonic step index atomically in WAL.
        is_mutation = policy.tier != ReversibilityTier.READ_ONLY
        step_index = self.store.reserve_step_index(tx_id, is_mutation=is_mutation)
        idempotency_key = explicit_idem_key or compute_idempotency_key(
            tx_id, step_index, tool_name, raw_args
        )

        # 6. Branch A: Deferred Outbox staging for irreversible tools.
        if (
            policy.tier == ReversibilityTier.IRREVERSIBLE
            and policy.execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
        ):
            return self._stage_irreversible(
                tx_id=tx_id,
                step_index=step_index,
                tool_name=tool_name,
                policy=policy,
                raw_args=raw_args,
                redacted_input=redacted_input,
                redacted_paths=redacted_paths,
                idempotency_key=idempotency_key,
                fingerprint=fingerprint,
            )

        # 7. Branch B: Write-Ahead Log PENDING entry -> optional pre_fetch -> execute upstream.
        step = self.store.create_step(
            Step(
                tx_id=tx_id,
                step_index=step_index,
                tool_name=tool_name,
                tier=policy.tier,
                status=StepStatus.PENDING,
                idempotency_key=idempotency_key,
                call_fingerprint=fingerprint,
                input_args=redacted_input,
                redacted_paths=list(redacted_paths),
            )
        )

        # Optional Pre-State Capture for UPDATE operations.
        raw_pre_state: dict[str, Any] | None = None
        if policy.pre_fetch is not None:
            raw_pre_state = await self._run_pre_fetch(
                step=step,
                policy=policy,
                raw_args=raw_args,
            )

        # Mark EXECUTING in WAL before crossing network/process boundary.
        step.status = StepStatus.EXECUTING
        self.store.update_step(step)

        try:
            raw_output = await self.executor.invoke(
                tool_name,
                dict(raw_args),
                tx_id=tx_id,
                idempotency_key=idempotency_key,
            )
        except Exception as exc:
            err_text, _ = self.redactor.redact_text(str(exc))
            step.status = StepStatus.FAILED
            step.error = err_text
            step.completed_at = utc_now()
            self.store.update_step(step)
            self.store.append_event(
                TxEvent(
                    tx_id=tx_id,
                    step_id=step.step_id,
                    event_type="step.failed",
                    payload={"step_index": step_index, "tool_name": tool_name, "error": err_text},
                )
            )
            raise ToolExecutionError(tool_name, err_text, cause=exc) from exc

        clean_output, out_redacted = self.redactor.redact_dict(raw_output, path="$.output")
        step.output = clean_output
        step.redacted_paths.extend(out_redacted)

        # Pre-compute compensation payload for reversible/compensatable tools.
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
                clean_comp_args, comp_redacted = self.redactor.redact_dict(
                    comp_args, path="$.compensation"
                )
                step.compensation_args = clean_comp_args
                step.redacted_paths.extend(comp_redacted)
            except JsonPathError as exc:
                err_text, _ = self.redactor.redact_text(str(exc))
                self.store.append_event(
                    TxEvent(
                        tx_id=tx_id,
                        step_id=step.step_id,
                        event_type="step.compensation_mapping_warning",
                        payload={"tool_name": tool_name, "error": err_text},
                    )
                )

        step.status = StepStatus.COMPLETED
        step.completed_at = utc_now()
        self.store.update_step(step)
        self.store.append_event(
            TxEvent(
                tx_id=tx_id,
                step_id=step.step_id,
                event_type="step.completed",
                payload={
                    "step_index": step_index,
                    "tool_name": tool_name,
                    "tier": policy.tier.value,
                    "has_pre_state": step.pre_state is not None,
                },
            )
        )
        return ToolCallResult(step=step, output=raw_output, staged=False)

    def pause_for_approval(self, tx_id: str) -> Transaction:
        """Move an ACTIVE transaction to AWAITING_APPROVAL for dry-run inspection before commit."""
        tx = self.get_transaction(tx_id)
        if tx.status != TransactionStatus.ACTIVE:
            raise TransactionStateError(
                f"Cannot pause transaction '{tx_id}' in status '{tx.status.value}'."
            )
        tx.status = TransactionStatus.AWAITING_APPROVAL
        self.store.update_transaction(tx)
        self.store.append_event(TxEvent(tx_id=tx_id, event_type="tx.awaiting_approval", payload={}))
        return tx

    async def commit(self, tx_id: str, *, retry_failed: bool = False) -> CommitResult:
        """Flush staged Outbox items in FIFO order and finalize the transaction."""
        tx = self.get_transaction(tx_id)
        allowed = {TransactionStatus.ACTIVE, TransactionStatus.AWAITING_APPROVAL}
        if retry_failed:
            allowed.add(TransactionStatus.COMMIT_FAILED)
        if tx.status not in allowed:
            raise TransactionStateError(
                f"Cannot commit transaction '{tx_id}' in status '{tx.status.value}'."
            )

        tx.status = TransactionStatus.COMMITTING
        tx.error = None
        self.store.update_transaction(tx)
        self.store.append_event(
            TxEvent(tx_id=tx_id, event_type="tx.committing", payload={"retry_failed": retry_failed})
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
                self.store.update_outbox_item(item)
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
                item.status = OutboxStatus.DISPATCHED
                item.execution_output = clean_out
                item.error = None
                item.flushed_at = utc_now()
                self.store.update_outbox_item(item)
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

        tx = self.get_transaction(tx_id)
        if failed:
            tx.status = TransactionStatus.COMMIT_FAILED
            tx.error = (
                f"Outbox flush partially failed: {len(dispatched)} dispatched, {len(failed)} failed"
            )
            self.store.update_transaction(tx)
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

        tx.status = TransactionStatus.COMMITTED
        tx.completed_at = utc_now()
        self.store.update_transaction(tx)
        self.store.append_event(
            TxEvent(
                tx_id=tx_id,
                event_type="tx.committed",
                payload={"dispatched_outbox_count": len(dispatched)},
            )
        )
        return CommitResult(transaction=tx, dispatched=dispatched, failed=failed)

    async def rollback(
        self,
        tx_id: str,
        *,
        reason: str | None = None,
        idempotent: bool = False,
    ) -> RollbackResult:
        """Trigger Outbox discard and LIFO compensation rollback."""
        return await self.rollback_engine.rollback(tx_id, reason=reason, idempotent=idempotent)

    def diff(self, tx_id: str) -> TransactionDiff:
        """Build a structured diff of executed mutations and staged Outbox actions."""
        tx = self.get_transaction(tx_id)
        steps = self.store.list_steps(tx_id, reverse=False)
        outbox = self.store.list_outbox_items(tx_id, status=OutboxStatus.STAGED)

        mutations = [
            s
            for s in steps
            if s.tier in (ReversibilityTier.REVERSIBLE, ReversibilityTier.COMPENSATABLE)
            and s.status
            in (StepStatus.COMPLETED, StepStatus.COMPENSATED, StepStatus.COMPENSATION_FAILED)
        ]
        failed_steps = [s for s in steps if s.status in (StepStatus.FAILED, StepStatus.UNKNOWN)]
        read_only_count = sum(1 for s in steps if s.tier == ReversibilityTier.READ_ONLY)

        return TransactionDiff(
            transaction=tx,
            mutations=mutations,
            staged_outbox=outbox,
            read_only_count=read_only_count,
            failed_steps=failed_steps,
        )

    def _stage_irreversible(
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
    ) -> ToolCallResult:
        if self.manifest.redaction.block_outbox_if_redacted and redacted_paths:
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
                    error="Blocked staging irreversible outbox action containing redacted secret(s).",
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
            raise RedactionPolicyError(tool_name, redacted_paths)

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
                completed_at=utc_now(),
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
        step.status = StepStatus.PRE_FETCHING
        self.store.update_step(step)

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
                raise PreFetchError(step.tool_name, pre_spec.tool, exc) from exc
            return None

        clean_pre, pre_redacted = self.redactor.redact_dict(raw_pre_state, path="$.pre_state")
        step.pre_state = clean_pre
        step.redacted_paths.extend(pre_redacted)
        self.store.update_step(step)
        self.store.append_event(
            TxEvent(
                tx_id=step.tx_id,
                step_id=step.step_id,
                event_type="step.pre_state_captured",
                payload={"pre_fetch_tool": pre_spec.tool},
            )
        )
        return raw_pre_state

    @staticmethod
    def _cached_result(step: Step) -> ToolCallResult:
        out = dict(step.output or {})
        receipt_id = str(out["receipt_id"]) if "receipt_id" in out else None
        return ToolCallResult(
            step=step,
            output=out,
            staged=step.status == StepStatus.STAGED,
            deduped=True,
            receipt_id=receipt_id,
        )
