"""High-level Saga client and sync/async transaction context managers."""

from __future__ import annotations

from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any

from txunwind.engine.executor import AlertHandler, CallableToolExecutor
from txunwind.engine.saga import SagaEngine
from txunwind.manifest import load_manifest
from txunwind.models import (
    CommitResult,
    DedupePolicy,
    ExecutionMode,
    PreFetchSpec,
    ReversibilityTier,
    RollbackResult,
    SagaManifest,
    ToolCallResult,
    Transaction,
    TransactionDiff,
    TransactionLimits,
    TransactionMode,
    TransactionStatus,
)
from txunwind.sdk.decorators import (
    _ACTIVE_TX,
    F,
    RegisteredToolSpec,
    run_sync,
    saga_tool,
)
from txunwind.store.sqlite import SQLiteWALStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterator, Mapping
    from pathlib import Path

    from txunwind.store.base import WALStore


class ActiveTransaction:
    """Handle exposed inside `with saga.transaction() as tx:` and `async with saga.atransaction() as tx:`."""

    def __init__(self, saga: Saga, transaction: Transaction) -> None:
        self.saga = saga
        self._tx = transaction
        self.commit_result: CommitResult | None = None
        self.rollback_result: RollbackResult | None = None

    @property
    def tx_id(self) -> str:
        return self._tx.tx_id

    @property
    def status(self) -> TransactionStatus:
        latest = self.saga.store.get_transaction(self.tx_id)
        if latest is not None:
            self._tx = latest
        return self._tx.status

    @property
    def transaction(self) -> Transaction:
        latest = self.saga.store.get_transaction(self.tx_id)
        if latest is not None:
            self._tx = latest
        return self._tx

    def call(
        self,
        tool_name: str,
        args: Mapping[str, Any] | None = None,
        *,
        step_key: str | None = None,
    ) -> ToolCallResult:
        """Synchronously invoke a registered tool inside this transaction."""
        return run_sync(self.acall(tool_name, args, step_key=step_key))

    async def acall(
        self,
        tool_name: str,
        args: Mapping[str, Any] | None = None,
        *,
        step_key: str | None = None,
    ) -> ToolCallResult:
        """Asynchronously invoke a registered tool inside this transaction."""
        return await self.saga.engine.call_tool(self.tx_id, tool_name, args, step_key=step_key)

    def diff(self) -> TransactionDiff:
        """Return a diff of completed mutations and staged Outbox actions."""
        return self.saga.engine.diff(self.tx_id)

    def commit(self, *, retry_failed: bool = False) -> CommitResult:
        """Synchronously commit and flush all staged Outbox items."""
        result = run_sync(self.acommit(retry_failed=retry_failed))
        self.commit_result = result
        return result

    async def acommit(self, *, retry_failed: bool = False) -> CommitResult:
        """Asynchronously commit and flush all staged Outbox items."""
        result = await self.saga.engine.commit(self.tx_id, retry_failed=retry_failed)
        self.commit_result = result
        self._tx = result.transaction
        return result

    def rollback(self, *, reason: str | None = None) -> RollbackResult:
        """Synchronously discard Outbox items and run LIFO compensating actions."""
        result = run_sync(self.arollback(reason=reason))
        self.rollback_result = result
        return result

    async def arollback(self, *, reason: str | None = None) -> RollbackResult:
        """Asynchronously discard Outbox items and run LIFO compensating actions."""
        result = await self.saga.engine.rollback(self.tx_id, reason=reason, idempotent=True)
        self.rollback_result = result
        self._tx = result.transaction
        return result


TransactionHandle = ActiveTransaction


class Saga:
    """Ergonomic entry point for wrapping Python agent tools in Saga transactions."""

    def __init__(
        self,
        *,
        manifest: SagaManifest | str | Path | None = None,
        store: WALStore | None = None,
        db_path: str | Path = ".txunwind/txunwind.db",
        alert_handler: AlertHandler | None = None,
    ) -> None:
        if manifest is None:
            self.manifest = SagaManifest()
        elif isinstance(manifest, SagaManifest):
            self.manifest = manifest
        else:
            self.manifest = load_manifest(manifest)

        self._owns_store = store is None
        self.store: WALStore = store if store is not None else SQLiteWALStore(db_path)
        self.executor = CallableToolExecutor()
        self.engine = SagaEngine(
            store=self.store,
            manifest=self.manifest,
            executor=self.executor,
            alert_handler=alert_handler,
        )

    def close(self) -> None:
        """Close the underlying WAL store if owned by this Saga instance."""
        if self._owns_store:
            self.store.close()

    def __enter__(self) -> Saga:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def register_tool(
        self,
        name: str,
        fn: Callable[..., Any],
    ) -> None:
        """Register a plain callable (for example a compensation or pre-fetch helper)."""
        self.executor.register(name, fn)

    def ensure_spec_registered(self, spec: RegisteredToolSpec) -> None:
        """Ensure a @saga_tool spec and its helper callables are registered on this Saga."""
        if not self.executor.has_tool(spec.name):
            self.executor.register(spec.name, spec.func)
        if spec.name not in self.manifest.tools:
            self.manifest.tools[spec.name] = spec.policy
        if (
            spec.compensate_fn is not None
            and spec.policy.compensate_with
            and not self.executor.has_tool(spec.policy.compensate_with)
        ):
            self.executor.register(spec.policy.compensate_with, spec.compensate_fn)
        if (
            spec.pre_fetch_fn is not None
            and spec.policy.pre_fetch is not None
            and not self.executor.has_tool(spec.policy.pre_fetch.tool)
        ):
            self.executor.register(spec.policy.pre_fetch.tool, spec.pre_fetch_fn)

    def tool(
        self,
        *,
        name: str | None = None,
        tier: ReversibilityTier | str = ReversibilityTier.READ_ONLY,
        compensate_with: str | Callable[..., Any] | None = None,
        arg_mapping: dict[str, Any] | None = None,
        pre_fetch: PreFetchSpec | str | Callable[..., Any] | None = None,
        pre_fetch_mapping: dict[str, Any] | None = None,
        execution_mode: ExecutionMode | str | None = None,
        dedupe_within_tx: DedupePolicy | str = DedupePolicy.NONE,
        synthetic_receipt_template: dict[str, Any] | None = None,
        description: str | None = None,
    ) -> Callable[[F], F]:
        """Decorator that registers a tool directly on this Saga instance."""
        decorator = saga_tool(
            name=name,
            tier=tier,
            compensate_with=compensate_with,
            arg_mapping=arg_mapping,
            pre_fetch=pre_fetch,
            pre_fetch_mapping=pre_fetch_mapping,
            execution_mode=execution_mode,
            dedupe_within_tx=dedupe_within_tx,
            synthetic_receipt_template=synthetic_receipt_template,
            description=description,
        )

        def _register(fn: F) -> F:
            wrapped = decorator(fn)
            spec: RegisteredToolSpec = wrapped._txunwind_spec  # type: ignore[attr-defined]
            self.ensure_spec_registered(spec)
            return wrapped

        return _register

    @contextmanager
    def transaction(
        self,
        *,
        dry_run: bool = False,
        label: str | None = None,
        limits: TransactionLimits | None = None,
        metadata: Mapping[str, Any] | None = None,
        auto_commit: bool = True,
    ) -> Iterator[ActiveTransaction]:
        """Synchronous transaction context manager.

        - On normal exit (when `dry_run=False` and `auto_commit=True`): commits & flushes Outbox.
        - On normal exit when `dry_run=True`: moves tx to `awaiting_approval` without firing Outbox.
        - On any exception: discards Outbox and executes LIFO compensating rollback before re-raising.
        """
        mode = TransactionMode.DRY_RUN if dry_run else TransactionMode.NORMAL
        tx = self.engine.begin(mode=mode, label=label, limits=limits, metadata=metadata)
        handle = ActiveTransaction(self, tx)
        token = _ACTIVE_TX.set(handle)
        try:
            yield handle
        except BaseException as exc:
            if handle.status in (TransactionStatus.ACTIVE, TransactionStatus.AWAITING_APPROVAL):
                handle.rollback_result = run_sync(
                    self.engine.rollback(tx.tx_id, reason=str(exc), idempotent=True)
                )
            raise
        else:
            if handle.status == TransactionStatus.ACTIVE:
                if dry_run or not auto_commit:
                    self.engine.pause_for_approval(tx.tx_id)
                else:
                    handle.commit_result = run_sync(self.engine.commit(tx.tx_id))
        finally:
            _ACTIVE_TX.reset(token)

    @asynccontextmanager
    async def atransaction(
        self,
        *,
        dry_run: bool = False,
        label: str | None = None,
        limits: TransactionLimits | None = None,
        metadata: Mapping[str, Any] | None = None,
        auto_commit: bool = True,
    ) -> AsyncIterator[ActiveTransaction]:
        """Asynchronous transaction context manager for async agent loops."""
        mode = TransactionMode.DRY_RUN if dry_run else TransactionMode.NORMAL
        tx = self.engine.begin(mode=mode, label=label, limits=limits, metadata=metadata)
        handle = ActiveTransaction(self, tx)
        token = _ACTIVE_TX.set(handle)
        try:
            yield handle
        except BaseException as exc:
            if handle.status in (TransactionStatus.ACTIVE, TransactionStatus.AWAITING_APPROVAL):
                handle.rollback_result = await self.engine.rollback(
                    tx.tx_id, reason=str(exc), idempotent=True
                )
            raise
        else:
            if handle.status == TransactionStatus.ACTIVE:
                if dry_run or not auto_commit:
                    self.engine.pause_for_approval(tx.tx_id)
                else:
                    handle.commit_result = await self.engine.commit(tx.tx_id)
        finally:
            _ACTIVE_TX.reset(token)
