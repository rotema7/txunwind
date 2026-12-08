"""High-level Saga client and sync/async transaction context managers."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, Literal, overload

from txunwind.engine.executor import AlertHandler, CallableToolExecutor
from txunwind.engine.saga import SagaEngine
from txunwind.errors import TransactionStateError
from txunwind.manifest import load_manifest
from txunwind.models import (
    CommitResult,
    DeadLetterItem,
    DedupePolicy,
    ExecutionMode,
    OutboxItem,
    PreFetchSpec,
    ReversibilityTier,
    RollbackResult,
    SagaManifest,
    Step,
    ToolCallResult,
    Transaction,
    TransactionDiff,
    TransactionLimits,
    TransactionMode,
    TransactionStatus,
    TxEvent,
)
from txunwind.sdk.decorators import (
    _ACTIVE_TX,
    F,
    RegisteredToolSpec,
    get_registered_global_spec,
    make_executor_adapter,
    run_sync,
    saga_tool,
)
from txunwind.store.loader import open_wal_store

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

    @property
    def steps(self) -> list[Step]:
        """Return WAL steps recorded for this transaction in execution order."""
        return self.saga.store.list_steps(self.tx_id)

    @property
    def outbox(self) -> list[OutboxItem]:
        """Return Outbox items recorded for this transaction."""
        return self.saga.store.list_outbox_items(self.tx_id)

    @property
    def events(self) -> list[TxEvent]:
        """Return audit log events recorded for this transaction."""
        return self.saga.store.list_events(self.tx_id)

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
        # Suspend _ACTIVE_TX so Outbox tools invoking @saga_tool helpers run cleanly.
        suspend_token = _ACTIVE_TX.set(None)
        try:
            result = await self.saga.engine.commit(self.tx_id, retry_failed=retry_failed)
        finally:
            _ACTIVE_TX.reset(suspend_token)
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
        # Suspend _ACTIVE_TX so compensations invoking @saga_tool helpers don't hit rolling_back.
        suspend_token = _ACTIVE_TX.set(None)
        try:
            result = await self.saga.engine.rollback(self.tx_id, reason=reason, idempotent=True)
        finally:
            _ACTIVE_TX.reset(suspend_token)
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
        store: WALStore | str | None = None,
        db_path: str | Path = ".txunwind/txunwind.db",
        alert_handler: AlertHandler | None = None,
    ) -> None:
        if manifest is None:
            self.manifest = SagaManifest()
        elif isinstance(manifest, SagaManifest):
            # Deep-copy caller's manifest so dynamic @saga_tool registration never mutates it.
            self.manifest = manifest.model_copy(deep=True)
        else:
            self.manifest = load_manifest(manifest)

        self._initial_manifest_tools: frozenset[str] = frozenset(self.manifest.tools.keys())
        self._registered_specs: dict[str, RegisteredToolSpec] = {}
        self._receiver_boxes: dict[str, list[Any]] = {}
        if store is None:
            self._owns_store = True
            self.store: WALStore = open_wal_store(None, db_path=db_path)
        elif isinstance(store, str):
            self._owns_store = True
            self.store = open_wal_store(store, db_path=db_path)
        else:
            self._owns_store = False
            self.store = store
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

    async def __aenter__(self) -> Saga:
        return self

    async def __aexit__(self, *_: object) -> None:
        self.close()

    # --- Convenience Transaction / DLQ Operations ---

    def get_transaction(self, tx_id: str) -> Transaction:
        """Fetch a transaction by ID or raise TransactionNotFoundError."""
        return self.engine.get_transaction(tx_id)

    def list_transactions(
        self,
        *,
        status: TransactionStatus | None = None,
        limit: int = 50,
    ) -> list[Transaction]:
        """List recent transactions stored in the WAL."""
        return self.store.list_transactions(status=status, limit=limit)

    def diff(self, tx_id: str) -> TransactionDiff:
        """Return a structured diff of mutations and staged Outbox items for `tx_id`."""
        return self.engine.diff(tx_id)

    def commit(self, tx_id: str, *, retry_failed: bool = False) -> CommitResult:
        """Synchronously commit `tx_id` and flush its Outbox items."""
        return run_sync(self.acommit(tx_id, retry_failed=retry_failed))

    async def acommit(self, tx_id: str, *, retry_failed: bool = False) -> CommitResult:
        """Asynchronously commit `tx_id` and flush its Outbox items."""
        suspend_token = _ACTIVE_TX.set(None)
        try:
            return await self.engine.commit(tx_id, retry_failed=retry_failed)
        finally:
            _ACTIVE_TX.reset(suspend_token)

    def rollback(
        self,
        tx_id: str,
        *,
        reason: str | None = None,
        idempotent: bool = True,
    ) -> RollbackResult:
        """Synchronously roll back `tx_id`."""
        return run_sync(self.arollback(tx_id, reason=reason, idempotent=idempotent))

    async def arollback(
        self,
        tx_id: str,
        *,
        reason: str | None = None,
        idempotent: bool = True,
    ) -> RollbackResult:
        """Asynchronously roll back `tx_id`."""
        suspend_token = _ACTIVE_TX.set(None)
        try:
            return await self.engine.rollback(tx_id, reason=reason, idempotent=idempotent)
        finally:
            _ACTIVE_TX.reset(suspend_token)

    def retry_dlq(self, dlq_id: str) -> DeadLetterItem:
        """Synchronously replay a Dead Letter Queue compensation item."""
        return run_sync(self.aretry_dlq(dlq_id))

    async def aretry_dlq(self, dlq_id: str) -> DeadLetterItem:
        """Asynchronously replay a Dead Letter Queue compensation item."""
        suspend_token = _ACTIVE_TX.set(None)
        try:
            return await self.engine.rollback_engine.retry_dlq_item(dlq_id)
        finally:
            _ACTIVE_TX.reset(suspend_token)

    # --- Tool Registration ---

    def register_tool(
        self,
        name: str,
        fn: Callable[..., Any],
    ) -> None:
        """Register a plain callable (for example a compensation or pre-fetch helper)."""
        spec: RegisteredToolSpec | None = getattr(fn, "_txunwind_spec", None)
        if spec is not None:
            recv_box = self._receiver_boxes.setdefault(name, [])
            self.executor.register(name, make_executor_adapter(spec, receiver_box=recv_box))
            self._registered_specs[name] = spec
            return
        self.executor.register(name, fn)

    def ensure_spec_registered(
        self,
        spec: RegisteredToolSpec,
        *,
        receiver: Any | None = None,
    ) -> None:
        """Ensure a @saga_tool spec and its helper callables are registered on this Saga."""
        recv_box = self._receiver_boxes.setdefault(spec.name, [])
        if receiver is not None:
            recv_box.clear()
            recv_box.append(receiver)

        prev_spec = self._registered_specs.get(spec.name)
        if not self.executor.has_tool(spec.name) or prev_spec is not spec:
            self.executor.register(
                spec.name,
                make_executor_adapter(spec, receiver_box=recv_box),
            )
            self._registered_specs[spec.name] = spec

        if spec.name not in self._initial_manifest_tools and (
            spec.name not in self.manifest.tools or prev_spec is not spec
        ):
            self.manifest.tools[spec.name] = spec.policy

        if spec.policy.compensate_with:
            comp_name = spec.policy.compensate_with
            if spec.compensate_fn is not None and not self.executor.has_tool(comp_name):
                self.executor.register(comp_name, spec.compensate_fn)
            elif not self.executor.has_tool(comp_name):
                global_comp = get_registered_global_spec(comp_name)
                if global_comp is not None:
                    self.ensure_spec_registered(global_comp)

        if spec.policy.pre_fetch is not None:
            pre_name = spec.policy.pre_fetch.tool
            if spec.pre_fetch_fn is not None and not self.executor.has_tool(pre_name):
                self.executor.register(pre_name, spec.pre_fetch_fn)
            elif not self.executor.has_tool(pre_name):
                global_pre = get_registered_global_spec(pre_name)
                if global_pre is not None:
                    self.ensure_spec_registered(global_pre)

    @overload
    def tool(
        self,
        func: F,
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
    ) -> F: ...

    @overload
    def tool(
        self,
        func: None = None,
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
    ) -> Callable[[F], F]: ...

    def tool(
        self,
        func: F | None = None,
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
    ) -> F | Callable[[F], F]:
        """Decorator that registers a tool directly on this Saga instance (bare or parameterized)."""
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

        if func is not None:
            return _register(func)
        return _register

    # --- Sync / Async Transaction Context Managers ---

    @contextmanager
    def transaction(
        self,
        *,
        dry_run: bool = False,
        label: str | None = None,
        limits: TransactionLimits | None = None,
        metadata: Mapping[str, Any] | None = None,
        auto_commit: bool = True,
        nested: Literal["error", "independent"] = "error",
    ) -> Iterator[ActiveTransaction]:
        """Synchronous transaction context manager.

        - On normal exit (when `dry_run=False` and `auto_commit=True`): commits & flushes Outbox.
        - On normal exit when `dry_run=True`: moves tx to `awaiting_approval` without firing Outbox.
        - On any exception: discards Outbox and executes LIFO compensating rollback before re-raising.
        - By default rejects nested transactions (`nested="error"`); pass `nested="independent"` to
          explicitly open an independent inner transaction linked via `metadata.parent_tx_id`.
        """
        parent = _ACTIVE_TX.get()
        tx_meta: dict[str, Any] = dict(metadata or {})
        if parent is not None:
            if nested == "error":
                raise TransactionStateError(
                    f"Nested transaction detected while transaction '{parent.tx_id}' is active. "
                    "Pass nested='independent' to explicitly open an independent inner transaction."
                )
            tx_meta.setdefault("parent_tx_id", parent.tx_id)

        mode = TransactionMode.DRY_RUN if dry_run else TransactionMode.NORMAL
        tx = self.engine.begin(mode=mode, label=label, limits=limits, metadata=tx_meta)
        handle = ActiveTransaction(self, tx)
        token = _ACTIVE_TX.set(handle)
        try:
            try:
                yield handle
            finally:
                # Reset _ACTIVE_TX BEFORE rollback/commit so compensations/outbox helpers don't
                # route into this rolling_back/committing transaction.
                _ACTIVE_TX.reset(token)
        except BaseException as exc:
            if handle.status in (TransactionStatus.ACTIVE, TransactionStatus.AWAITING_APPROVAL):
                suspend = _ACTIVE_TX.set(None)
                try:
                    handle.rollback_result = run_sync(
                        self.engine.rollback(tx.tx_id, reason=str(exc), idempotent=True)
                    )
                finally:
                    _ACTIVE_TX.reset(suspend)
            raise
        else:
            if handle.status == TransactionStatus.ACTIVE:
                if dry_run or not auto_commit:
                    self.engine.pause_for_approval(tx.tx_id)
                else:
                    suspend = _ACTIVE_TX.set(None)
                    try:
                        handle.commit_result = run_sync(self.engine.commit(tx.tx_id))
                    finally:
                        _ACTIVE_TX.reset(suspend)

    @asynccontextmanager
    async def atransaction(
        self,
        *,
        dry_run: bool = False,
        label: str | None = None,
        limits: TransactionLimits | None = None,
        metadata: Mapping[str, Any] | None = None,
        auto_commit: bool = True,
        nested: Literal["error", "independent"] = "error",
    ) -> AsyncIterator[ActiveTransaction]:
        """Asynchronous transaction context manager for async agent loops."""
        parent = _ACTIVE_TX.get()
        tx_meta: dict[str, Any] = dict(metadata or {})
        if parent is not None:
            if nested == "error":
                raise TransactionStateError(
                    f"Nested transaction detected while transaction '{parent.tx_id}' is active. "
                    "Pass nested='independent' to explicitly open an independent inner transaction."
                )
            tx_meta.setdefault("parent_tx_id", parent.tx_id)

        mode = TransactionMode.DRY_RUN if dry_run else TransactionMode.NORMAL
        tx = self.engine.begin(mode=mode, label=label, limits=limits, metadata=tx_meta)
        handle = ActiveTransaction(self, tx)
        token = _ACTIVE_TX.set(handle)
        try:
            try:
                yield handle
            finally:
                _ACTIVE_TX.reset(token)
        except BaseException as exc:
            if handle.status in (TransactionStatus.ACTIVE, TransactionStatus.AWAITING_APPROVAL):
                suspend = _ACTIVE_TX.set(None)
                try:
                    rb_task = asyncio.ensure_future(
                        self.engine.rollback(tx.tx_id, reason=str(exc), idempotent=True)
                    )
                    try:
                        handle.rollback_result = await asyncio.shield(rb_task)
                    except asyncio.CancelledError:
                        # Let shielded rollback complete cleanly before propagating cancellation.
                        handle.rollback_result = await rb_task
                        raise
                finally:
                    _ACTIVE_TX.reset(suspend)
            raise
        else:
            if handle.status == TransactionStatus.ACTIVE:
                if dry_run or not auto_commit:
                    self.engine.pause_for_approval(tx.tx_id)
                else:
                    suspend = _ACTIVE_TX.set(None)
                    try:
                        handle.commit_result = await self.engine.commit(tx.tx_id)
                    finally:
                        _ACTIVE_TX.reset(suspend)


@contextmanager
def transaction(
    *,
    dry_run: bool = False,
    label: str | None = None,
    limits: TransactionLimits | None = None,
    metadata: Mapping[str, Any] | None = None,
    auto_commit: bool = True,
    nested: Literal["error", "independent"] = "error",
    manifest: SagaManifest | str | Path | None = None,
    store: WALStore | str | None = None,
    db_path: str | Path = ".txunwind/txunwind.db",
    alert_handler: AlertHandler | None = None,
) -> Iterator[ActiveTransaction]:
    """One-line synchronous transaction context manager (zero boilerplate).

    Example:
        with txunwind.transaction(label="onboard"):
            create_issue("Provision Acme")
            send_email("cfo@acme.test", "Welcome!")
    """
    with (
        Saga(manifest=manifest, store=store, db_path=db_path, alert_handler=alert_handler) as saga,
        saga.transaction(
            dry_run=dry_run,
            label=label,
            limits=limits,
            metadata=metadata,
            auto_commit=auto_commit,
            nested=nested,
        ) as tx,
    ):
        yield tx


@asynccontextmanager
async def atransaction(
    *,
    dry_run: bool = False,
    label: str | None = None,
    limits: TransactionLimits | None = None,
    metadata: Mapping[str, Any] | None = None,
    auto_commit: bool = True,
    nested: Literal["error", "independent"] = "error",
    manifest: SagaManifest | str | Path | None = None,
    store: WALStore | str | None = None,
    db_path: str | Path = ".txunwind/txunwind.db",
    alert_handler: AlertHandler | None = None,
) -> AsyncIterator[ActiveTransaction]:
    """One-line asynchronous transaction context manager (zero boilerplate)."""
    async with (
        Saga(manifest=manifest, store=store, db_path=db_path, alert_handler=alert_handler) as saga,
        saga.atransaction(
            dry_run=dry_run,
            label=label,
            limits=limits,
            metadata=metadata,
            auto_commit=auto_commit,
            nested=nested,
        ) as tx,
    ):
        yield tx
