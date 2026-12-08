"""@saga_tool decorator and context-local active transaction plumbing."""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import functools
import inspect
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, TypeVar, overload

from txunwind.models import (
    DedupePolicy,
    ExecutionMode,
    PreFetchSpec,
    ReversibilityTier,
    ToolPolicy,
)

if TYPE_CHECKING:
    from txunwind.sdk.client import ActiveTransaction

F = TypeVar("F", bound=Callable[..., Any])
T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class RegisteredToolSpec:
    """Metadata attached to functions decorated with @saga_tool."""

    name: str
    policy: ToolPolicy
    func: Callable[..., Any]
    compensate_fn: Callable[..., Any] | None = None
    pre_fetch_fn: Callable[..., Any] | None = None


_ACTIVE_TX: contextvars.ContextVar[ActiveTransaction | None] = contextvars.ContextVar(
    "txunwind_active_tx", default=None
)


def get_active_transaction() -> ActiveTransaction | None:
    """Return the active transaction handle bound to the current execution context, if any."""
    return _ACTIVE_TX.get()


def run_sync(coro: Coroutine[Any, Any, T]) -> T:
    """Run an async coroutine from synchronous code, safely handling active event loops."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def _bind_arguments(
    fn: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any]
) -> dict[str, Any]:
    sig = inspect.signature(fn)
    bound = sig.bind(*args, **kwargs)
    bound.apply_defaults()
    return dict(bound.arguments)


def _resolve_tool_name(
    target: str | Callable[..., Any] | None,
) -> tuple[str | None, Callable[..., Any] | None]:
    if target is None:
        return None, None
    if isinstance(target, str):
        return target, None
    spec: RegisteredToolSpec | None = getattr(target, "_txunwind_spec", None)
    if spec is not None:
        return spec.name, spec.func
    return target.__name__, target


def _build_policy(
    *,
    tier: ReversibilityTier | str,
    compensate_with: str | Callable[..., Any] | None,
    arg_mapping: dict[str, Any] | None,
    pre_fetch: PreFetchSpec | str | Callable[..., Any] | None,
    pre_fetch_mapping: dict[str, Any] | None,
    execution_mode: ExecutionMode | str | None,
    dedupe_within_tx: DedupePolicy | str,
    synthetic_receipt_template: dict[str, Any] | None,
    description: str | None,
) -> tuple[ToolPolicy, Callable[..., Any] | None, Callable[..., Any] | None]:
    comp_name, comp_fn = _resolve_tool_name(compensate_with)

    pre_spec: PreFetchSpec | None = None
    pre_fn: Callable[..., Any] | None = None
    if isinstance(pre_fetch, PreFetchSpec):
        pre_spec = pre_fetch
    elif pre_fetch is not None:
        pre_name, pre_fn = _resolve_tool_name(pre_fetch)
        assert pre_name is not None
        pre_spec = PreFetchSpec(tool=pre_name, arg_mapping=dict(pre_fetch_mapping or {}))

    policy = ToolPolicy(
        tier=ReversibilityTier(tier),
        execution_mode=ExecutionMode(execution_mode) if execution_mode is not None else None,
        pre_fetch=pre_spec,
        compensate_with=comp_name,
        arg_mapping=dict(arg_mapping or {}),
        dedupe_within_tx=DedupePolicy(dedupe_within_tx),
        synthetic_receipt_template=synthetic_receipt_template,
        description=description,
    )
    return policy, comp_fn, pre_fn


@overload
def saga_tool(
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
def saga_tool(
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


def saga_tool(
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
    """Decorate a sync or async Python function so calls inside a Saga transaction are tracked.

    Outside an active `with saga.transaction():` or `async with saga.atransaction():` block,
    the decorated function executes directly without overhead.
    """
    policy, comp_fn, pre_fn = _build_policy(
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

    def _decorate(fn: F) -> F:
        tool_name = name or fn.__name__
        spec = RegisteredToolSpec(
            name=tool_name,
            policy=policy,
            func=fn,
            compensate_fn=comp_fn,
            pre_fetch_fn=pre_fn,
        )

        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                active = _ACTIVE_TX.get()
                if active is None:
                    return await fn(*args, **kwargs)
                active.saga.ensure_spec_registered(spec)
                bound_args = _bind_arguments(fn, args, kwargs)
                result = await active.saga.engine.call_tool(active.tx_id, tool_name, bound_args)
                return result.output

            async_wrapper._txunwind_spec = spec  # type: ignore[attr-defined]
            return async_wrapper  # type: ignore[return-value]

        @functools.wraps(fn)
        def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
            active = _ACTIVE_TX.get()
            if active is None:
                return fn(*args, **kwargs)
            active.saga.ensure_spec_registered(spec)
            bound_args = _bind_arguments(fn, args, kwargs)
            result = run_sync(active.saga.engine.call_tool(active.tx_id, tool_name, bound_args))
            return result.output

        sync_wrapper._txunwind_spec = spec  # type: ignore[attr-defined]
        return sync_wrapper  # type: ignore[return-value]

    if func is not None:
        return _decorate(func)
    return _decorate
