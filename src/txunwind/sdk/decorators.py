"""@saga_tool decorator and context-local active transaction plumbing."""

from __future__ import annotations

import asyncio
import atexit
import concurrent.futures
import contextlib
import contextvars
import functools
import inspect
import threading
import weakref
from collections.abc import Callable, Coroutine, Mapping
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

_MISSING: Any = object()
_PRIMITIVE_NON_RECEIVER_TYPES = (
    str,
    int,
    float,
    bool,
    list,
    dict,
    tuple,
    set,
    bytes,
    type(None),
)


@dataclass(frozen=True, slots=True, weakref_slot=True)
class RegisteredToolSpec:
    """Metadata attached to functions decorated with @saga_tool."""

    name: str
    policy: ToolPolicy
    func: Callable[..., Any]
    compensate_fn: Callable[..., Any] | None = None
    pre_fetch_fn: Callable[..., Any] | None = None
    signature: inspect.Signature | None = None
    is_method_like: bool = False

    def resolved_signature(self) -> inspect.Signature:
        if self.signature is not None:
            return self.signature
        return inspect.signature(self.func)


_GLOBAL_TOOL_SPECS: weakref.WeakValueDictionary[str, RegisteredToolSpec] = (
    weakref.WeakValueDictionary()
)

_ACTIVE_TX: contextvars.ContextVar[ActiveTransaction | None] = contextvars.ContextVar(
    "txunwind_active_tx", default=None
)
_RAW_RETURN_TARGET: contextvars.ContextVar[tuple[str, list[Any]] | None] = contextvars.ContextVar(
    "txunwind_raw_return_target", default=None
)
_CURRENT_RECEIVER: contextvars.ContextVar[tuple[str, Any] | None] = contextvars.ContextVar(
    "txunwind_current_receiver", default=None
)

# Thread-local reusable loop for sync callers (avoids asyncio.run() loop churn per call).
_THREAD_LOCAL = threading.local()
_MANAGED_LOOPS: list[asyncio.AbstractEventLoop] = []
_MANAGED_LOOPS_LOCK = threading.Lock()

# Single persistent background daemon loop for sync calls made inside an active event loop.
_BG_LOCK = threading.Lock()
_BG_LOOP: asyncio.AbstractEventLoop | None = None
_BG_THREAD: threading.Thread | None = None


def _get_thread_local_loop() -> asyncio.AbstractEventLoop:
    loop: asyncio.AbstractEventLoop | None = getattr(_THREAD_LOCAL, "loop", None)
    if loop is None or loop.is_closed():
        loop = asyncio.new_event_loop()
        _THREAD_LOCAL.loop = loop
        with _MANAGED_LOOPS_LOCK:
            _MANAGED_LOOPS.append(loop)
    return loop


def _get_bg_loop() -> asyncio.AbstractEventLoop:
    global _BG_LOOP, _BG_THREAD
    if (
        _BG_LOOP is not None
        and not _BG_LOOP.is_closed()
        and _BG_THREAD is not None
        and _BG_THREAD.is_alive()
    ):
        return _BG_LOOP
    with _BG_LOCK:
        if (
            _BG_LOOP is not None
            and not _BG_LOOP.is_closed()
            and _BG_THREAD is not None
            and _BG_THREAD.is_alive()
        ):
            return _BG_LOOP
        ready = threading.Event()
        loop_box: list[asyncio.AbstractEventLoop] = []

        def _worker() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop_box.append(loop)
            ready.set()
            try:
                loop.run_forever()
            finally:
                with contextlib.suppress(Exception):
                    loop.run_until_complete(loop.shutdown_asyncgens())
                loop.close()

        thread = threading.Thread(target=_worker, name="txunwind-run-sync", daemon=True)
        thread.start()
        ready.wait()
        _BG_LOOP = loop_box[0]
        _BG_THREAD = thread
        return _BG_LOOP


def _cleanup_loops() -> None:
    global _BG_LOOP, _BG_THREAD
    bg = _BG_LOOP
    th = _BG_THREAD
    _BG_LOOP = None
    _BG_THREAD = None
    if bg is not None and not bg.is_closed():
        with contextlib.suppress(Exception):
            bg.call_soon_threadsafe(bg.stop)
        if th is not None and th.is_alive() and th is not threading.current_thread():
            th.join(timeout=1.0)
    with _MANAGED_LOOPS_LOCK:
        loops = list(_MANAGED_LOOPS)
        _MANAGED_LOOPS.clear()
    for lp in loops:
        if not lp.is_closed() and not lp.is_running():
            with contextlib.suppress(Exception):
                lp.close()


atexit.register(_cleanup_loops)


def _submit_on_loop_with_context(
    loop: asyncio.AbstractEventLoop,
    coro: Coroutine[Any, Any, T],
    ctx: contextvars.Context,
) -> concurrent.futures.Future[T]:
    out_fut: concurrent.futures.Future[T] = concurrent.futures.Future()

    def _schedule() -> None:
        if out_fut.cancelled():
            coro.close()
            return
        task = loop.create_task(coro, context=ctx)

        def _on_done(t: asyncio.Task[T]) -> None:
            if out_fut.done():
                return
            if t.cancelled():
                out_fut.cancel()
                return
            exc = t.exception()
            if exc is not None:
                out_fut.set_exception(exc)
            else:
                out_fut.set_result(t.result())

        task.add_done_callback(_on_done)

    loop.call_soon_threadsafe(_schedule)
    return out_fut


def get_active_transaction() -> ActiveTransaction | None:
    """Return the active transaction handle bound to the current execution context, if any."""
    return _ACTIVE_TX.get()


def get_registered_global_spec(name: str) -> RegisteredToolSpec | None:
    """Look up a standalone `@saga_tool` spec by tool name, if still alive in memory."""
    return _GLOBAL_TOOL_SPECS.get(name)


def run_sync(coro: Coroutine[Any, Any, T]) -> T:
    """Run an async coroutine from synchronous code, preserving ContextVars without pool churn."""
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        loop = _get_thread_local_loop()
        return loop.run_until_complete(coro)

    ctx = contextvars.copy_context()
    # Guard against self-deadlock when a nested sync tool runs inside the background worker loop.
    if running is _BG_LOOP:

        def _run_reentrant() -> T:
            return ctx.run(asyncio.run, coro)

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            return pool.submit(_run_reentrant).result()

    bg_loop = _get_bg_loop()
    return _submit_on_loop_with_context(bg_loop, coro, ctx).result()


def _get_callable_name(fn: Callable[..., Any]) -> str:
    name = getattr(fn, "__name__", None)
    if isinstance(name, str) and name:
        return name
    if isinstance(fn, functools.partial):
        return _get_callable_name(fn.func)
    return type(fn).__name__


def _is_async_callable(fn: Callable[..., Any]) -> bool:
    if inspect.iscoroutinefunction(fn):
        return True
    if isinstance(fn, functools.partial):
        return _is_async_callable(fn.func)
    return not inspect.isroutine(fn) and inspect.iscoroutinefunction(type(fn).__call__)


def _detect_method_like(sig: inspect.Signature) -> bool:
    params = list(sig.parameters.values())
    if not params:
        return False
    first = params[0]
    return first.name in ("self", "cls") and first.kind in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    )


def _bind_arguments(
    fn: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    sig: inspect.Signature | None = None,
    strip_receiver: bool = False,
) -> tuple[dict[str, Any], Any]:
    """Bind call arguments using a (cached) signature, optionally extracting bound self/cls."""
    resolved_sig = sig if sig is not None else inspect.signature(fn)
    bound = resolved_sig.bind(*args, **kwargs)
    bound.apply_defaults()
    arguments = dict(bound.arguments)
    receiver: Any = _MISSING
    if strip_receiver and args:
        first_name = next(iter(resolved_sig.parameters))
        candidate = arguments.get(first_name, _MISSING)
        if candidate is not _MISSING and not isinstance(candidate, _PRIMITIVE_NON_RECEIVER_TYPES):
            receiver = arguments.pop(first_name)
    return arguments, receiver


def invoke_with_signature(
    fn: Callable[..., Any],
    sig: inspect.Signature,
    kwargs_dict: Mapping[str, Any],
    *,
    receiver: Any = _MISSING,
) -> Any:
    """Invoke `fn` faithfully handling positional-only, *args, **kwargs, and bound self/cls."""
    remaining = dict(kwargs_dict)
    pos_args: list[Any] = []
    kw_args: dict[str, Any] = {}
    params = list(sig.parameters.values())
    has_var_pos = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)
    seen_var_pos = False

    first_is_receiver = (
        receiver is not _MISSING
        and bool(params)
        and params[0].name in ("self", "cls")
        and params[0].name not in remaining
    )
    if first_is_receiver:
        pos_args.append(receiver)

    start_idx = 1 if first_is_receiver else 0
    for param in params[start_idx:]:
        p_name = param.name
        if param.kind == inspect.Parameter.POSITIONAL_ONLY:
            if p_name in remaining:
                pos_args.append(remaining.pop(p_name))
            elif param.default is not inspect.Parameter.empty:
                pos_args.append(param.default)
        elif param.kind == inspect.Parameter.POSITIONAL_OR_KEYWORD:
            if has_var_pos and not seen_var_pos:
                if p_name in remaining:
                    pos_args.append(remaining.pop(p_name))
                elif param.default is not inspect.Parameter.empty:
                    pos_args.append(param.default)
            elif p_name in remaining:
                kw_args[p_name] = remaining.pop(p_name)
        elif param.kind == inspect.Parameter.VAR_POSITIONAL:
            seen_var_pos = True
            var_vals = remaining.pop(p_name, ())
            if isinstance(var_vals, (list, tuple)):
                pos_args.extend(var_vals)
            else:
                pos_args.append(var_vals)
        elif param.kind == inspect.Parameter.KEYWORD_ONLY:
            if p_name in remaining:
                kw_args[p_name] = remaining.pop(p_name)
        elif param.kind == inspect.Parameter.VAR_KEYWORD:
            extra = remaining.pop(p_name, None)
            if isinstance(extra, Mapping):
                for k, v in extra.items():
                    kw_args[str(k)] = v

    # Forward any remaining keys (e.g. direct tx.call() supplying flat **kwargs keys).
    kw_args.update(remaining)
    return fn(*pos_args, **kw_args)


def make_executor_adapter(
    spec: RegisteredToolSpec,
    *,
    receiver_box: list[Any],
) -> Callable[..., Coroutine[Any, Any, Any]]:
    """Build a CallableToolExecutor adapter preserving signatures, bound receivers, and raw returns."""
    sig = spec.resolved_signature()
    fn = spec.func
    tool_name = spec.name

    async def _adapter(**kwargs: Any) -> Any:
        receiver: Any = _MISSING
        cur_recv = _CURRENT_RECEIVER.get()
        if cur_recv is not None and cur_recv[0] == tool_name:
            receiver = cur_recv[1]
        elif receiver_box:
            receiver = receiver_box[-1]

        result = invoke_with_signature(fn, sig, kwargs, receiver=receiver)
        if inspect.isawaitable(result):
            result = await result

        target = _RAW_RETURN_TARGET.get()
        if target is not None and target[0] == tool_name:
            target[1].append(result)
        return result

    return _adapter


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
    return _get_callable_name(target), target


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
        tool_name = name or _get_callable_name(fn)
        cached_sig = inspect.signature(fn)
        is_method_like = _detect_method_like(cached_sig)
        spec = RegisteredToolSpec(
            name=tool_name,
            policy=policy,
            func=fn,
            compensate_fn=comp_fn,
            pre_fetch_fn=pre_fn,
            signature=cached_sig,
            is_method_like=is_method_like,
        )
        _GLOBAL_TOOL_SPECS[tool_name] = spec

        if _is_async_callable(fn):

            @functools.wraps(fn)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                active = _ACTIVE_TX.get()
                if active is None:
                    return await fn(*args, **kwargs)
                bound_args, receiver = _bind_arguments(
                    fn, args, kwargs, sig=cached_sig, strip_receiver=is_method_like
                )
                active.saga.ensure_spec_registered(
                    spec, receiver=receiver if receiver is not _MISSING else None
                )
                raw_box: list[Any] = []
                ret_token = _RAW_RETURN_TARGET.set((tool_name, raw_box))
                recv_token = (
                    _CURRENT_RECEIVER.set((tool_name, receiver))
                    if receiver is not _MISSING
                    else None
                )
                try:
                    result = await active.saga.engine.call_tool(active.tx_id, tool_name, bound_args)
                finally:
                    _RAW_RETURN_TARGET.reset(ret_token)
                    if recv_token is not None:
                        _CURRENT_RECEIVER.reset(recv_token)
                if not result.staged and not result.deduped and raw_box:
                    return raw_box[-1]
                return result.output

            async_wrapper._txunwind_spec = spec  # type: ignore[attr-defined]
            return async_wrapper  # type: ignore[return-value]

        @functools.wraps(fn)
        def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
            active = _ACTIVE_TX.get()
            if active is None:
                return fn(*args, **kwargs)
            bound_args, receiver = _bind_arguments(
                fn, args, kwargs, sig=cached_sig, strip_receiver=is_method_like
            )
            active.saga.ensure_spec_registered(
                spec, receiver=receiver if receiver is not _MISSING else None
            )
            raw_box: list[Any] = []
            ret_token = _RAW_RETURN_TARGET.set((tool_name, raw_box))
            recv_token = (
                _CURRENT_RECEIVER.set((tool_name, receiver)) if receiver is not _MISSING else None
            )
            try:
                result = run_sync(active.saga.engine.call_tool(active.tx_id, tool_name, bound_args))
            finally:
                _RAW_RETURN_TARGET.reset(ret_token)
                if recv_token is not None:
                    _CURRENT_RECEIVER.reset(recv_token)
            if not result.staged and not result.deduped and raw_box:
                return raw_box[-1]
            return result.output

        sync_wrapper._txunwind_spec = spec  # type: ignore[attr-defined]
        return sync_wrapper  # type: ignore[return-value]

    if func is not None:
        return _decorate(func)
    return _decorate


def _wrap_auto_compensator(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Adapt a Python compensation callable so `@txunwind.undo(fn)` needs no explicit arg_mapping."""
    sig = inspect.signature(fn)
    params = [
        p
        for p in sig.parameters.values()
        if p.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        )
    ]

    def _resolve_kwargs(output: Mapping[str, Any], inp: Mapping[str, Any]) -> dict[str, Any]:
        if not params:
            return {}
        if len(params) == 1:
            p = params[0]
            if p.name in output:
                return {p.name: output[p.name]}
            if "id" in output:
                return {p.name: output["id"]}
            if "result" in output:
                return {p.name: output["result"]}
            if p.name in inp:
                return {p.name: inp[p.name]}
            if len(output) == 1:
                return {p.name: next(iter(output.values()))}
            if p.default is not inspect.Parameter.empty:
                return {}
            fn_label = getattr(fn, "__name__", type(fn).__name__)
            raise ValueError(
                f"Auto-mapping for '{fn_label}' could not resolve parameter '{p.name}' "
                f"from output keys {sorted(output)} or input keys {sorted(inp)}. "
                "Pass an explicit arg_mapping={...} to @txunwind.undo()."
            )

        resolved: dict[str, Any] = {}
        for p in params:
            if p.name in output:
                resolved[p.name] = output[p.name]
            elif p.name in inp:
                resolved[p.name] = inp[p.name]
            elif p.name.endswith("_id") and "id" in output:
                resolved[p.name] = output["id"]
            elif p.default is inspect.Parameter.empty:
                fn_label = getattr(fn, "__name__", type(fn).__name__)
                raise ValueError(
                    f"Auto-mapping for '{fn_label}' could not resolve parameter "
                    f"'{p.name}'. Pass an explicit arg_mapping={{...}} to @txunwind.undo()."
                )
        return resolved

    if inspect.iscoroutinefunction(fn):

        @functools.wraps(fn)
        async def _async_auto(_output: Mapping[str, Any], _input: Mapping[str, Any]) -> Any:
            return await invoke_with_signature(fn, sig, _resolve_kwargs(_output, _input))

        return _async_auto

    @functools.wraps(fn)
    def _sync_auto(_output: Mapping[str, Any], _input: Mapping[str, Any]) -> Any:
        return invoke_with_signature(fn, sig, _resolve_kwargs(_output, _input))

    return _sync_auto


def undo(
    compensate_with: str | Callable[..., Any],
    *,
    arg_mapping: dict[str, Any] | None = None,
    pre_fetch: PreFetchSpec | str | Callable[..., Any] | None = None,
    pre_fetch_mapping: dict[str, Any] | None = None,
    tier: ReversibilityTier | str = ReversibilityTier.REVERSIBLE,
    dedupe_within_tx: DedupePolicy | str = DedupePolicy.NONE,
    name: str | None = None,
    description: str | None = None,
) -> Callable[[F], F]:
    """Ultra-concise decorator for reversible/compensatable tools with automatic argument mapping.

    Example:
        @txunwind.undo(delete_issue)
        def create_issue(title: str) -> dict[str, str]: ...
    """
    comp_target: str | Callable[..., Any] = compensate_with
    effective_mapping = arg_mapping
    if effective_mapping is None and callable(compensate_with):
        comp_target = _wrap_auto_compensator(compensate_with)
        effective_mapping = {"_output": "$.output", "_input": "$.input"}

    return saga_tool(
        name=name,
        tier=tier,
        compensate_with=comp_target,
        arg_mapping=effective_mapping,
        pre_fetch=pre_fetch,
        pre_fetch_mapping=pre_fetch_mapping,
        dedupe_within_tx=dedupe_within_tx,
        description=description,
    )


@overload
def defer(
    func: F,
    *,
    name: str | None = None,
    dedupe_within_tx: DedupePolicy | str = DedupePolicy.NONE,
    synthetic_receipt_template: dict[str, Any] | None = None,
    description: str | None = None,
) -> F: ...


@overload
def defer(
    func: None = None,
    *,
    name: str | None = None,
    dedupe_within_tx: DedupePolicy | str = DedupePolicy.NONE,
    synthetic_receipt_template: dict[str, Any] | None = None,
    description: str | None = None,
) -> Callable[[F], F]: ...


def defer(
    func: F | None = None,
    *,
    name: str | None = None,
    dedupe_within_tx: DedupePolicy | str = DedupePolicy.NONE,
    synthetic_receipt_template: dict[str, Any] | None = None,
    description: str | None = None,
) -> F | Callable[[F], F]:
    """Ultra-concise decorator for irreversible tools deferred in the Outbox until commit.

    Example:
        @txunwind.defer
        def send_email(to: str, subject: str) -> dict[str, str]: ...
    """
    decorator = saga_tool(
        name=name,
        tier=ReversibilityTier.IRREVERSIBLE,
        execution_mode=ExecutionMode.DEFER_UNTIL_COMMIT,
        dedupe_within_tx=dedupe_within_tx,
        synthetic_receipt_template=synthetic_receipt_template,
        description=description,
    )
    if func is not None:
        return decorator(func)
    return decorator


@overload
def read_only(
    func: F,
    *,
    name: str | None = None,
    description: str | None = None,
) -> F: ...


@overload
def read_only(
    func: None = None,
    *,
    name: str | None = None,
    description: str | None = None,
) -> Callable[[F], F]: ...


def read_only(
    func: F | None = None,
    *,
    name: str | None = None,
    description: str | None = None,
) -> F | Callable[[F], F]:
    """Ultra-concise decorator for read-only tools (passed through and skipped on rollback)."""
    decorator = saga_tool(
        name=name,
        tier=ReversibilityTier.READ_ONLY,
        description=description,
    )
    if func is not None:
        return decorator(func)
    return decorator
