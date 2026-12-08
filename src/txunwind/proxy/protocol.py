"""Transport-agnostic JSON-RPC 2.0 / MCP interception pipeline."""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import weakref
from typing import TYPE_CHECKING, Any, Protocol

from pydantic import ValidationError

from txunwind.engine.saga import SagaEngine
from txunwind.errors import (
    CommitError,
    TransactionNotFoundError,
    TransactionStateError,
    TxUnwindError,
    UnclassifiedToolError,
)
from txunwind.models import (
    SagaManifest,
    TransactionMode,
)
from txunwind.proxy.meta_tools import META_TOOL_NAMES, get_meta_tool_definitions

if TYPE_CHECKING:
    from txunwind.engine.executor import AlertHandler
    from txunwind.store.base import WALStore

logger = logging.getLogger("txunwind.proxy")

_CURRENT_SESSION_ID: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "txunwind_mcp_session_id", default=None
)
_RAW_MCP_RESULTS: contextvars.ContextVar[dict[str, dict[str, Any]] | None] = contextvars.ContextVar(
    "txunwind_raw_mcp_results", default=None
)


def get_current_mcp_session_id() -> str | None:
    """Return the active client MCP session ID bound to the current async task, if any."""
    return _CURRENT_SESSION_ID.get()


def record_raw_mcp_result(idempotency_key: str, raw_result: dict[str, Any]) -> None:
    """Record an upstream MCP `tools/call` result for lossless pass-through to the client."""
    bucket = _RAW_MCP_RESULTS.get()
    if bucket is not None:
        bucket[idempotency_key] = raw_result


def recover_stale_inflight(
    store: WALStore,
    *,
    stale_after_seconds: float = 30.0,
) -> int:
    """Recover stale in-flight steps/items on proxy startup without clobbering sibling live proxies."""
    recover_fn = getattr(store, "recover_interrupted", None)
    if callable(recover_fn):
        try:
            summary = recover_fn(stale_after_seconds=stale_after_seconds)
        except TypeError:
            summary = recover_fn()
        if isinstance(summary, dict):
            return sum(int(v) for v in summary.values())
        if isinstance(summary, (list, tuple, set)):
            return len(summary)
        return int(summary) if isinstance(summary, int) else 0

    mark_fn: Any = store.mark_inflight_steps_unknown
    try:
        recovered = mark_fn(stale_after_seconds=stale_after_seconds)
    except TypeError:
        recovered = store.mark_inflight_steps_unknown()
    return len(recovered)


class MCPUpstream(Protocol):
    """Protocol implemented by stdio and HTTP upstream MCP transports."""

    async def send_request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        request_id: Any = None,
    ) -> dict[str, Any]:
        """Forward a JSON-RPC request and return the full JSON-RPC response object."""
        ...

    async def send_notification(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        """Forward a JSON-RPC notification (no id, no response expected)."""
        ...

    async def invoke(
        self,
        tool_name: str,
        args: dict[str, Any],
        *,
        tx_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]:
        """Invoke an upstream MCP tool via `tools/call` and extract structured output."""
        ...


def extract_mcp_tool_output(result: dict[str, Any]) -> dict[str, Any]:
    """Extract a normalized dictionary from an MCP `tools/call` result payload.

    Raises:
        RuntimeError: If the upstream MCP tool returned `isError: true`.
    """
    is_error = bool(result.get("isError", False))
    content = result.get("content")
    text_parts: list[str] = []
    if isinstance(content, list):
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text":
                text_parts.append(str(item.get("text", "")))

    combined_text = "\n".join(text_parts).strip()
    structured = result.get("structuredContent")

    if is_error:
        error_message = combined_text
        if combined_text:
            try:
                parsed_err = json.loads(combined_text)
            except json.JSONDecodeError:
                parsed_err = None
            if isinstance(parsed_err, dict) and isinstance(parsed_err.get("error"), str):
                error_message = parsed_err["error"]
        elif isinstance(structured, dict):
            if isinstance(structured.get("error"), str):
                error_message = structured["error"]
            else:
                error_message = json.dumps(structured, sort_keys=True, default=str)
        raise RuntimeError(error_message or "Upstream MCP tool returned isError=true")

    if isinstance(structured, dict):
        return dict(structured)

    if combined_text:
        try:
            parsed = json.loads(combined_text)
        except json.JSONDecodeError:
            return {"text": combined_text}
        if isinstance(parsed, dict):
            return parsed
        return {"result": parsed}

    # Avoid recursively nesting MCP result envelopes (e.g. empty content: [] or image-only blocks).
    if "content" in result or "isError" in result:
        return {}

    return dict(result)


def format_mcp_tool_result(
    payload: dict[str, Any],
    *,
    is_error: bool = False,
    meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Wrap a structured dictionary into a standard MCP `tools/call` response object."""
    text = json.dumps(payload, sort_keys=True, default=str)
    result: dict[str, Any] = {
        "content": [{"type": "text", "text": text}],
        "structuredContent": payload,
        "isError": is_error,
    }
    if meta:
        result["_meta"] = meta
    return result


def jsonrpc_result(request_id: Any, result: Any) -> dict[str, Any]:
    """Construct a JSON-RPC 2.0 success response."""
    return {"jsonrpc": "2.0", "id": request_id, "result": result}


def jsonrpc_error(
    request_id: Any,
    code: int,
    message: str,
    data: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Construct a JSON-RPC 2.0 error response."""
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": request_id, "error": err}


def _parse_int_arg(value: Any, *, name: str, minimum: int) -> int:
    """Strictly parse an integer meta-tool parameter (rejecting booleans and out-of-range values)."""
    if isinstance(value, bool):
        raise ValueError(f"Parameter '{name}' must be an integer, not boolean.")
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Parameter '{name}' must be an integer (got {value!r}).") from exc
    if parsed < minimum:
        raise ValueError(f"Parameter '{name}' must be >= {minimum} (got {parsed}).")
    return parsed


def _build_tx_error_hint(exc: TxUnwindError, tx_id: str) -> str | None:
    if isinstance(exc, (TransactionNotFoundError, UnclassifiedToolError)):
        return None
    if isinstance(exc, TransactionStateError) and "awaiting_approval" in str(exc):
        return (
            f"Transaction '{tx_id}' is awaiting approval. Call tx_diff(tx_id='{tx_id}'), "
            f"tx_commit(tx_id='{tx_id}'), tx_rollback(tx_id='{tx_id}'), or tx_begin() to start a new transaction."
        )
    if isinstance(exc, TransactionStateError):
        return f"Call tx_status(tx_id='{tx_id}') or tx_begin() to open a new active transaction."
    return (
        f"Call tx_rollback(tx_id='{tx_id}') or run "
        f"`txunwind rollback {tx_id}` to unwind prior mutations."
    )


class MCPProxyHandler:
    """Intercepts MCP JSON-RPC frames, injects tx metadata, and enforces Saga rules."""

    def __init__(
        self,
        *,
        store: WALStore,
        manifest: SagaManifest,
        upstream: MCPUpstream,
        dry_run: bool = False,
        auto_session: bool = True,
        inject_meta_tools: bool = True,
        alert_handler: AlertHandler | None = None,
    ) -> None:
        self.store = store
        self.manifest = manifest
        self.upstream = upstream
        self.dry_run = dry_run
        self.auto_session = auto_session
        self.inject_meta_tools = inject_meta_tools
        self.engine = SagaEngine(
            store=store,
            manifest=manifest,
            executor=upstream,
            alert_handler=alert_handler,
        )
        self._session_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = (
            weakref.WeakValueDictionary()
        )

    def _get_session_lock(self, session_id: str) -> asyncio.Lock:
        lock = self._session_locks.get(session_id)
        if lock is None:
            lock = asyncio.Lock()
            self._session_locks[session_id] = lock
        return lock

    async def handle_message(
        self,
        message: dict[str, Any],
        *,
        session_id: str,
        header_tx_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Process a single incoming JSON-RPC 2.0 message from an MCP client."""
        method = message.get("method")
        has_id = "id" in message
        request_id = message.get("id")
        has_params = "params" in message and message["params"] is not None
        params_raw = message.get("params")

        if not isinstance(method, str):
            if has_id:
                return jsonrpc_error(request_id, -32600, "Invalid Request: missing 'method'.")
            return None

        if has_params and not isinstance(params_raw, dict):
            if has_id:
                return jsonrpc_error(request_id, -32602, "Invalid params: expected JSON object.")
            return None

        params: dict[str, Any] | None = dict(params_raw) if isinstance(params_raw, dict) else None

        session_token = _CURRENT_SESSION_ID.set(session_id)
        try:
            # Notifications have no id -> forward transparently without returning a response.
            if not has_id:
                try:
                    await self.upstream.send_notification(method, params)
                except Exception as exc:
                    logger.warning("Upstream notification '%s' failed: %s", method, exc)
                return None

            if method == "tools/list":
                return await self._handle_tools_list(request_id, params)

            if method == "tools/call":
                return await self._handle_tools_call(
                    request_id,
                    params or {},
                    session_id=session_id,
                    header_tx_id=header_tx_id,
                )

            # Pass every other MCP method (initialize, ping, resources/*, prompts/*) through.
            try:
                upstream_resp = await self.upstream.send_request(
                    method, params, request_id=request_id
                )
            except Exception as exc:
                return jsonrpc_error(
                    request_id,
                    -32000,
                    f"Upstream MCP error on '{method}': {exc}",
                    data={"error_type": type(exc).__name__},
                )
            resp_copy = dict(upstream_resp)
            resp_copy["id"] = request_id
            return resp_copy
        finally:
            _CURRENT_SESSION_ID.reset(session_token)

    async def _handle_tools_list(
        self,
        request_id: Any,
        params: dict[str, Any] | None,
    ) -> dict[str, Any]:
        try:
            upstream_resp = await self.upstream.send_request(
                "tools/list", params, request_id=request_id
            )
        except Exception as exc:
            return jsonrpc_error(
                request_id,
                -32000,
                f"Upstream MCP error on 'tools/list': {exc}",
                data={"error_type": type(exc).__name__},
            )
        resp_copy = dict(upstream_resp)
        resp_copy["id"] = request_id
        # Inject meta-tools only on the initial page (not repeated on paginated cursor requests).
        is_paginated = params is not None and params.get("cursor") is not None
        if not self.inject_meta_tools or is_paginated or "result" not in resp_copy:
            return resp_copy

        result = resp_copy["result"]
        if isinstance(result, dict):
            result_copy = dict(result)
            raw_tools = result_copy.get("tools")
            existing_tools = list(raw_tools) if isinstance(raw_tools, list) else []
            existing_names = {str(t.get("name")) for t in existing_tools if isinstance(t, dict)}
            for meta_tool in get_meta_tool_definitions(dry_run_default=self.dry_run):
                if meta_tool["name"] not in existing_names:
                    existing_tools.append(meta_tool)
            result_copy["tools"] = existing_tools
            resp_copy["result"] = result_copy
        return resp_copy

    async def _handle_tools_call(
        self,
        request_id: Any,
        params: dict[str, Any],
        *,
        session_id: str,
        header_tx_id: str | None,
    ) -> dict[str, Any]:
        tool_name = params.get("name")
        if not isinstance(tool_name, str) or not tool_name:
            return jsonrpc_error(request_id, -32602, "Invalid params: 'name' is required.")

        raw_arguments = params.get("arguments")
        if raw_arguments is not None and not isinstance(raw_arguments, dict):
            return jsonrpc_error(
                request_id, -32602, "Invalid params: 'arguments' must be a JSON object."
            )
        arguments: dict[str, Any] = dict(raw_arguments) if isinstance(raw_arguments, dict) else {}
        meta = params.get("_meta")
        meta_dict: dict[str, Any] = dict(meta) if isinstance(meta, dict) else {}

        if self.inject_meta_tools and tool_name in META_TOOL_NAMES:
            return await self._handle_meta_tool(
                request_id,
                tool_name,
                arguments,
                session_id=session_id,
                header_tx_id=header_tx_id,
            )

        raw_meta_tx_id = meta_dict.get("tx_id")
        explicit_tx_id: str | None = (
            raw_meta_tx_id.strip()
            if isinstance(raw_meta_tx_id, str) and raw_meta_tx_id.strip()
            else header_tx_id
        )

        try:
            tx_id = await self._resolve_or_create_tx(
                session_id=session_id,
                explicit_tx_id=explicit_tx_id,
            )
        except Exception as exc:
            return jsonrpc_error(
                request_id,
                -32603,
                f"Internal proxy error resolving transaction: {exc}",
                data={"error_type": type(exc).__name__},
            )

        if tx_id is None:
            return jsonrpc_result(
                request_id,
                format_mcp_tool_result(
                    {
                        "error": (
                            "No active transaction for this session. Call 'tx_begin' first "
                            "or supply _meta.tx_id / X-Tx-Id."
                        )
                    },
                    is_error=True,
                ),
            )

        step_key_raw = meta_dict.get("step_key")
        step_key = str(step_key_raw) if step_key_raw is not None else None
        raw_results: dict[str, dict[str, Any]] = {}
        raw_token = _RAW_MCP_RESULTS.set(raw_results)
        try:
            call_result = await self.engine.call_tool(
                tx_id, tool_name, arguments, step_key=step_key
            )
        except TxUnwindError as exc:
            err_payload: dict[str, Any] = {
                "error": str(exc),
                "error_type": type(exc).__name__,
                "tx_id": tx_id,
            }
            hint = _build_tx_error_hint(exc, tx_id)
            if hint is not None:
                err_payload["hint"] = hint
            return jsonrpc_result(
                request_id,
                format_mcp_tool_result(
                    err_payload,
                    is_error=True,
                    meta={"txunwind": {"tx_id": tx_id}},
                ),
            )
        except Exception as exc:
            return jsonrpc_error(
                request_id,
                -32603,
                f"Internal proxy error calling '{tool_name}': {exc}",
                data={"error_type": type(exc).__name__},
            )
        finally:
            _RAW_MCP_RESULTS.reset(raw_token)

        txu_meta = {
            "tx_id": tx_id,
            "step_id": call_result.step.step_id,
            "step_index": call_result.step.step_index,
            "tier": call_result.step.tier.value,
            "idempotency_key": call_result.step.idempotency_key,
            "staged": call_result.staged,
            "deduped": call_result.deduped,
            "receipt_id": call_result.receipt_id,
        }

        raw_upstream = (
            raw_results.get(call_result.step.idempotency_key)
            if not call_result.staged and not call_result.deduped
            else None
        )
        if raw_upstream is not None:
            merged_result = dict(raw_upstream)
            existing_meta = merged_result.get("_meta")
            merged_meta = dict(existing_meta) if isinstance(existing_meta, dict) else {}
            merged_meta["txunwind"] = txu_meta
            merged_result["_meta"] = merged_meta
            return jsonrpc_result(request_id, merged_result)

        return jsonrpc_result(
            request_id,
            format_mcp_tool_result(
                call_result.output,
                is_error=False,
                meta={"txunwind": txu_meta},
            ),
        )

    async def _handle_meta_tool(
        self,
        request_id: Any,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        session_id: str,
        header_tx_id: str | None,
    ) -> dict[str, Any]:
        target_tx_id: str | None = None
        try:
            if tool_name == "tx_begin":
                dry_run_raw = arguments.get("dry_run")
                dry_run = self.dry_run if dry_run_raw is None else bool(dry_run_raw)
                limits = self.manifest.defaults.model_copy(deep=True)
                if "max_steps" in arguments and arguments["max_steps"] is not None:
                    limits.max_steps = _parse_int_arg(
                        arguments["max_steps"], name="max_steps", minimum=1
                    )
                if "max_mutations" in arguments and arguments["max_mutations"] is not None:
                    limits.max_mutations = _parse_int_arg(
                        arguments["max_mutations"], name="max_mutations", minimum=0
                    )
                label = str(arguments["label"]) if arguments.get("label") else None
                async with self._get_session_lock(session_id):
                    tx = await asyncio.to_thread(
                        self.engine.begin,
                        mode=TransactionMode.DRY_RUN if dry_run else TransactionMode.NORMAL,
                        session_id=session_id,
                        label=label,
                        limits=limits,
                    )
                return jsonrpc_result(
                    request_id,
                    format_mcp_tool_result(
                        {
                            "tx_id": tx.tx_id,
                            "status": tx.status.value,
                            "mode": tx.mode.value,
                        },
                        meta={"txunwind": {"tx_id": tx.tx_id}},
                    ),
                )

            raw_arg_tx = arguments.get("tx_id")
            explicit_tx = (
                raw_arg_tx.strip()
                if isinstance(raw_arg_tx, str) and raw_arg_tx.strip()
                else header_tx_id
            )
            target_tx_id = await self._resolve_existing_tx(
                session_id=session_id,
                explicit_tx_id=explicit_tx,
            )
            if target_tx_id is None:
                return jsonrpc_result(
                    request_id,
                    format_mcp_tool_result(
                        {"error": "No active transaction found. Specify tx_id or call tx_begin."},
                        is_error=True,
                    ),
                )

            if tool_name == "tx_diff":
                diff_result = await asyncio.to_thread(
                    lambda: format_mcp_tool_result(
                        self.engine.diff(target_tx_id).model_dump(mode="json"),
                        meta={"txunwind": {"tx_id": target_tx_id}},
                    )
                )
                return jsonrpc_result(request_id, diff_result)

            if tool_name == "tx_commit":
                retry_failed = bool(arguments.get("retry_failed", False))
                commit_res = await self.engine.commit(target_tx_id, retry_failed=retry_failed)
                return jsonrpc_result(
                    request_id,
                    format_mcp_tool_result(
                        {
                            "tx_id": commit_res.transaction.tx_id,
                            "status": commit_res.transaction.status.value,
                            "dispatched_outbox": len(commit_res.dispatched),
                            "failed_outbox": len(commit_res.failed),
                        },
                        meta={"txunwind": {"tx_id": target_tx_id}},
                    ),
                )

            if tool_name == "tx_rollback":
                reason = str(arguments["reason"]) if arguments.get("reason") else None
                rb_res = await self.engine.rollback(target_tx_id, reason=reason)
                return jsonrpc_result(
                    request_id,
                    format_mcp_tool_result(
                        {
                            "tx_id": rb_res.transaction.tx_id,
                            "status": rb_res.transaction.status.value,
                            "discarded_outbox": len(rb_res.discarded_outbox),
                            "already_dispatched_outbox": len(rb_res.already_dispatched_outbox),
                            "compensated_steps": len(rb_res.compensated_steps),
                            "dlq_count": len(rb_res.dlq_items),
                        },
                        meta={"txunwind": {"tx_id": target_tx_id}},
                    ),
                )

            # tx_status: offload SQLite reads, Pydantic dump, and JSON encoding off the event loop.
            def _load_status_result(tx_key: str) -> dict[str, Any]:
                tx_obj = self.engine.get_transaction(tx_key)
                steps = self.store.list_steps(tx_key)
                outbox = self.store.list_outbox_items(tx_key)
                dlq = self.store.list_dlq_items(tx_id=tx_key)
                payload = {
                    "transaction": tx_obj.model_dump(mode="json"),
                    "steps": [s.model_dump(mode="json") for s in steps],
                    "outbox": [o.model_dump(mode="json") for o in outbox],
                    "dlq": [d.model_dump(mode="json") for d in dlq],
                }
                return format_mcp_tool_result(payload, meta={"txunwind": {"tx_id": tx_key}})

            status_result = await asyncio.to_thread(_load_status_result, target_tx_id)
            return jsonrpc_result(request_id, status_result)
        except (ValueError, TypeError, ValidationError) as exc:
            return jsonrpc_result(
                request_id,
                format_mcp_tool_result(
                    {"error": str(exc), "error_type": "InvalidArguments"},
                    is_error=True,
                ),
            )
        except CommitError as exc:
            return jsonrpc_result(
                request_id,
                format_mcp_tool_result(
                    {
                        "error": str(exc),
                        "error_type": type(exc).__name__,
                        "tx_id": exc.tx_id,
                        "dispatched_ids": list(exc.dispatched_ids),
                        "failed_ids": list(exc.failed_ids),
                    },
                    is_error=True,
                    meta={"txunwind": {"tx_id": exc.tx_id}},
                ),
            )
        except TxUnwindError as exc:
            meta_out = {"txunwind": {"tx_id": target_tx_id}} if target_tx_id else None
            return jsonrpc_result(
                request_id,
                format_mcp_tool_result(
                    {"error": str(exc), "error_type": type(exc).__name__},
                    is_error=True,
                    meta=meta_out,
                ),
            )
        except Exception as exc:
            return jsonrpc_error(
                request_id,
                -32603,
                f"Internal proxy error in '{tool_name}': {exc}",
                data={"error_type": type(exc).__name__},
            )

    async def _resolve_existing_tx(
        self,
        *,
        session_id: str,
        explicit_tx_id: Any,
    ) -> str | None:
        if isinstance(explicit_tx_id, str) and explicit_tx_id.strip():
            return explicit_tx_id.strip()
        active = await asyncio.to_thread(self.store.get_active_transaction_for_session, session_id)
        return active.tx_id if active is not None else None

    async def _resolve_or_create_tx(
        self,
        *,
        session_id: str,
        explicit_tx_id: Any,
    ) -> str | None:
        if isinstance(explicit_tx_id, str) and explicit_tx_id.strip():
            return explicit_tx_id.strip()
        lock = self._get_session_lock(session_id)
        async with lock:
            active = await asyncio.to_thread(
                self.store.get_active_transaction_for_session, session_id
            )
            if active is not None:
                return active.tx_id
            if not self.auto_session:
                return None
            tx = await asyncio.to_thread(
                self.engine.begin,
                mode=TransactionMode.DRY_RUN if self.dry_run else TransactionMode.NORMAL,
                session_id=session_id,
                label=f"mcp-session:{session_id}",
            )
            return tx.tx_id
