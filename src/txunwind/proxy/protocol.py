"""Transport-agnostic JSON-RPC 2.0 / MCP interception pipeline."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Protocol

from txunwind.engine.saga import SagaEngine
from txunwind.errors import TxUnwindError
from txunwind.models import (
    SagaManifest,
    TransactionMode,
)
from txunwind.proxy.meta_tools import META_TOOL_NAMES, get_meta_tool_definitions

if TYPE_CHECKING:
    from txunwind.engine.executor import AlertHandler
    from txunwind.store.base import WALStore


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

    if is_error:
        error_message = combined_text
        if combined_text:
            try:
                parsed_err = json.loads(combined_text)
            except json.JSONDecodeError:
                parsed_err = None
            if isinstance(parsed_err, dict) and isinstance(parsed_err.get("error"), str):
                error_message = parsed_err["error"]
        raise RuntimeError(error_message or "Upstream MCP tool returned isError=true")

    structured = result.get("structuredContent")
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
        params_raw = message.get("params")
        params: dict[str, Any] = dict(params_raw) if isinstance(params_raw, dict) else {}

        if not isinstance(method, str):
            if has_id:
                return jsonrpc_error(request_id, -32600, "Invalid Request: missing 'method'.")
            return None

        # Notifications have no id -> forward transparently without returning a response.
        if not has_id:
            await self.upstream.send_notification(method, params or None)
            return None

        if method == "tools/list":
            return await self._handle_tools_list(request_id, params)

        if method == "tools/call":
            return await self._handle_tools_call(
                request_id,
                params,
                session_id=session_id,
                header_tx_id=header_tx_id,
            )

        # Pass every other MCP method (initialize, ping, resources/*, prompts/*) through.
        upstream_resp = await self.upstream.send_request(
            method, params or None, request_id=request_id
        )
        upstream_resp["id"] = request_id
        return upstream_resp

    async def _handle_tools_list(
        self,
        request_id: Any,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        upstream_resp = await self.upstream.send_request(
            "tools/list", params or None, request_id=request_id
        )
        upstream_resp["id"] = request_id
        if not self.inject_meta_tools or "result" not in upstream_resp:
            return upstream_resp

        result = upstream_resp["result"]
        if isinstance(result, dict):
            existing_tools = list(result.get("tools", []))
            existing_names = {str(t.get("name")) for t in existing_tools if isinstance(t, dict)}
            for meta_tool in get_meta_tool_definitions():
                if meta_tool["name"] not in existing_names:
                    existing_tools.append(meta_tool)
            result["tools"] = existing_tools
        return upstream_resp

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

        tx_id = self._resolve_or_create_tx(
            session_id=session_id,
            explicit_tx_id=meta_dict.get("tx_id") or header_tx_id,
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

        step_key = str(meta_dict["step_key"]) if "step_key" in meta_dict else None
        try:
            call_result = await self.engine.call_tool(
                tx_id, tool_name, arguments, step_key=step_key
            )
        except TxUnwindError as exc:
            return jsonrpc_result(
                request_id,
                format_mcp_tool_result(
                    {
                        "error": str(exc),
                        "error_type": type(exc).__name__,
                        "tx_id": tx_id,
                        "hint": (
                            f"Call tx_rollback(tx_id='{tx_id}') or run "
                            f"`txunwind rollback {tx_id}` to unwind prior mutations."
                        ),
                    },
                    is_error=True,
                    meta={"txunwind": {"tx_id": tx_id}},
                ),
            )

        return jsonrpc_result(
            request_id,
            format_mcp_tool_result(
                call_result.output,
                is_error=False,
                meta={
                    "txunwind": {
                        "tx_id": tx_id,
                        "step_id": call_result.step.step_id,
                        "step_index": call_result.step.step_index,
                        "tier": call_result.step.tier.value,
                        "idempotency_key": call_result.step.idempotency_key,
                        "staged": call_result.staged,
                        "deduped": call_result.deduped,
                        "receipt_id": call_result.receipt_id,
                    }
                },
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
        try:
            if tool_name == "tx_begin":
                dry_run = bool(arguments.get("dry_run", self.dry_run))
                limits = self.manifest.defaults.model_copy(deep=True)
                if "max_steps" in arguments and arguments["max_steps"] is not None:
                    limits.max_steps = int(arguments["max_steps"])
                if "max_mutations" in arguments and arguments["max_mutations"] is not None:
                    limits.max_mutations = int(arguments["max_mutations"])
                tx = self.engine.begin(
                    mode=TransactionMode.DRY_RUN if dry_run else TransactionMode.NORMAL,
                    session_id=session_id,
                    label=str(arguments["label"]) if arguments.get("label") else None,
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

            target_tx_id = self._resolve_existing_tx(
                session_id=session_id,
                explicit_tx_id=arguments.get("tx_id") or header_tx_id,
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
                diff = self.engine.diff(target_tx_id)
                return jsonrpc_result(
                    request_id,
                    format_mcp_tool_result(
                        diff.model_dump(mode="json"),
                        meta={"txunwind": {"tx_id": target_tx_id}},
                    ),
                )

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
                            "compensated_steps": len(rb_res.compensated_steps),
                            "dlq_count": len(rb_res.dlq_items),
                        },
                        meta={"txunwind": {"tx_id": target_tx_id}},
                    ),
                )

            # tx_status
            tx = self.engine.get_transaction(target_tx_id)
            steps = self.store.list_steps(target_tx_id)
            outbox = self.store.list_outbox_items(target_tx_id)
            dlq = self.store.list_dlq_items(tx_id=target_tx_id)
            return jsonrpc_result(
                request_id,
                format_mcp_tool_result(
                    {
                        "transaction": tx.model_dump(mode="json"),
                        "steps": [s.model_dump(mode="json") for s in steps],
                        "outbox": [o.model_dump(mode="json") for o in outbox],
                        "dlq": [d.model_dump(mode="json") for d in dlq],
                    },
                    meta={"txunwind": {"tx_id": target_tx_id}},
                ),
            )
        except TxUnwindError as exc:
            return jsonrpc_result(
                request_id,
                format_mcp_tool_result(
                    {"error": str(exc), "error_type": type(exc).__name__},
                    is_error=True,
                ),
            )

    def _resolve_existing_tx(
        self,
        *,
        session_id: str,
        explicit_tx_id: Any,
    ) -> str | None:
        if isinstance(explicit_tx_id, str) and explicit_tx_id.strip():
            return explicit_tx_id.strip()
        active = self.store.get_active_transaction_for_session(session_id)
        return active.tx_id if active is not None else None

    def _resolve_or_create_tx(
        self,
        *,
        session_id: str,
        explicit_tx_id: Any,
    ) -> str | None:
        existing = self._resolve_existing_tx(
            session_id=session_id,
            explicit_tx_id=explicit_tx_id,
        )
        if existing is not None:
            return existing
        if not self.auto_session:
            return None
        tx = self.engine.begin(
            mode=TransactionMode.DRY_RUN if self.dry_run else TransactionMode.NORMAL,
            session_id=session_id,
            label=f"mcp-session:{session_id}",
        )
        return tx.tx_id
