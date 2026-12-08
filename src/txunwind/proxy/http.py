"""Localhost-bound Streamable HTTP / SSE MCP Proxy for txunwind."""

from __future__ import annotations

import json
import sys
from typing import TYPE_CHECKING, Any

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from txunwind import __version__
from txunwind.errors import TxUnwindError
from txunwind.models import SagaManifest, new_id
from txunwind.proxy.protocol import (
    MCPProxyHandler,
    MCPUpstream,
    extract_mcp_tool_output,
    jsonrpc_error,
)
from txunwind.store.sqlite import SQLiteWALStore

if TYPE_CHECKING:
    from pathlib import Path

    from starlette.requests import Request

    from txunwind.store.base import WALStore

_LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}


def _parse_sse_jsonrpc(body_text: str) -> dict[str, Any]:
    """Extract the last JSON-RPC payload from a text/event-stream response."""
    last_payload: dict[str, Any] | None = None
    data_lines: list[str] = []

    def _flush() -> None:
        nonlocal last_payload
        if not data_lines:
            return
        raw = "\n".join(data_lines).strip()
        data_lines.clear()
        if not raw or raw == "[DONE]":
            return
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            last_payload = parsed

    for line in body_text.splitlines():
        if line.startswith("data:"):
            data_lines.append(line.removeprefix("data:").lstrip())
        elif line.strip() == "":
            _flush()
    _flush()

    if last_payload is None:
        raise RuntimeError("Upstream SSE response contained no JSON-RPC payload.")
    return last_payload


class HttpUpstreamClient:
    """Async Streamable HTTP / SSE JSON-RPC 2.0 client to an upstream MCP HTTP server."""

    def __init__(
        self,
        upstream_url: str,
        *,
        headers: dict[str, str] | None = None,
        timeout: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.upstream_url = upstream_url
        self._headers = dict(headers or {})
        self._timeout = timeout
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        self._upstream_session_id: str | None = None
        self._next_id = 0

    async def start(self) -> None:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=self._timeout,
                transport=self._transport,
            )

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _build_headers(self) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            **self._headers,
        }
        if self._upstream_session_id:
            headers["Mcp-Session-Id"] = self._upstream_session_id
        return headers

    async def send_request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        request_id: Any = None,
    ) -> dict[str, Any]:
        if self._client is None:
            await self.start()
        assert self._client is not None

        if request_id is None:
            self._next_id += 1
            request_id = f"txu_http_{self._next_id}"

        payload: dict[str, Any] = {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
        }
        if params is not None:
            payload["params"] = params

        resp = await self._client.post(
            self.upstream_url,
            json=payload,
            headers=self._build_headers(),
        )
        resp.raise_for_status()

        sess_hdr = resp.headers.get("mcp-session-id")
        if sess_hdr:
            self._upstream_session_id = sess_hdr

        content_type = resp.headers.get("content-type", "").lower()
        if "text/event-stream" in content_type:
            return _parse_sse_jsonrpc(resp.text)

        data = resp.json()
        if not isinstance(data, dict):
            raise RuntimeError("Upstream HTTP MCP response was not a JSON object.")
        return data

    async def send_notification(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        if self._client is None:
            await self.start()
        assert self._client is not None

        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params

        resp = await self._client.post(
            self.upstream_url,
            json=payload,
            headers=self._build_headers(),
        )
        resp.raise_for_status()

    async def invoke(
        self,
        tool_name: str,
        args: dict[str, Any],
        *,
        tx_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]:
        resp = await self.send_request(
            "tools/call",
            {
                "name": tool_name,
                "arguments": args,
                "_meta": {"tx_id": tx_id, "idempotency_key": idempotency_key},
            },
        )
        if "error" in resp:
            err = resp["error"]
            msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
            raise RuntimeError(f"Upstream JSON-RPC error calling '{tool_name}': {msg}")
        result = resp.get("result")
        if not isinstance(result, dict):
            return {"result": result}
        return extract_mcp_tool_output(result)


def create_http_proxy_app(
    *,
    store: WALStore,
    manifest: SagaManifest,
    upstream: MCPUpstream,
    dry_run: bool = False,
    auto_session: bool = True,
    inject_meta_tools: bool = True,
) -> Starlette:
    """Create a Starlette ASGI application for the localhost Streamable HTTP MCP Proxy."""
    handler = MCPProxyHandler(
        store=store,
        manifest=manifest,
        upstream=upstream,
        dry_run=dry_run,
        auto_session=auto_session,
        inject_meta_tools=inject_meta_tools,
    )

    async def mcp_endpoint(request: Request) -> Response:
        try:
            body = await request.json()
        except Exception as exc:
            return JSONResponse(
                jsonrpc_error(None, -32700, f"Parse error: {exc}"),
                status_code=400,
            )

        if not isinstance(body, dict):
            return JSONResponse(
                jsonrpc_error(None, -32600, "Invalid Request: expected JSON object."),
                status_code=400,
            )

        session_id = request.headers.get("mcp-session-id") or new_id("sess")
        header_tx_id = request.headers.get("x-tx-id")

        response_obj = await handler.handle_message(
            body,
            session_id=session_id,
            header_tx_id=header_tx_id,
        )
        resp_headers = {"Mcp-Session-Id": session_id}
        if response_obj is None:
            return Response(status_code=202, headers=resp_headers)

        result_obj = response_obj.get("result")
        if isinstance(result_obj, dict):
            meta = result_obj.get("_meta")
            if isinstance(meta, dict):
                txu = meta.get("txunwind")
                if isinstance(txu, dict) and txu.get("tx_id"):
                    resp_headers["X-Tx-Id"] = str(txu["tx_id"])

        return JSONResponse(response_obj, headers=resp_headers)

    async def health(_: Request) -> Response:
        return JSONResponse({"status": "ok", "service": "txunwind-proxy", "version": __version__})

    async def tx_status(request: Request) -> Response:
        tx_id = request.path_params["tx_id"]
        try:
            tx = handler.engine.get_transaction(tx_id)
        except TxUnwindError as exc:
            return JSONResponse({"error": str(exc)}, status_code=404)
        return JSONResponse(
            {
                "transaction": tx.model_dump(mode="json"),
                "steps": [s.model_dump(mode="json") for s in store.list_steps(tx_id)],
                "outbox": [o.model_dump(mode="json") for o in store.list_outbox_items(tx_id)],
                "dlq": [d.model_dump(mode="json") for d in store.list_dlq_items(tx_id=tx_id)],
            }
        )

    async def tx_diff(request: Request) -> Response:
        tx_id = request.path_params["tx_id"]
        try:
            diff = handler.engine.diff(tx_id)
        except TxUnwindError as exc:
            return JSONResponse({"error": str(exc)}, status_code=404)
        return JSONResponse(diff.model_dump(mode="json"))

    async def tx_commit(request: Request) -> Response:
        tx_id = request.path_params["tx_id"]
        retry_failed = request.query_params.get("retry_failed", "").lower() in {"1", "true", "yes"}
        try:
            res = await handler.engine.commit(tx_id, retry_failed=retry_failed)
        except TxUnwindError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse(res.model_dump(mode="json"))

    async def tx_rollback(request: Request) -> Response:
        tx_id = request.path_params["tx_id"]
        reason = request.query_params.get("reason")
        try:
            res = await handler.engine.rollback(tx_id, reason=reason)
        except TxUnwindError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse(res.model_dump(mode="json"))

    return Starlette(
        routes=[
            Route("/", mcp_endpoint, methods=["POST"]),
            Route("/mcp", mcp_endpoint, methods=["POST"]),
            Route("/health", health, methods=["GET"]),
            Route("/tx/{tx_id}/status", tx_status, methods=["GET"]),
            Route("/tx/{tx_id}/diff", tx_diff, methods=["GET"]),
            Route("/tx/{tx_id}/commit", tx_commit, methods=["POST"]),
            Route("/tx/{tx_id}/rollback", tx_rollback, methods=["POST"]),
        ]
    )


def run_http_proxy(
    *,
    upstream_url: str,
    manifest: SagaManifest,
    db_path: str | Path = ".txunwind/txunwind.db",
    host: str = "127.0.0.1",
    port: int = 8765,
    dry_run: bool = False,
    auto_session: bool = True,
    inject_meta_tools: bool = True,
) -> None:
    """Run the Streamable HTTP MCP proxy via Uvicorn (bound to 127.0.0.1 by default)."""
    if host not in _LOOPBACK_HOSTS:
        sys.stderr.write(
            f"[txunwind WARNING] Binding HTTP proxy to non-loopback host '{host}'. "
            "Ensure TLS and authentication are enforced in front of this proxy.\n"
        )

    upstream = HttpUpstreamClient(upstream_url)
    with SQLiteWALStore(db_path) as store:
        recovered = store.mark_inflight_steps_unknown()
        if recovered:
            sys.stderr.write(
                f"[txunwind] Crash recovery: marked {len(recovered)} interrupted in-flight "
                "step(s) as 'unknown'.\n"
            )
        sys.stderr.write(
            f"[txunwind] HTTP MCP proxy listening on http://{host}:{port}/mcp "
            f"-> {upstream_url} (WAL: {store.db_path})\n"
        )
        sys.stderr.flush()
        app = create_http_proxy_app(
            store=store,
            manifest=manifest,
            upstream=upstream,
            dry_run=dry_run,
            auto_session=auto_session,
            inject_meta_tools=inject_meta_tools,
        )
        uvicorn.run(app, host=host, port=port, log_level="warning")
