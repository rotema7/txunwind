"""Localhost-bound Streamable HTTP / SSE MCP Proxy for txunwind."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from typing import TYPE_CHECKING, Any

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from txunwind import __version__
from txunwind.errors import CommitError, TransactionNotFoundError, TxUnwindError
from txunwind.models import SagaManifest, new_id
from txunwind.proxy.protocol import (
    MCPProxyHandler,
    MCPUpstream,
    extract_mcp_tool_output,
    get_current_mcp_session_id,
    jsonrpc_error,
    record_raw_mcp_result,
    recover_stale_inflight,
)
from txunwind.store.loader import open_wal_store

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from starlette.requests import Request

    from txunwind.engine.executor import AlertHandler
    from txunwind.store.base import WALStore

_LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}
_DEFAULT_SESSION_KEY = "__default__"
_MAX_TRACKED_SESSIONS = 4096


class _IncrementalSSEParser:
    """W3C-compliant incremental SSE parser for JSON-RPC 2.0 payloads.

    Splits strictly on ``\\r\\n``, ``\\n``, or ``\\r`` (preserving RFC 8259 valid
    ``\\u2028``/``\\u2029`` inside JSON strings), strips at most one leading space
    after ``data:``, skips non-JSON events and JSON-RPC notifications, and signals
    completion as soon as a matching JSON-RPC response arrives.
    """

    def __init__(self, *, expected_id: Any = None) -> None:
        self._expected_id = expected_id
        self._buf = ""
        self._pending_cr = False
        self._data_lines: list[str] = []
        self.matched: dict[str, Any] | None = None
        self.last_response: dict[str, Any] | None = None
        self.last_dict: dict[str, Any] | None = None

    def feed(self, chunk: str) -> dict[str, Any] | None:
        """Feed a text chunk and return immediately if the target JSON-RPC response arrived."""
        if not chunk:
            return self.matched
        text = chunk
        if self._pending_cr:
            self._pending_cr = False
            if text.startswith("\n"):
                text = text[1:]
        self._buf += text

        pos = 0
        n = len(self._buf)
        while pos < n:
            idx_n = self._buf.find("\n", pos)
            idx_r = self._buf.find("\r", pos)
            if idx_n == -1 and idx_r == -1:
                break
            if idx_r != -1 and (idx_n == -1 or idx_r < idx_n):
                line = self._buf[pos:idx_r]
                if idx_r + 1 < n:
                    pos = idx_r + 2 if self._buf[idx_r + 1] == "\n" else idx_r + 1
                else:
                    pos = idx_r + 1
                    self._pending_cr = True
            else:
                line = self._buf[pos:idx_n]
                pos = idx_n + 1

            self._process_line(line)
            if self.matched is not None:
                self._buf = self._buf[pos:]
                return self.matched

        if pos > 0:
            self._buf = self._buf[pos:]
        return self.matched

    def finish(self) -> dict[str, Any] | None:
        """Flush any trailing buffered line/event at EOF and return the best JSON-RPC payload."""
        if self._buf:
            self._process_line(self._buf)
            self._buf = ""
        self._flush_event()
        return self.matched or self.last_response or self.last_dict

    def _process_line(self, line: str) -> None:
        if line == "":
            self._flush_event()
            return
        if line.startswith(":"):
            return
        if line.startswith("data:"):
            value = line[5:]
            if value.startswith(" "):
                value = value[1:]
            self._data_lines.append(value)

    def _flush_event(self) -> None:
        if not self._data_lines:
            return
        raw = "\n".join(self._data_lines)
        self._data_lines.clear()
        stripped = raw.strip()
        if not stripped or stripped == "[DONE]":
            return
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return
        if not isinstance(parsed, dict):
            return
        # Ignore server-to-client JSON-RPC notifications so they never clobber a response.
        if "method" in parsed and "id" not in parsed:
            return

        is_rpc_response = "result" in parsed or "error" in parsed
        if (
            self._expected_id is not None
            and "id" in parsed
            and str(parsed["id"]) == str(self._expected_id)
            and is_rpc_response
        ):
            self.matched = parsed
            return
        if is_rpc_response:
            self.last_response = parsed
            if self._expected_id is None:
                self.matched = parsed
            return
        self.last_dict = parsed


def _parse_sse_jsonrpc(body_text: str, *, expected_id: Any = None) -> dict[str, Any]:
    """Extract the matching JSON-RPC response payload from a text/event-stream body."""
    parser = _IncrementalSSEParser(expected_id=expected_id)
    parser.feed(body_text)
    payload = parser.finish()
    if payload is None:
        raise RuntimeError("Upstream SSE response contained no JSON-RPC payload.")
    return payload


class HttpUpstreamClient:
    """Async Streamable HTTP / SSE JSON-RPC 2.0 client to an upstream MCP HTTP server."""

    def __init__(
        self,
        upstream_url: str,
        *,
        headers: dict[str, str] | None = None,
        timeout: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
        max_sessions: int = _MAX_TRACKED_SESSIONS,
    ) -> None:
        self.upstream_url = upstream_url
        self._headers = dict(headers or {})
        self._timeout = timeout
        self._transport = transport
        self._max_sessions = max(1, max_sessions)
        self._client: httpx.AsyncClient | None = None
        self._start_lock = asyncio.Lock()
        self._session_map: dict[str, str] = {}
        self._next_id = 0

    async def start(self) -> None:
        async with self._start_lock:
            if self._client is None:
                self._client = httpx.AsyncClient(
                    timeout=self._timeout,
                    transport=self._transport,
                )

    async def close(self) -> None:
        client = self._client
        self._client = None
        self._session_map.clear()
        if client is not None:
            await client.aclose()

    def _resolve_client_session(self, session_id: str | None) -> str:
        return session_id or get_current_mcp_session_id() or _DEFAULT_SESSION_KEY

    def _record_upstream_session(self, client_sid: str, upstream_sid: str) -> None:
        if client_sid in self._session_map:
            self._session_map.pop(client_sid, None)
        elif len(self._session_map) >= self._max_sessions:
            oldest = next(iter(self._session_map))
            self._session_map.pop(oldest, None)
        self._session_map[client_sid] = upstream_sid

    def _build_headers(self, *, client_sid: str, include_session: bool = True) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            **self._headers,
        }
        if include_session:
            up_sid = self._session_map.get(client_sid)
            if up_sid:
                headers["Mcp-Session-Id"] = up_sid
        return headers

    async def close_session(self, session_id: str) -> None:
        """Clean up tracked upstream session state and notify upstream via HTTP DELETE."""
        up_sid = self._session_map.pop(session_id, None)
        if up_sid and self._client is not None:
            headers = {**self._headers, "Mcp-Session-Id": up_sid}
            with contextlib.suppress(httpx.HTTPError, RuntimeError):
                await self._client.delete(self.upstream_url, headers=headers)

    async def send_request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        request_id: Any = None,
        session_id: str | None = None,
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

        client_sid = self._resolve_client_session(session_id)
        # Never attach a prior session's Mcp-Session-Id when initializing a fresh session.
        include_session = method != "initialize"

        async with self._client.stream(
            "POST",
            self.upstream_url,
            json=payload,
            headers=self._build_headers(client_sid=client_sid, include_session=include_session),
        ) as resp:
            sess_hdr = resp.headers.get("mcp-session-id")
            if sess_hdr:
                self._record_upstream_session(client_sid, sess_hdr)

            if resp.status_code >= 400:
                await resp.aread()
                # Some MCP servers return JSON-RPC error payloads with HTTP 4xx/5xx status codes.
                with contextlib.suppress(Exception):
                    err_body = resp.json()
                    if isinstance(err_body, dict) and "error" in err_body:
                        return err_body
                resp.raise_for_status()

            content_type = resp.headers.get("content-type", "").lower()
            if "text/event-stream" in content_type:
                parser = _IncrementalSSEParser(expected_id=request_id)
                async for chunk in resp.aiter_text():
                    matched = parser.feed(chunk)
                    if matched is not None:
                        return matched
                final_payload = parser.finish()
                if final_payload is None:
                    raise RuntimeError("Upstream SSE response contained no JSON-RPC payload.")
                return final_payload

            await resp.aread()
            data = resp.json()
            if not isinstance(data, dict):
                raise RuntimeError("Upstream HTTP MCP response was not a JSON object.")
            return data

    async def send_notification(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        session_id: str | None = None,
    ) -> None:
        if self._client is None:
            await self.start()
        assert self._client is not None

        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params

        client_sid = self._resolve_client_session(session_id)
        resp = await self._client.post(
            self.upstream_url,
            json=payload,
            headers=self._build_headers(client_sid=client_sid, include_session=True),
        )
        sess_hdr = resp.headers.get("mcp-session-id")
        if sess_hdr:
            self._record_upstream_session(client_sid, sess_hdr)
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
        output = extract_mcp_tool_output(result)
        record_raw_mcp_result(idempotency_key, result)
        return output


def _extract_tx_id_header(response_obj: dict[str, Any]) -> str | None:
    result_obj = response_obj.get("result")
    if isinstance(result_obj, dict):
        meta = result_obj.get("_meta")
        if isinstance(meta, dict):
            txu = meta.get("txunwind")
            if isinstance(txu, dict) and txu.get("tx_id"):
                return str(txu["tx_id"])
    return None


def create_http_proxy_app(
    *,
    store: WALStore,
    manifest: SagaManifest,
    upstream: MCPUpstream,
    dry_run: bool = False,
    auto_session: bool = True,
    inject_meta_tools: bool = True,
    alert_handler: AlertHandler | None = None,
) -> Starlette:
    """Create a Starlette ASGI application for the localhost Streamable HTTP MCP Proxy."""
    handler = MCPProxyHandler(
        store=store,
        manifest=manifest,
        upstream=upstream,
        dry_run=dry_run,
        auto_session=auto_session,
        inject_meta_tools=inject_meta_tools,
        alert_handler=alert_handler,
    )

    @contextlib.asynccontextmanager
    async def lifespan(_app: Starlette) -> AsyncIterator[None]:
        start_fn = getattr(upstream, "start", None)
        if callable(start_fn):
            await start_fn()
        try:
            yield
        finally:
            close_fn = getattr(upstream, "close", None)
            if callable(close_fn):
                await close_fn()

    async def _dispatch_single(
        item: dict[str, Any],
        *,
        session_id: str,
        header_tx_id: str | None,
    ) -> dict[str, Any] | None:
        try:
            return await handler.handle_message(
                item,
                session_id=session_id,
                header_tx_id=header_tx_id,
            )
        except Exception as exc:
            if "id" in item:
                return jsonrpc_error(
                    item.get("id"),
                    -32603,
                    f"Internal proxy error: {exc}",
                    data={"error_type": type(exc).__name__},
                )
            return None

    async def mcp_endpoint(request: Request) -> Response:
        try:
            body = await request.json()
        except Exception as exc:
            return JSONResponse(
                jsonrpc_error(None, -32700, f"Parse error: {exc}"),
                status_code=400,
            )

        raw_sid = request.headers.get("mcp-session-id")
        session_id = raw_sid.strip() if raw_sid and raw_sid.strip() else new_id("sess")
        header_tx_id = request.headers.get("x-tx-id")
        resp_headers = {"Mcp-Session-Id": session_id}

        if isinstance(body, list):
            if not body:
                return JSONResponse(
                    jsonrpc_error(None, -32600, "Invalid Request: empty batch."),
                    status_code=400,
                    headers=resp_headers,
                )
            responses: list[dict[str, Any]] = []
            for item in body:
                if not isinstance(item, dict):
                    responses.append(
                        jsonrpc_error(None, -32600, "Invalid Request: expected JSON object.")
                    )
                else:
                    res_item = await _dispatch_single(
                        item, session_id=session_id, header_tx_id=header_tx_id
                    )
                    if res_item is not None:
                        responses.append(res_item)
                        tx_hdr = _extract_tx_id_header(res_item)
                        if tx_hdr:
                            resp_headers["X-Tx-Id"] = tx_hdr
            if not responses:
                return Response(status_code=202, headers=resp_headers)
            return JSONResponse(responses, headers=resp_headers)

        if not isinstance(body, dict):
            return JSONResponse(
                jsonrpc_error(None, -32600, "Invalid Request: expected JSON object."),
                status_code=400,
                headers=resp_headers,
            )

        response_obj = await _dispatch_single(
            body, session_id=session_id, header_tx_id=header_tx_id
        )
        if response_obj is None:
            return Response(status_code=202, headers=resp_headers)

        tx_hdr = _extract_tx_id_header(response_obj)
        if tx_hdr:
            resp_headers["X-Tx-Id"] = tx_hdr

        return JSONResponse(response_obj, headers=resp_headers)

    async def mcp_delete_session(request: Request) -> Response:
        raw_sid = request.headers.get("mcp-session-id")
        if raw_sid and raw_sid.strip():
            close_sess_fn = getattr(upstream, "close_session", None)
            if callable(close_sess_fn):
                await close_sess_fn(raw_sid.strip())
        return Response(status_code=204)

    async def health(_: Request) -> Response:
        return JSONResponse({"status": "ok", "service": "txunwind-proxy", "version": __version__})

    async def tx_status(request: Request) -> Response:
        tx_id = request.path_params["tx_id"]

        def _load() -> dict[str, Any]:
            tx = handler.engine.get_transaction(tx_id)
            return {
                "transaction": tx.model_dump(mode="json"),
                "steps": [s.model_dump(mode="json") for s in store.list_steps(tx_id)],
                "outbox": [o.model_dump(mode="json") for o in store.list_outbox_items(tx_id)],
                "dlq": [d.model_dump(mode="json") for d in store.list_dlq_items(tx_id=tx_id)],
            }

        try:
            payload = await asyncio.to_thread(_load)
        except TxUnwindError as exc:
            return JSONResponse({"error": str(exc)}, status_code=404)
        return JSONResponse(payload)

    async def tx_diff(request: Request) -> Response:
        tx_id = request.path_params["tx_id"]
        try:
            payload = await asyncio.to_thread(
                lambda: handler.engine.diff(tx_id).model_dump(mode="json")
            )
        except TxUnwindError as exc:
            return JSONResponse({"error": str(exc)}, status_code=404)
        return JSONResponse(payload)

    async def tx_commit(request: Request) -> Response:
        tx_id = request.path_params["tx_id"]
        retry_failed = request.query_params.get("retry_failed", "").lower() in {"1", "true", "yes"}
        try:
            res = await handler.engine.commit(tx_id, retry_failed=retry_failed)
        except TransactionNotFoundError as exc:
            return JSONResponse({"error": str(exc)}, status_code=404)
        except CommitError as exc:
            return JSONResponse(
                {
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                    "tx_id": exc.tx_id,
                    "dispatched_ids": list(exc.dispatched_ids),
                    "failed_ids": list(exc.failed_ids),
                },
                status_code=409,
            )
        except TxUnwindError as exc:
            return JSONResponse(
                {"error": str(exc), "error_type": type(exc).__name__}, status_code=409
            )
        return JSONResponse(res.model_dump(mode="json"))

    async def tx_rollback(request: Request) -> Response:
        tx_id = request.path_params["tx_id"]
        reason = request.query_params.get("reason")
        try:
            res = await handler.engine.rollback(tx_id, reason=reason)
        except TransactionNotFoundError as exc:
            return JSONResponse({"error": str(exc)}, status_code=404)
        except TxUnwindError as exc:
            return JSONResponse(
                {"error": str(exc), "error_type": type(exc).__name__}, status_code=409
            )
        return JSONResponse(res.model_dump(mode="json"))

    return Starlette(
        lifespan=lifespan,
        routes=[
            Route("/", mcp_endpoint, methods=["POST"]),
            Route("/", mcp_delete_session, methods=["DELETE"]),
            Route("/mcp", mcp_endpoint, methods=["POST"]),
            Route("/mcp", mcp_delete_session, methods=["DELETE"]),
            Route("/health", health, methods=["GET"]),
            Route("/tx/{tx_id}/status", tx_status, methods=["GET"]),
            Route("/tx/{tx_id}/diff", tx_diff, methods=["GET"]),
            Route("/tx/{tx_id}/commit", tx_commit, methods=["POST"]),
            Route("/tx/{tx_id}/rollback", tx_rollback, methods=["POST"]),
        ],
    )


def run_http_proxy(
    *,
    upstream_url: str,
    manifest: SagaManifest,
    db_path: str | Path = ".txunwind/txunwind.db",
    store_spec: str | None = None,
    host: str = "127.0.0.1",
    port: int = 8765,
    dry_run: bool = False,
    auto_session: bool = True,
    inject_meta_tools: bool = True,
    headers: dict[str, str] | None = None,
    timeout: float = 30.0,
    alert_handler: AlertHandler | None = None,
) -> None:
    """Run the Streamable HTTP MCP proxy via Uvicorn (bound to 127.0.0.1 by default)."""
    if host not in _LOOPBACK_HOSTS:
        sys.stderr.write(
            f"[txunwind WARNING] Binding HTTP proxy to non-loopback host '{host}'. "
            "Ensure TLS and authentication are enforced in front of this proxy.\n"
        )

    upstream = HttpUpstreamClient(upstream_url, headers=headers, timeout=timeout)
    with contextlib.closing(open_wal_store(store_spec, db_path=db_path)) as store:
        recovered = recover_stale_inflight(store, stale_after_seconds=30.0)
        if recovered:
            sys.stderr.write(
                f"[txunwind] Crash recovery: recovered {recovered} stale interrupted "
                "in-flight record(s).\n"
            )
        wal_label = getattr(store, "db_path", None) or store_spec or type(store).__name__
        sys.stderr.write(
            f"[txunwind] HTTP MCP proxy listening on http://{host}:{port}/mcp "
            f"-> {upstream_url} (WAL: {wal_label})\n"
        )
        sys.stderr.flush()
        app = create_http_proxy_app(
            store=store,
            manifest=manifest,
            upstream=upstream,
            dry_run=dry_run,
            auto_session=auto_session,
            inject_meta_tools=inject_meta_tools,
            alert_handler=alert_handler,
        )
        uvicorn.run(app, host=host, port=port, log_level="warning")
