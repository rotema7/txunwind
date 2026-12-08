"""End-to-end integration tests for the Streamable HTTP / SSE MCP proxy."""

from __future__ import annotations

import asyncio
import json
import time
from typing import TYPE_CHECKING, Any

import httpx
import pytest
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from txunwind.demo.mock_mcp_server import handle_mock_mcp_request
from txunwind.demo.mock_services import MockWorkspace, get_demo_manifest
from txunwind.models import ReversibilityTier, SagaManifest, ToolPolicy
from txunwind.proxy.http import (
    HttpUpstreamClient,
    _parse_sse_jsonrpc,
    create_http_proxy_app,
)
from txunwind.proxy.protocol import extract_mcp_tool_output
from txunwind.store.sqlite import SQLiteWALStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, MutableMapping

    from starlette.requests import Request


def _build_mock_upstream_http_app(workspace: MockWorkspace, *, use_sse: bool = False) -> Starlette:
    async def endpoint(request: Request) -> Response:
        body = await request.json()
        resp = handle_mock_mcp_request(workspace, body)
        if resp is None:
            return Response(status_code=202)
        if use_sse:
            sse_payload = f"event: message\ndata: {json.dumps(resp)}\n\n"
            return Response(
                content=sse_payload,
                media_type="text/event-stream",
                headers={"Mcp-Session-Id": "up_sess_1"},
            )
        return JSONResponse(resp, headers={"Mcp-Session-Id": "up_sess_1"})

    return Starlette(routes=[Route("/mcp", endpoint, methods=["POST"])])


@pytest.mark.asyncio
@pytest.mark.parametrize("use_sse", [False, True])
async def test_http_proxy_json_and_sse_full_lifecycle(use_sse: bool) -> None:
    workspace = MockWorkspace()
    upstream_app = _build_mock_upstream_http_app(workspace, use_sse=use_sse)
    upstream_client = HttpUpstreamClient(
        "http://upstream.local/mcp",
        transport=httpx.ASGITransport(app=upstream_app),
    )

    await upstream_client.start()
    try:
        with SQLiteWALStore(":memory:") as store:
            proxy_app = create_http_proxy_app(
                store=store,
                manifest=get_demo_manifest(),
                upstream=upstream_client,
                auto_session=True,
                inject_meta_tools=True,
            )

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=proxy_app),
                base_url="http://127.0.0.1:8765",
            ) as client:
                health = await client.get("/health")
                assert health.status_code == 200
                assert health.json()["status"] == "ok"

                headers = {"Mcp-Session-Id": "client_sess_1"}

                # Mutate CRM deal (with automatic pre_fetch)
                r1 = await client.post(
                    "/mcp",
                    headers=headers,
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "crm.update_deal",
                            "arguments": {"deal_id": "deal_acme_42", "stage": "closed_won"},
                        },
                    },
                )
                assert r1.status_code == 200
                tx_id = r1.headers["x-tx-id"]
                assert workspace.deals["deal_acme_42"]["stage"] == "closed_won"

                # Stage irreversible email
                r2 = await client.post(
                    "/mcp",
                    headers=headers,
                    json={
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {
                            "name": "email.send_email",
                            "arguments": {"to": "vip@acme.test", "subject": "Update"},
                        },
                    },
                )
                assert r2.status_code == 200
                assert r2.json()["result"]["structuredContent"]["status"] == "staged_for_commit"
                assert len(workspace.sent_emails) == 0

                # Inspect diff & status REST endpoints
                diff_resp = await client.get(f"/tx/{tx_id}/diff")
                assert diff_resp.status_code == 200
                assert len(diff_resp.json()["staged_outbox"]) == 1
                assert len(diff_resp.json()["mutations"]) == 1

                status_resp = await client.get(f"/tx/{tx_id}/status")
                assert status_resp.status_code == 200
                assert status_resp.json()["transaction"]["tx_id"] == tx_id

                # Rollback via HTTP control endpoint
                rb_resp = await client.post(f"/tx/{tx_id}/rollback?reason=human_rejected")
                assert rb_resp.status_code == 200
                assert rb_resp.json()["transaction"]["status"] == "rolled_back"
                assert workspace.deals["deal_acme_42"]["stage"] == "proposal"
                assert len(workspace.sent_emails) == 0
    finally:
        await upstream_client.close()


def test_extract_mcp_tool_output_unwraps_json_error_field() -> None:
    with pytest.raises(RuntimeError, match=r"^503 upstream down$"):
        extract_mcp_tool_output(
            {
                "isError": True,
                "content": [{"type": "text", "text": '{"error": "503 upstream down"}'}],
            }
        )


@pytest.mark.asyncio
async def test_http_proxy_concurrent_sessions_isolate_mcp_session_id() -> None:
    """Concurrent MCP clients each keep their own upstream Mcp-Session-Id and DELETE cleans up."""
    seen: list[tuple[str, str | None]] = []
    deleted_sessions: list[str | None] = []
    counter = 0

    async def up_post(request: Request) -> Response:
        nonlocal counter
        body = await request.json()
        incoming_sid = request.headers.get("mcp-session-id")
        method = str(body.get("method", ""))
        seen.append((method, incoming_sid))
        if method == "initialize":
            counter += 1
            return JSONResponse(
                {"jsonrpc": "2.0", "id": body["id"], "result": {"ok": True}},
                headers={"Mcp-Session-Id": f"up_sess_{counter}"},
            )
        return JSONResponse(
            {"jsonrpc": "2.0", "id": body["id"], "result": {"upstream_sid": incoming_sid}}
        )

    async def up_delete(request: Request) -> Response:
        deleted_sessions.append(request.headers.get("mcp-session-id"))
        return Response(status_code=204)

    upstream_app = Starlette(
        routes=[
            Route("/mcp", up_post, methods=["POST"]),
            Route("/mcp", up_delete, methods=["DELETE"]),
        ]
    )
    upstream_client = HttpUpstreamClient(
        "http://upstream.local/mcp",
        transport=httpx.ASGITransport(app=upstream_app),
    )
    await upstream_client.start()
    try:
        with SQLiteWALStore(":memory:") as store:
            proxy_app = create_http_proxy_app(
                store=store,
                manifest=SagaManifest(),
                upstream=upstream_client,
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=proxy_app),
                base_url="http://127.0.0.1:8765",
            ) as client:
                await client.post(
                    "/mcp",
                    headers={"Mcp-Session-Id": "client_A"},
                    json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                )
                await client.post(
                    "/mcp",
                    headers={"Mcp-Session-Id": "client_B"},
                    json={"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {}},
                )
                r_a = await client.post(
                    "/mcp",
                    headers={"Mcp-Session-Id": "client_A"},
                    json={"jsonrpc": "2.0", "id": 3, "method": "ping"},
                )
                r_b = await client.post(
                    "/mcp",
                    headers={"Mcp-Session-Id": "client_B"},
                    json={"jsonrpc": "2.0", "id": 4, "method": "ping"},
                )
                assert r_a.json()["result"]["upstream_sid"] == "up_sess_1"
                assert r_b.json()["result"]["upstream_sid"] == "up_sess_2"
                # Neither initialize sent a prior client's session ID.
                assert seen[0] == ("initialize", None)
                assert seen[1] == ("initialize", None)

                del_resp = await client.delete("/mcp", headers={"Mcp-Session-Id": "client_A"})
                assert del_resp.status_code == 204
                assert deleted_sessions == ["up_sess_1"]
    finally:
        await upstream_client.close()


@pytest.mark.asyncio
async def test_http_proxy_lifespan_starts_and_closes_upstream() -> None:
    """Starlette lifespan hooks properly start and close HttpUpstreamClient."""
    events: list[str] = []

    class TrackedUpstream(HttpUpstreamClient):
        async def start(self) -> None:
            events.append("start")
            await super().start()

        async def close(self) -> None:
            events.append("close")
            await super().close()

    async def up_ep(request: Request) -> Response:
        body = await request.json()
        return JSONResponse({"jsonrpc": "2.0", "id": body["id"], "result": {}})

    up_app = Starlette(routes=[Route("/mcp", up_ep, methods=["POST"])])
    up = TrackedUpstream("http://up.local/mcp", transport=httpx.ASGITransport(app=up_app))

    with SQLiteWALStore(":memory:") as store:
        app = create_http_proxy_app(store=store, manifest=SagaManifest(), upstream=up)
        incoming = iter([{"type": "lifespan.startup"}, {"type": "lifespan.shutdown"}])
        sent: list[MutableMapping[str, Any]] = []

        async def receive() -> MutableMapping[str, Any]:
            return next(incoming)

        async def send(ev: MutableMapping[str, Any]) -> None:
            sent.append(ev)

        await app({"type": "lifespan", "asgi": {"version": "3.0"}}, receive, send)
        assert events == ["start", "close"]
        assert up._client is None
        assert [s["type"] for s in sent] == [
            "lifespan.startup.complete",
            "lifespan.shutdown.complete",
        ]


@pytest.mark.asyncio
async def test_http_proxy_sse_parser_edge_cases_and_streaming() -> None:
    """SSE parser handles non-JSON events, trailing notifications, U+2028, spaces, and streaming."""
    # Non-JSON event + valid response + trailing notification + literal U+2028 + leading spaces
    sse_body = (
        "event: endpoint\n"
        "data: /messages?session_id=abc\n\n"
        ": keepalive comment\n\n"
        "event: message\n"
        'data: {"jsonrpc":"2.0","id":"req_1",\r\n'
        'data:  "result":{"text":"hello\u2028world","spaces":"  keep"}}\r\n\r\n'
        "event: message\n"
        'data: {"jsonrpc":"2.0","method":"notifications/message","params":{"data":"done"}}\n\n'
    )
    parsed = _parse_sse_jsonrpc(sse_body, expected_id="req_1")
    assert parsed["id"] == "req_1"
    assert parsed["result"]["text"] == "hello\u2028world"
    assert parsed["result"]["spaces"] == "  keep"

    # Incremental streaming returns as soon as matching JSON-RPC frame arrives without waiting for EOF.
    # Use a real streaming AsyncByteStream (ASGITransport itself buffers entire ASGI bodies).
    class _StreamingSSEBody(httpx.AsyncByteStream):
        def __init__(self, req_id: Any) -> None:
            self._req_id = req_id

        async def __aiter__(self) -> AsyncIterator[bytes]:
            resp = {"jsonrpc": "2.0", "id": self._req_id, "result": {"fast": True}}
            # Split across chunks including \r / \n boundary
            yield f"event: message\r\ndata: {json.dumps(resp)}\r".encode()
            yield b"\n\r\n"
            await asyncio.sleep(2.0)
            yield b": late keepalive\n\n"

    class _StreamingTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=_StreamingSSEBody(body["id"]),
            )

    up = HttpUpstreamClient(
        "http://up.local/mcp",
        timeout=5.0,
        transport=_StreamingTransport(),
    )
    await up.start()
    try:
        t0 = time.monotonic()
        res = await up.send_request("ping", request_id="fast_1")
        elapsed = time.monotonic() - t0
        assert res["result"]["fast"] is True
        assert elapsed < 0.5
    finally:
        await up.close()


@pytest.mark.asyncio
async def test_http_proxy_upstream_errors_rest_status_codes_and_batch() -> None:
    """Upstream 502 returns JSON-RPC error (not 500), REST returns 404/CommitError details, batches work."""
    call_count = 0

    async def flaky_up(request: Request) -> Response:
        nonlocal call_count
        body = await request.json()
        method = body.get("method")
        if method == "tools/list":
            return Response("Bad Gateway", status_code=502)
        if method == "ping":
            return JSONResponse({"jsonrpc": "2.0", "id": body["id"], "result": {"pong": True}})
        if method == "tools/call":
            call_count += 1
            if call_count == 2:
                return JSONResponse(
                    {
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {
                            "content": [{"type": "text", "text": "SMTP 550"}],
                            "isError": True,
                        },
                    }
                )
            return JSONResponse(
                {
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {"content": [{"type": "text", "text": '{"sent":true}'}]},
                }
            )
        return Response(
            status_code=400,
            content=json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "error": {"code": -32601, "message": "unknown"},
                }
            ),
            media_type="application/json",
        )

    up_app = Starlette(routes=[Route("/mcp", flaky_up, methods=["POST"])])
    up = HttpUpstreamClient("http://up.local/mcp", transport=httpx.ASGITransport(app=up_app))
    manifest = SagaManifest(tools={"email.send": ToolPolicy(tier=ReversibilityTier.IRREVERSIBLE)})
    await up.start()
    try:
        with SQLiteWALStore(":memory:") as store:
            app = create_http_proxy_app(store=store, manifest=manifest, upstream=up)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://127.0.0.1:8765",
            ) as client:
                # 1. Upstream 502 returns valid JSON-RPC error instead of Starlette 500 text
                r_502 = await client.post(
                    "/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
                )
                assert r_502.status_code == 200
                assert r_502.json()["error"]["code"] == -32000

                # 2. JSON-RPC batch request
                r_batch = await client.post(
                    "/mcp",
                    json=[
                        {"jsonrpc": "2.0", "id": 10, "method": "ping"},
                        {"jsonrpc": "2.0", "id": 11, "method": "ping"},
                    ],
                )
                assert r_batch.status_code == 200
                assert [item["id"] for item in r_batch.json()] == [10, 11]

                # 3. Missing tx returns 404 (not 409) on commit/rollback
                assert (await client.post("/tx/tx_missing/commit")).status_code == 404
                assert (await client.post("/tx/tx_missing/rollback")).status_code == 404

                # 4. Partial CommitError preserves dispatched_ids and failed_ids
                hdrs = {"Mcp-Session-Id": "sess_commit_err"}
                r1 = await client.post(
                    "/mcp",
                    headers=hdrs,
                    json={
                        "jsonrpc": "2.0",
                        "id": 20,
                        "method": "tools/call",
                        "params": {"name": "email.send", "arguments": {"to": "a@b.c"}},
                    },
                )
                tx_id = r1.headers["x-tx-id"]
                await client.post(
                    "/mcp",
                    headers=hdrs,
                    json={
                        "jsonrpc": "2.0",
                        "id": 21,
                        "method": "tools/call",
                        "params": {"name": "email.send", "arguments": {"to": "d@e.f"}},
                    },
                )
                c_resp = await client.post(f"/tx/{tx_id}/commit")
                assert c_resp.status_code == 409
                c_body = c_resp.json()
                assert len(c_body["dispatched_ids"]) == 1
                assert len(c_body["failed_ids"]) == 1
    finally:
        await up.close()
