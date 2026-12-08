"""End-to-end integration tests for the Streamable HTTP / SSE MCP proxy."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import httpx
import pytest
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from txunwind.demo.mock_mcp_server import handle_mock_mcp_request
from txunwind.demo.mock_services import MockWorkspace, get_demo_manifest
from txunwind.proxy.http import HttpUpstreamClient, create_http_proxy_app
from txunwind.proxy.protocol import extract_mcp_tool_output
from txunwind.store.sqlite import SQLiteWALStore

if TYPE_CHECKING:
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
