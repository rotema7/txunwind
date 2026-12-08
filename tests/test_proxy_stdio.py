"""End-to-end integration tests for the transparent stdio MCP proxy."""

from __future__ import annotations

import json
import sys
from typing import TYPE_CHECKING, Any

import pytest

from txunwind.demo.mock_services import MockWorkspace, get_demo_manifest
from txunwind.proxy.protocol import MCPProxyHandler
from txunwind.proxy.stdio import StdioUpstreamClient
from txunwind.store.sqlite import SQLiteWALStore

if TYPE_CHECKING:
    from pathlib import Path


def _structured(resp: dict[str, Any]) -> dict[str, Any]:
    result = resp["result"]
    if "structuredContent" in result:
        return dict(result["structuredContent"])
    return dict(json.loads(result["content"][0]["text"]))


@pytest.mark.asyncio
async def test_stdio_proxy_end_to_end_rollback_and_commit(tmp_path: Path) -> None:
    state_file = tmp_path / "mcp_state.json"
    db_file = tmp_path / "proxy.db"
    manifest = get_demo_manifest()
    upstream = StdioUpstreamClient(
        [sys.executable, "-m", "txunwind.demo.mock_mcp_server", "--state-file", str(state_file)]
    )

    await upstream.start()
    try:
        with SQLiteWALStore(db_file) as store:
            handler = MCPProxyHandler(
                store=store,
                manifest=manifest,
                upstream=upstream,
                auto_session=True,
                inject_meta_tools=True,
            )

            # 1. Initialize & notification passthrough
            init_resp = await handler.handle_message(
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                session_id="sess_stdio_1",
            )
            assert init_resp is not None
            assert init_resp["result"]["serverInfo"]["name"] == "txunwind-mock-mcp"

            notif_resp = await handler.handle_message(
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                session_id="sess_stdio_1",
            )
            assert notif_resp is None

            # 2. tools/list injects tx_* meta-tools
            list_resp = await handler.handle_message(
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
                session_id="sess_stdio_1",
            )
            assert list_resp is not None
            tool_names = {t["name"] for t in list_resp["result"]["tools"]}
            assert {
                "crm.update_deal",
                "email.send_email",
                "tx_begin",
                "tx_commit",
                "tx_rollback",
                "tx_diff",
            }.issubset(tool_names)

            # 3. Execute steps 1-3 + stage email on step 4 + fail step 5
            r1 = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "crm.update_deal",
                        "arguments": {"deal_id": "deal_acme_42", "stage": "closed_won"},
                    },
                },
                session_id="sess_stdio_1",
            )
            assert r1 is not None and not r1["result"]["isError"]
            tx_id = r1["result"]["_meta"]["txunwind"]["tx_id"]

            r2 = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "billing.create_invoice",
                        "arguments": {"deal_id": "deal_acme_42", "amount_usd": 24000},
                    },
                },
                session_id="sess_stdio_1",
            )
            assert r2 is not None
            inv_id = _structured(r2)["invoice_id"]

            r3 = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {
                        "name": "tickets.create_issue",
                        "arguments": {"project": "ONBOARD", "title": "Setup"},
                    },
                },
                session_id="sess_stdio_1",
            )
            assert r3 is not None

            # Irreversible email is staged, NOT sent!
            r4 = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "tools/call",
                    "params": {
                        "name": "email.send_email",
                        "arguments": {"to": "cfo@acme.test", "subject": "Hello"},
                    },
                },
                session_id="sess_stdio_1",
            )
            assert r4 is not None
            assert _structured(r4)["status"] == "staged_for_commit"
            assert MockWorkspace(state_file=state_file).snapshot()["emails_sent"] == 0

            # Step 5 fails upstream -> returns MCP isError=True with rollback hint
            r5 = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": {
                        "name": "billing.capture_payment",
                        "arguments": {"invoice_id": inv_id, "account_id": "acct_INVALID_1"},
                    },
                },
                session_id="sess_stdio_1",
            )
            assert r5 is not None and r5["result"]["isError"] is True
            assert tx_id in _structured(r5)["hint"]

            # 4. Rollback via meta-tool restores entire mock MCP server state
            rb = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "tools/call",
                    "params": {"name": "tx_rollback", "arguments": {"reason": "step 5 failed"}},
                },
                session_id="sess_stdio_1",
            )
            assert rb is not None
            rb_data = _structured(rb)
            assert rb_data["status"] == "rolled_back"
            assert rb_data["discarded_outbox"] == 1
            assert rb_data["compensated_steps"] == 3

            snap_after_rb = MockWorkspace(state_file=state_file).snapshot()
            assert snap_after_rb["deal_stage"] == "proposal"
            assert snap_after_rb["active_invoices"] == 0
            assert snap_after_rb["open_tickets"] == 0
            assert snap_after_rb["emails_sent"] == 0

            # 5. Second transaction: explicit tx_begin -> stage email -> tx_diff -> tx_commit
            b = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/call",
                    "params": {
                        "name": "tx_begin",
                        "arguments": {"label": "send-ok", "dry_run": True},
                    },
                },
                session_id="sess_stdio_1",
            )
            assert b is not None
            tx2_id = _structured(b)["tx_id"]

            await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {
                        "name": "email.send_email",
                        "arguments": {"to": "cfo@acme.test", "subject": "Approved!"},
                    },
                },
                session_id="sess_stdio_1",
            )
            diff_resp = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 11,
                    "method": "tools/call",
                    "params": {"name": "tx_diff", "arguments": {"tx_id": tx2_id}},
                },
                session_id="sess_stdio_1",
            )
            assert diff_resp is not None
            assert len(_structured(diff_resp)["staged_outbox"]) == 1

            commit_resp = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 12,
                    "method": "tools/call",
                    "params": {"name": "tx_commit", "arguments": {"tx_id": tx2_id}},
                },
                session_id="sess_stdio_1",
            )
            assert commit_resp is not None
            assert _structured(commit_resp)["status"] == "committed"
            assert MockWorkspace(state_file=state_file).snapshot()["emails_sent"] == 1
    finally:
        await upstream.close()
