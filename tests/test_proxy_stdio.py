"""End-to-end integration tests for the transparent stdio MCP proxy."""

from __future__ import annotations

import asyncio
import json
import sys
import time
from typing import TYPE_CHECKING, Any

import pytest

from txunwind.demo.mock_services import MockWorkspace, get_demo_manifest
from txunwind.models import ReversibilityTier, SagaManifest, ToolPolicy
from txunwind.proxy.protocol import MCPProxyHandler
from txunwind.proxy.stdio import (
    DEFAULT_LINE_LIMIT,
    StdioUpstreamClient,
    run_stdio_proxy_streams,
)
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
            assert rb_data["already_dispatched_outbox"] == 0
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

            # 6. Post-commit rollback surfaces already_dispatched_outbox count
            post_rb = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 13,
                    "method": "tools/call",
                    "params": {
                        "name": "tx_rollback",
                        "arguments": {"tx_id": tx2_id, "reason": "post-commit audit"},
                    },
                },
                session_id="sess_stdio_1",
            )
            assert post_rb is not None
            post_rb_data = _structured(post_rb)
            assert post_rb_data["status"] == "rolled_back"
            assert post_rb_data["discarded_outbox"] == 0
            assert post_rb_data["already_dispatched_outbox"] == 1
    finally:
        await upstream.close()


class _ListWriter:
    """In-memory StreamWriter stand-in for testing `run_stdio_proxy_streams`."""

    def __init__(self) -> None:
        self.frames: list[tuple[float, Any]] = []
        self._t0 = time.monotonic()

    def write(self, data: bytes) -> None:
        self.frames.append((time.monotonic() - self._t0, json.loads(data.decode("utf-8"))))

    async def drain(self) -> None:
        return None


@pytest.mark.asyncio
async def test_stdio_large_payload_over_64kb_both_directions() -> None:
    """Payloads >64 KiB in both client->proxy and upstream->proxy directions succeed cleanly."""
    script = (
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    msg = json.loads(line)\n"
        "    args = (msg.get('params') or {}).get('arguments') or {}\n"
        "    echo_len = len(args.get('blob', ''))\n"
        "    resp = {'jsonrpc': '2.0', 'id': msg['id'], 'result': {"
        "        'content': [{'type': 'text', 'text': json.dumps({'echo_len': echo_len, 'big': 'X' * 100000})}]"
        "    }}\n"
        "    sys.stdout.write(json.dumps(resp) + '\\n')\n"
        "    sys.stdout.flush()\n"
    )
    reader = asyncio.StreamReader(limit=DEFAULT_LINE_LIMIT)
    req = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "big_tool", "arguments": {"blob": "B" * 100000}},
    }
    reader.feed_data((json.dumps(req) + "\n").encode("utf-8"))
    reader.feed_eof()

    writer = _ListWriter()
    upstream = StdioUpstreamClient([sys.executable, "-c", script])
    manifest = SagaManifest(tools={"big_tool": ToolPolicy(tier=ReversibilityTier.READ_ONLY)})
    with SQLiteWALStore(":memory:") as store:
        await run_stdio_proxy_streams(
            reader=reader,
            writer=writer,  # type: ignore[arg-type]
            upstream=upstream,
            store=store,
            manifest=manifest,
        )

    assert len(writer.frames) == 1
    body = writer.frames[0][1]
    parsed = json.loads(body["result"]["content"][0]["text"])
    assert parsed["echo_len"] == 100000
    assert len(parsed["big"]) == 100000


@pytest.mark.asyncio
async def test_stdio_over_limit_fails_cleanly_and_close_reaps_process() -> None:
    """Exceeding line_limit fails cleanly without hanging subsequent calls or leaking child proc."""
    script = (
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    msg = json.loads(line)\n"
        "    sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {'data': 'A' * 4096}}) + '\\n')\n"
        "    sys.stdout.flush()\n"
    )
    client = StdioUpstreamClient([sys.executable, "-c", script], line_limit=512, timeout=2.0)
    await client.start()
    proc = client._proc
    assert proc is not None
    try:
        with pytest.raises(RuntimeError, match="exceeded 512 byte limit"):
            await client.send_request("big")
        # Next request fails fast instead of hanging forever.
        with pytest.raises(RuntimeError, match="exceeded 512 byte limit"):
            await asyncio.wait_for(client.send_request("ping"), timeout=1.0)
    finally:
        # Must NOT raise reader_task's ValueError, and MUST reap the subprocess.
        await client.close()
    assert proc.returncode is not None


@pytest.mark.asyncio
async def test_stdio_concurrent_start_race_spawns_single_process() -> None:
    """Concurrent send_request() calls before start() spawn only one upstream subprocess."""
    script = (
        "import json, os, sys\n"
        "for line in sys.stdin:\n"
        "    msg = json.loads(line)\n"
        "    sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {'pid': os.getpid()}}) + '\\n')\n"
        "    sys.stdout.flush()\n"
    )
    client = StdioUpstreamClient([sys.executable, "-c", script])
    try:
        r1, r2, r3 = await asyncio.gather(
            client.send_request("ping"),
            client.send_request("ping"),
            client.send_request("ping"),
        )
        assert r1["result"]["pid"] == r2["result"]["pid"] == r3["result"]["pid"]
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_stdio_upstream_crash_timeout_and_pending_cleanup() -> None:
    """Upstream crashes report exit code, timeouts clean up _pending, and proxy returns JSON-RPC error."""
    crash_script = (
        "import json, sys\n"
        "line = sys.stdin.readline()\n"
        "msg = json.loads(line)\n"
        "sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {'ok': True}}) + '\\n')\n"
        "sys.stdout.flush()\n"
        "sys.exit(42)\n"
    )
    client = StdioUpstreamClient([sys.executable, "-c", crash_script], timeout=2.0)
    try:
        r1 = await client.send_request("ping")
        assert r1["result"]["ok"] is True
        await asyncio.sleep(0.15)
        with pytest.raises(RuntimeError, match="42"):
            await client.send_request("ping")
        assert client._pending == {}
    finally:
        await client.close()

    # Timeout cleans up _pending
    hang_script = "import sys, time\nfor _ in sys.stdin:\n    time.sleep(10)\n"
    slow_client = StdioUpstreamClient([sys.executable, "-c", hang_script], timeout=0.08)
    try:
        with pytest.raises(TimeoutError, match="timed out"):
            await slow_client.send_request("slow")
        assert slow_client._pending == {}
    finally:
        await slow_client.close()

    # Immediate exit(1) during initialize returns JSON-RPC error frame instead of crashing proxy
    reader = asyncio.StreamReader()
    reader.feed_data(
        (
            json.dumps({"jsonrpc": "2.0", "id": 7, "method": "initialize", "params": {}}) + "\n"
        ).encode()
    )
    reader.feed_eof()
    writer = _ListWriter()
    dead_up = StdioUpstreamClient([sys.executable, "-c", "import sys; sys.exit(1)"])
    with SQLiteWALStore(":memory:") as store:
        await run_stdio_proxy_streams(
            reader=reader,
            writer=writer,  # type: ignore[arg-type]
            upstream=dead_up,
            store=store,
            manifest=SagaManifest(),
        )
    assert len(writer.frames) == 1
    assert writer.frames[0][1]["id"] == 7
    assert writer.frames[0][1]["error"]["code"] == -32000


@pytest.mark.asyncio
async def test_stdio_concurrent_pipelining_and_notification_forwarding() -> None:
    """Pipelined requests execute concurrently (no HOL blocking) and upstream notifications forward."""
    script = (
        "import json, sys, threading, time\n"
        "lock = threading.Lock()\n"
        "def work(msg):\n"
        "    if msg['method'] == 'slow':\n"
        "        time.sleep(0.3)\n"
        "    with lock:\n"
        "        if msg['id'] == 'txu_2':\n"
        "            sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'method': 'notifications/tools/list_changed'}) + '\\n')\n"
        "        sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {'m': msg['method']}}) + '\\n')\n"
        "        sys.stdout.flush()\n"
        "for line in sys.stdin:\n"
        "    threading.Thread(target=work, args=(json.loads(line),), daemon=True).start()\n"
    )
    reader = asyncio.StreamReader()
    for req in [
        {"jsonrpc": "2.0", "id": 1, "method": "slow"},
        {"jsonrpc": "2.0", "id": 2, "method": "ping"},
        {"jsonrpc": "2.0", "id": 3, "method": "ping"},
    ]:
        reader.feed_data((json.dumps(req) + "\n").encode())
    reader.feed_eof()

    writer = _ListWriter()
    upstream = StdioUpstreamClient([sys.executable, "-c", script])
    with SQLiteWALStore(":memory:") as store:
        await run_stdio_proxy_streams(
            reader=reader,
            writer=writer,  # type: ignore[arg-type]
            upstream=upstream,
            store=store,
            manifest=SagaManifest(),
        )

    responses = [f for _, f in writer.frames if "id" in f]
    notifications = [f for _, f in writer.frames if "method" in f and "id" not in f]
    assert len(responses) == 3
    assert any(n["method"] == "notifications/tools/list_changed" for n in notifications)
    # Fast ping (id=2 or 3) MUST finish before slow request (id=1).
    ids_in_order = [r["id"] for r in responses]
    assert ids_in_order.index(2) < ids_in_order.index(1)


@pytest.mark.asyncio
async def test_protocol_raw_content_preservation_and_edge_cases() -> None:
    """Preserve raw image/text/empty MCP content, fix step_key=None, validate tx_begin, pagination."""
    script = (
        "import json, sys\n"
        "calls = 0\n"
        "for line in sys.stdin:\n"
        "    msg = json.loads(line)\n"
        "    m = msg.get('method')\n"
        "    if m == 'initialize':\n"
        "        res = {'params_seen': msg.get('params')}\n"
        "    elif m == 'tools/list':\n"
        "        res = {'tools': [{'name': 'img_tool'}], 'nextCursor': 'p2'}\n"
        "    elif m == 'tools/call':\n"
        "        name = msg['params']['name']\n"
        "        calls += 1\n"
        "        if name == 'img_tool':\n"
        "            res = {\n"
        "                'content': [\n"
        "                    {'type': 'image', 'data': 'iVBORw0=', 'mimeType': 'image/png'},\n"
        "                    {'type': 'text', 'text': 'Plain line 1\\nLine 2'},\n"
        "                ],\n"
        "                'isError': False,\n"
        "            }\n"
        "        elif name == 'empty_tool':\n"
        "            res = {'content': [], 'isError': False}\n"
        "        else:\n"
        "            res = {'content': [{'type': 'text', 'text': json.dumps({'n': calls})}], 'isError': False}\n"
        "    else:\n"
        "        res = {}\n"
        "    sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': res}) + '\\n')\n"
        "    sys.stdout.flush()\n"
    )
    manifest = SagaManifest(
        tools={
            "img_tool": ToolPolicy(tier=ReversibilityTier.READ_ONLY),
            "empty_tool": ToolPolicy(tier=ReversibilityTier.READ_ONLY),
            "counter": ToolPolicy(tier=ReversibilityTier.READ_ONLY),
        }
    )
    upstream = StdioUpstreamClient([sys.executable, "-c", script])
    await upstream.start()
    try:
        with SQLiteWALStore(":memory:") as store:
            handler = MCPProxyHandler(
                store=store,
                manifest=manifest,
                upstream=upstream,
                dry_run=True,
                auto_session=True,
            )

            # params={} preserved (not stripped to None)
            init_r = await handler.handle_message(
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                session_id="s1",
            )
            assert init_r is not None
            assert init_r["result"]["params_seen"] == {}

            # tools/list page 1 injects meta-tools with annotations + dry_run default=True; page 2 skips
            p1 = await handler.handle_message(
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
                session_id="s1",
            )
            p2 = await handler.handle_message(
                {"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {"cursor": "p2"}},
                session_id="s1",
            )
            assert p1 is not None and p2 is not None
            tx_begin_def = next(t for t in p1["result"]["tools"] if t["name"] == "tx_begin")
            tx_diff_def = next(t for t in p1["result"]["tools"] if t["name"] == "tx_diff")
            assert tx_begin_def["inputSchema"]["properties"]["dry_run"]["default"] is True
            assert tx_diff_def["annotations"]["readOnlyHint"] is True
            assert not any(t["name"].startswith("tx_") for t in p2["result"]["tools"])

            # Image + plain text preserved losslessly (no double-wrapping)
            r_img = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "img_tool", "arguments": {}},
                },
                session_id="s1",
            )
            assert r_img is not None
            assert [c["type"] for c in r_img["result"]["content"]] == ["image", "text"]
            assert r_img["result"]["content"][1]["text"] == "Plain line 1\nLine 2"
            assert "structuredContent" not in r_img["result"]
            assert r_img["result"]["_meta"]["txunwind"]["tx_id"]

            # Empty content: [] preserved cleanly without nesting
            r_empty = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {"name": "empty_tool", "arguments": {}},
                },
                session_id="s1",
            )
            assert r_empty is not None
            assert r_empty["result"]["content"] == []

            # _meta.step_key=None does NOT dedupe distinct calls
            c1 = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "tools/call",
                    "params": {
                        "name": "counter",
                        "arguments": {"x": 1},
                        "_meta": {"step_key": None},
                    },
                },
                session_id="s1",
            )
            c2 = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": {
                        "name": "counter",
                        "arguments": {"x": 1},
                        "_meta": {"step_key": None},
                    },
                },
                session_id="s1",
            )
            assert c1 is not None and c2 is not None
            assert c2["result"]["_meta"]["txunwind"]["deduped"] is False
            assert (
                json.loads(c1["result"]["content"][0]["text"])["n"]
                != json.loads(c2["result"]["content"][0]["text"])["n"]
            )

            # Invalid tx_begin arguments return clean MCP isError=True (no crash)
            bad = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "tools/call",
                    "params": {"name": "tx_begin", "arguments": {"max_steps": "nope"}},
                },
                session_id="s1",
            )
            assert bad is not None
            assert bad["result"]["isError"] is True
            assert bad["result"]["structuredContent"]["error_type"] == "InvalidArguments"

            bad_bool = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/call",
                    "params": {"name": "tx_begin", "arguments": {"max_steps": True}},
                },
                session_id="s1",
            )
            assert bad_bool is not None and bad_bool["result"]["isError"] is True

            # AWAITING_APPROVAL session gives helpful commit/diff/begin hint
            tx_id = r_img["result"]["_meta"]["txunwind"]["tx_id"]
            handler.engine.pause_for_approval(tx_id)
            after_pause = await handler.handle_message(
                {
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {"name": "counter", "arguments": {}},
                },
                session_id="s1",
            )
            assert after_pause is not None and after_pause["result"]["isError"] is True
            hint = after_pause["result"]["structuredContent"]["hint"]
            assert "tx_commit" in hint and "tx_begin" in hint
    finally:
        await upstream.close()
