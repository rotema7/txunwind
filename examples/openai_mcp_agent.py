"""OpenAI / OpenRouter tool-calling agent that talks to MCP tools through `txunwind proxy`.

Every tool call the model makes flows through txunwind's localhost HTTP proxy, so
mutations are recorded in the WAL, irreversible actions (emails, messages, payouts) are
staged in the Outbox, and the *script* - not the model - decides whether to commit or
roll back at the end.

1. Start the official filesystem MCP server (Node.js 24+), then the proxy.
   The filesystem server listens on 127.0.0.1:3001 unless PORT is set.
   txunwind's HTTP proxy binds to 127.0.0.1 only:

       npx -y @modelcontextprotocol/server-filesystem --transport streamable-http /absolute/path/you/allow
       uvx txunwind proxy --config examples/filesystem_mcp.yaml --dry-run \\
           --transport http --upstream-url http://127.0.0.1:3001/mcp --port 8765

2. Install the client deps and run (OpenAI):

       pip install openai httpx
       export OPENAI_API_KEY=sk-...
       python examples/openai_mcp_agent.py "List the allowed directory and do not modify files."

   ...or any OpenAI-compatible endpoint such as OpenRouter:

       export OPENAI_BASE_URL=https://openrouter.ai/api/v1
       export OPENAI_API_KEY=sk-or-...
       export TXUNWIND_MODEL=openai/gpt-4o-mini

Environment variables:
    TXUNWIND_PROXY_URL  proxy endpoint        (default: http://127.0.0.1:8765/mcp)
    TXUNWIND_MODEL      chat model name       (default: gpt-4o-mini)
    OPENAI_BASE_URL     OpenAI-compatible API (default: OpenAI)
    TXUNWIND_AUTO_APPROVE=1  commit without the interactive prompt
"""

from __future__ import annotations

import itertools
import json
import os
import re
import sys
from typing import Any

import httpx
from openai import OpenAI

PROXY_URL = os.environ.get("TXUNWIND_PROXY_URL", "http://127.0.0.1:8765/mcp")
MODEL = os.environ.get("TXUNWIND_MODEL", "gpt-4o-mini")
MAX_TURNS = 12

# txunwind meta-tools are kept away from the model: the orchestrator owns commit/rollback.
META_TOOLS = {"tx_begin", "tx_commit", "tx_rollback", "tx_diff", "tx_status"}


class MCPClient:
    """Minimal JSON-RPC 2.0 client for a Streamable-HTTP MCP endpoint (JSON responses)."""

    def __init__(self, url: str) -> None:
        self.url = url
        self.http = httpx.Client(timeout=60.0)
        self.session_id: str | None = None
        self._ids = itertools.count(1)

    def _post(self, payload: dict[str, Any]) -> dict[str, Any] | None:
        headers = {"Accept": "application/json, text/event-stream"}
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id
        resp = self.http.post(self.url, json=payload, headers=headers)
        resp.raise_for_status()
        self.session_id = resp.headers.get("Mcp-Session-Id", self.session_id)
        if resp.status_code == 202 or not resp.content:
            return None
        body: dict[str, Any] = resp.json()
        if "error" in body:
            raise RuntimeError(f"MCP error: {body['error']}")
        return body

    def request(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        body = self._post(
            {"jsonrpc": "2.0", "id": next(self._ids), "method": method, "params": params or {}}
        )
        return dict((body or {}).get("result") or {})

    def notify(self, method: str) -> None:
        self._post({"jsonrpc": "2.0", "method": method})

    def initialize(self) -> None:
        self.request(
            "initialize",
            {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "txunwind-openai-example", "version": "0.1.0"},
            },
        )
        self.notify("notifications/initialized")

    def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        return self.request("tools/call", {"name": name, "arguments": arguments})

    def close(self) -> None:
        if self.session_id:
            self.http.delete(self.url, headers={"Mcp-Session-Id": self.session_id})
        self.http.close()


def to_openai_name(mcp_name: str) -> str:
    """OpenAI function names must match ^[a-zA-Z0-9_-]{1,64}$ (MCP names may contain dots)."""
    return re.sub(r"[^a-zA-Z0-9_-]", "__", mcp_name)[:64]


def result_text(result: dict[str, Any]) -> str:
    """Flatten an MCP CallToolResult into text for the model."""
    parts = [c.get("text", "") for c in result.get("content", []) if c.get("type") == "text"]
    text = "\n".join(p for p in parts if p) or json.dumps(result.get("structuredContent", {}))
    return f"ERROR: {text}" if result.get("isError") else text


def run(task: str) -> int:
    mcp = MCPClient(PROXY_URL)
    llm = OpenAI()  # reads OPENAI_API_KEY / OPENAI_BASE_URL
    try:
        mcp.initialize()
        mcp_tools = [
            t for t in mcp.request("tools/list").get("tools", []) if t["name"] not in META_TOOLS
        ]
        name_map = {to_openai_name(t["name"]): t["name"] for t in mcp_tools}
        tools: list[Any] = [
            {
                "type": "function",
                "function": {
                    "name": to_openai_name(t["name"]),
                    "description": t.get("description", ""),
                    "parameters": t.get("inputSchema") or {"type": "object", "properties": {}},
                },
            }
            for t in mcp_tools
        ]

        messages: list[Any] = [
            {
                "role": "system",
                "content": "You are an operations agent. Use the tools to complete the task.",
            },
            {"role": "user", "content": task},
        ]
        failed = False
        for _ in range(MAX_TURNS):
            reply = llm.chat.completions.create(model=MODEL, messages=messages, tools=tools)
            msg = reply.choices[0].message
            messages.append(msg.model_dump(exclude_none=True))
            if not msg.tool_calls:
                print(f"\nagent: {msg.content}")
                break
            for call in msg.tool_calls:
                mcp_name = name_map.get(call.function.name, call.function.name)
                args = json.loads(call.function.arguments or "{}")
                result = mcp.call_tool(mcp_name, args)
                failed = failed or bool(result.get("isError"))
                print(f"  -> {mcp_name}({args}) {'FAILED' if result.get('isError') else 'ok'}")
                messages.append(
                    {"role": "tool", "tool_call_id": call.id, "content": result_text(result)}
                )

        # The orchestrator, not the model, decides the transaction outcome.
        print("\n--- txunwind diff ---")
        print(result_text(mcp.call_tool("tx_diff", {})))
        approve = not failed and (
            os.environ.get("TXUNWIND_AUTO_APPROVE") == "1"
            or input("\nCommit and flush the Outbox? [y/N] ").strip().lower() == "y"
        )
        if approve:
            print(result_text(mcp.call_tool("tx_commit", {})))
            return 0
        print(
            result_text(mcp.call_tool("tx_rollback", {"reason": "not approved or a step failed"}))
        )
        return 1
    finally:
        mcp.close()


if __name__ == "__main__":
    sys.exit(run(" ".join(sys.argv[1:]) or "List the allowed directory and do not modify files."))
