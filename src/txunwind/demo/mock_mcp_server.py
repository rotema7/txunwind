"""Runnable zero-API-key stdio Mock MCP server for local proxy testing and demos.

Run directly:
    python -m txunwind.demo.mock_mcp_server [--state-file path/to/state.json]
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from txunwind import __version__
from txunwind.demo.mock_services import MockWorkspace
from txunwind.proxy.protocol import format_mcp_tool_result, jsonrpc_error, jsonrpc_result


def handle_mock_mcp_request(
    workspace: MockWorkspace,
    message: dict[str, Any],
) -> dict[str, Any] | None:
    """Handle a single JSON-RPC 2.0 MCP request against MockWorkspace."""
    method = message.get("method")
    if "id" not in message:
        return None
    req_id = message.get("id")
    params = message.get("params") or {}

    if method == "initialize":
        return jsonrpc_result(
            req_id,
            {
                "protocolVersion": "2025-03-26",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "txunwind-mock-mcp", "version": __version__},
            },
        )

    if method == "ping":
        return jsonrpc_result(req_id, {})

    if method == "tools/list":
        return jsonrpc_result(req_id, {"tools": workspace.tool_definitions()})

    if method == "tools/call":
        name = params.get("name")
        arguments = params.get("arguments")
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict):
            return jsonrpc_result(
                req_id,
                format_mcp_tool_result(
                    {"error": "Tool arguments must be a JSON object."}, is_error=True
                ),
            )
        valid_tools = {t["name"] for t in workspace.tool_definitions()}
        if not isinstance(name, str) or name not in valid_tools:
            return jsonrpc_result(
                req_id,
                format_mcp_tool_result({"error": f"Unknown tool: {name}"}, is_error=True),
            )
        try:
            fn = getattr(workspace, name.replace(".", "_"))
            output = fn(**arguments)
        except Exception as exc:
            return jsonrpc_result(
                req_id,
                format_mcp_tool_result({"error": str(exc)}, is_error=True),
            )
        return jsonrpc_result(req_id, format_mcp_tool_result(dict(output)))

    return jsonrpc_error(req_id, -32601, f"Method not found: {method}")


def main(argv: list[str] | None = None) -> None:
    """Run the stdio JSON-RPC 2.0 mock MCP server until EOF."""
    parser = argparse.ArgumentParser(description="txunwind zero-API-key mock MCP server")
    parser.add_argument("--state-file", default=None, help="Optional JSON file to persist state.")
    args = parser.parse_args(argv)

    workspace = MockWorkspace(state_file=args.state_file)
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError as exc:
            resp: dict[str, Any] | None = jsonrpc_error(None, -32700, f"Parse error: {exc}")
        else:
            resp = (
                handle_mock_mcp_request(workspace, msg)
                if isinstance(msg, dict)
                else jsonrpc_error(None, -32600, "Invalid Request")
            )
        if resp is not None:
            sys.stdout.write(json.dumps(resp, separators=(",", ":")) + "\n")
            sys.stdout.flush()


if __name__ == "__main__":
    main()
