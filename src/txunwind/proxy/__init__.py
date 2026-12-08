"""Transparent MCP Proxy (stdio & Streamable HTTP/SSE) for txunwind."""

from __future__ import annotations

from txunwind.proxy.http import HttpUpstreamClient, create_http_proxy_app, run_http_proxy
from txunwind.proxy.meta_tools import META_TOOL_NAMES, get_meta_tool_definitions
from txunwind.proxy.protocol import MCPProxyHandler, MCPUpstream
from txunwind.proxy.stdio import StdioUpstreamClient, run_stdio_proxy

__all__ = [
    "META_TOOL_NAMES",
    "HttpUpstreamClient",
    "MCPProxyHandler",
    "MCPUpstream",
    "StdioUpstreamClient",
    "create_http_proxy_app",
    "get_meta_tool_definitions",
    "run_http_proxy",
    "run_stdio_proxy",
]
