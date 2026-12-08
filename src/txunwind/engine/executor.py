"""Tool execution protocol and callable adapter for SDK, demo, and MCP transports."""

from __future__ import annotations

import dataclasses
import inspect
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Protocol

from pydantic import BaseModel

from txunwind.models import DeadLetterItem

AlertHandler = Callable[[DeadLetterItem], Awaitable[None] | None]
ToolCallable = Callable[..., Any]


class ToolExecutor(Protocol):
    """Transport-agnostic interface for invoking an upstream tool."""

    async def invoke(
        self,
        tool_name: str,
        args: dict[str, Any],
        *,
        tx_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]:
        """Execute a tool call and return a JSON-serializable dictionary result."""
        ...


def normalize_tool_output(raw: Any) -> dict[str, Any]:
    """Normalize arbitrary Python return values into a dictionary for WAL/JSONPath usage."""
    if raw is None:
        return {}
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, BaseModel):
        return raw.model_dump()
    if dataclasses.is_dataclass(raw) and not isinstance(raw, type):
        return dataclasses.asdict(raw)
    return {"result": raw}


class CallableToolExecutor:
    """In-process ToolExecutor dispatching to registered sync or async Python callables."""

    def __init__(self, tools: Mapping[str, ToolCallable] | None = None) -> None:
        self._tools: dict[str, ToolCallable] = dict(tools) if tools else {}

    def register(self, name: str, fn: ToolCallable) -> None:
        """Register a sync or async callable under the given tool name."""
        self._tools[name] = fn

    def has_tool(self, name: str) -> bool:
        """Return True if a callable is registered under the given tool name."""
        return name in self._tools

    def list_tools(self) -> list[str]:
        """Return registered tool names in sorted order."""
        return sorted(self._tools)

    async def invoke(
        self,
        tool_name: str,
        args: dict[str, Any],
        *,
        tx_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]:
        del tx_id, idempotency_key
        fn = self._tools.get(tool_name)
        if fn is None:
            raise KeyError(f"Tool '{tool_name}' is not registered in CallableToolExecutor.")
        result = fn(**args)
        if inspect.isawaitable(result):
            result = await result
        return normalize_tool_output(result)
