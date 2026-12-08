"""Transparent stdio MCP Proxy wrapping any upstream stdio MCP server subprocess."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from typing import TYPE_CHECKING, Any

from txunwind.models import SagaManifest, new_id
from txunwind.proxy.protocol import (
    MCPProxyHandler,
    extract_mcp_tool_output,
    jsonrpc_error,
)
from txunwind.store.sqlite import SQLiteWALStore

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from txunwind.store.base import WALStore


class StdioUpstreamClient:
    """Async JSON-RPC 2.0 stdio client connected to a child upstream MCP server process."""

    def __init__(self, command: Sequence[str], *, env: dict[str, str] | None = None) -> None:
        self.command = list(command)
        self.env = env
        self._proc: asyncio.subprocess.Process | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._write_lock = asyncio.Lock()
        self._next_id = 0

    async def start(self) -> None:
        if self._proc is not None:
            return
        self._proc = await asyncio.create_subprocess_exec(
            *self.command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=sys.stderr,
            env=self.env,
        )
        self._reader_task = asyncio.create_task(self._read_loop())

    async def close(self) -> None:
        if self._proc is None:
            return
        if self._proc.stdin is not None:
            with contextlib.suppress(Exception):
                self._proc.stdin.close()
        if self._reader_task is not None:
            self._reader_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reader_task
        if self._proc.returncode is None:
            self._proc.terminate()
            try:
                await asyncio.wait_for(self._proc.wait(), timeout=3.0)
            except TimeoutError:
                self._proc.kill()
                await self._proc.wait()
        self._proc = None
        self._reader_task = None

    async def _read_loop(self) -> None:
        assert self._proc is not None and self._proc.stdout is not None
        try:
            while True:
                line = await self._proc.stdout.readline()
                if not line:
                    break
                text = line.decode("utf-8", errors="replace").strip()
                if not text:
                    continue
                try:
                    msg = json.loads(text)
                except json.JSONDecodeError:
                    continue
                if isinstance(msg, dict) and "id" in msg:
                    key = str(msg["id"])
                    fut = self._pending.pop(key, None)
                    if fut is not None and not fut.done():
                        fut.set_result(msg)
        finally:
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(
                        RuntimeError("Upstream MCP server closed stdout unexpectedly.")
                    )
            self._pending.clear()

    async def send_request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        request_id: Any = None,
    ) -> dict[str, Any]:
        del request_id
        if self._proc is None:
            await self.start()
        assert self._proc is not None and self._proc.stdin is not None

        self._next_id += 1
        internal_id = f"txu_{self._next_id}"
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending[internal_id] = fut

        payload: dict[str, Any] = {
            "jsonrpc": "2.0",
            "id": internal_id,
            "method": method,
        }
        if params is not None:
            payload["params"] = params

        encoded = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        async with self._write_lock:
            self._proc.stdin.write(encoded)
            await self._proc.stdin.drain()

        return await fut

    async def send_notification(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        if self._proc is None:
            await self.start()
        assert self._proc is not None and self._proc.stdin is not None

        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params

        encoded = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        async with self._write_lock:
            self._proc.stdin.write(encoded)
            await self._proc.stdin.drain()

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


async def run_stdio_proxy_streams(
    *,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    upstream: StdioUpstreamClient,
    store: WALStore,
    manifest: SagaManifest,
    dry_run: bool = False,
    auto_session: bool = True,
    inject_meta_tools: bool = True,
    session_id: str | None = None,
) -> None:
    """Serve the transparent MCP proxy over arbitrary asyncio streams (used by CLI and tests)."""
    sid = session_id or new_id("sess")
    handler = MCPProxyHandler(
        store=store,
        manifest=manifest,
        upstream=upstream,
        dry_run=dry_run,
        auto_session=auto_session,
        inject_meta_tools=inject_meta_tools,
    )

    await upstream.start()
    try:
        while True:
            raw_line = await reader.readline()
            if not raw_line:
                break
            text = raw_line.decode("utf-8", errors="replace").strip()
            if not text:
                continue

            try:
                msg = json.loads(text)
            except json.JSONDecodeError as exc:
                err_resp = jsonrpc_error(None, -32700, f"Parse error: {exc}")
                writer.write((json.dumps(err_resp, separators=(",", ":")) + "\n").encode("utf-8"))
                await writer.drain()
                continue

            if not isinstance(msg, dict):
                err_resp = jsonrpc_error(None, -32600, "Invalid Request: expected JSON object.")
                writer.write((json.dumps(err_resp, separators=(",", ":")) + "\n").encode("utf-8"))
                await writer.drain()
                continue

            response = await handler.handle_message(msg, session_id=sid)
            if response is not None:
                encoded = (json.dumps(response, separators=(",", ":")) + "\n").encode("utf-8")
                writer.write(encoded)
                await writer.drain()
    finally:
        await upstream.close()


async def run_stdio_proxy(
    *,
    upstream_cmd: Sequence[str],
    manifest: SagaManifest,
    db_path: str | Path = ".txunwind/txunwind.db",
    dry_run: bool = False,
    auto_session: bool = True,
    inject_meta_tools: bool = True,
) -> None:
    """Attach the stdio MCP proxy to process stdin/stdout and run until EOF."""
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: protocol, sys.stdin.buffer)

    write_transport, write_protocol = await loop.connect_write_pipe(
        asyncio.streams.FlowControlMixin, sys.stdout.buffer
    )
    writer = asyncio.StreamWriter(write_transport, write_protocol, reader, loop)

    upstream = StdioUpstreamClient(upstream_cmd)
    with SQLiteWALStore(db_path) as store:
        recovered = store.mark_inflight_steps_unknown()
        if recovered:
            sys.stderr.write(
                f"[txunwind] Crash recovery: marked {len(recovered)} interrupted in-flight "
                "step(s) as 'unknown'.\n"
            )
        await run_stdio_proxy_streams(
            reader=reader,
            writer=writer,
            upstream=upstream,
            store=store,
            manifest=manifest,
            dry_run=dry_run,
            auto_session=auto_session,
            inject_meta_tools=inject_meta_tools,
        )
