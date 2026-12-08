"""Transparent stdio MCP Proxy wrapping any upstream stdio MCP server subprocess."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import sys
from typing import TYPE_CHECKING, Any

from txunwind.models import SagaManifest, new_id
from txunwind.proxy.protocol import (
    MCPProxyHandler,
    extract_mcp_tool_output,
    jsonrpc_error,
    record_raw_mcp_result,
    recover_stale_inflight,
)
from txunwind.store.loader import open_wal_store

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from pathlib import Path

    from txunwind.engine.executor import AlertHandler
    from txunwind.store.base import WALStore

    NotificationCallback = Callable[[dict[str, Any]], Awaitable[None] | None]

DEFAULT_LINE_LIMIT = 16 * 1024 * 1024  # 16 MiB per JSON-RPC NDJSON frame


class StdioUpstreamClient:
    """Async JSON-RPC 2.0 stdio client connected to a child upstream MCP server process."""

    def __init__(
        self,
        command: Sequence[str],
        *,
        env: dict[str, str] | None = None,
        timeout: float | None = 60.0,
        line_limit: int = DEFAULT_LINE_LIMIT,
        on_notification: NotificationCallback | None = None,
    ) -> None:
        self.command = list(command)
        self.env = env
        self._timeout = timeout
        self._line_limit = line_limit
        self._on_notification = on_notification
        self._proc: asyncio.subprocess.Process | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._reader_error: BaseException | None = None
        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._start_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()
        self._next_id = 0

    def set_notification_handler(self, handler: NotificationCallback | None) -> None:
        """Register or clear a callback invoked for upstream server-initiated notifications."""
        self._on_notification = handler

    async def start(self) -> None:
        async with self._start_lock:
            if self._proc is not None:
                return
            self._reader_error = None
            self._proc = await asyncio.create_subprocess_exec(
                *self.command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=sys.stderr,
                env=self.env,
                limit=self._line_limit,
            )
            self._reader_task = asyncio.create_task(self._read_loop())

    async def close(self) -> None:
        proc = self._proc
        reader_task = self._reader_task
        self._proc = None
        self._reader_task = None
        if proc is None:
            return
        try:
            if proc.stdin is not None:
                with contextlib.suppress(Exception):
                    proc.stdin.close()
            if reader_task is not None:
                reader_task.cancel()
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await reader_task
        finally:
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=3.0)
                except TimeoutError:
                    with contextlib.suppress(ProcessLookupError):
                        proc.kill()
                    await proc.wait()
            for fut in list(self._pending.values()):
                if not fut.done():
                    fut.set_exception(RuntimeError("Upstream MCP client closed."))
            self._pending.clear()

    async def _write_raw(self, payload: dict[str, Any]) -> None:
        if self._proc is None or self._proc.stdin is None:
            raise RuntimeError("Upstream MCP server stdin is not available.")
        encoded = (json.dumps(payload, separators=(",", ":"), default=str) + "\n").encode("utf-8")
        try:
            async with self._write_lock:
                self._proc.stdin.write(encoded)
                await self._proc.stdin.drain()
        except (BrokenPipeError, ConnectionResetError, OSError) as exc:
            rc = self._proc.returncode if self._proc is not None else None
            rc_suffix = f" (exit code {rc})" if rc is not None else ""
            raise RuntimeError(f"Upstream MCP server pipe closed{rc_suffix}: {exc}") from exc

    async def _dispatch_notification(self, msg: dict[str, Any]) -> None:
        handler = self._on_notification
        if handler is None:
            return
        with contextlib.suppress(Exception):
            res = handler(msg)
            if inspect.isawaitable(res):
                await res

    async def _read_loop(self) -> None:
        proc = self._proc
        assert proc is not None and proc.stdout is not None
        stdout = proc.stdout
        cancelled = False
        try:
            while True:
                try:
                    line = await stdout.readline()
                except ValueError as exc:
                    self._reader_error = RuntimeError(
                        f"Upstream MCP message exceeded {self._line_limit} byte limit: {exc}"
                    )
                    break
                if not line:
                    break
                text = line.decode("utf-8", errors="replace").strip()
                if not text:
                    continue
                try:
                    msg = json.loads(text)
                except json.JSONDecodeError:
                    continue
                if not isinstance(msg, dict):
                    continue
                if "id" in msg and ("result" in msg or "error" in msg):
                    key = str(msg["id"])
                    fut = self._pending.pop(key, None)
                    if fut is not None and not fut.done():
                        fut.set_result(msg)
                elif "method" in msg and "id" not in msg:
                    await self._dispatch_notification(msg)
                elif "method" in msg and "id" in msg and msg["method"] == "ping":
                    with contextlib.suppress(Exception):
                        await self._write_raw({"jsonrpc": "2.0", "id": msg["id"], "result": {}})
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            if self._reader_error is not None:
                err: BaseException = self._reader_error
            else:
                rc = proc.returncode
                if rc is None and not cancelled:
                    with contextlib.suppress(TimeoutError, asyncio.CancelledError):
                        rc = await asyncio.wait_for(proc.wait(), timeout=0.05)
                if rc is not None:
                    err = RuntimeError(
                        f"Upstream MCP server closed stdout unexpectedly (exit code {rc})."
                    )
                else:
                    err = RuntimeError("Upstream MCP server closed stdout unexpectedly.")
                self._reader_error = err
            for fut in list(self._pending.values()):
                if not fut.done():
                    fut.set_exception(err)
            self._pending.clear()

    async def _ensure_running(self) -> None:
        if self._proc is None:
            await self.start()
        assert self._proc is not None
        if self._proc.returncode is not None:
            raise RuntimeError(
                f"Upstream MCP server exited unexpectedly (exit code {self._proc.returncode})."
            )
        if self._reader_task is not None and self._reader_task.done():
            raise self._reader_error or RuntimeError(
                "Upstream MCP server reader loop stopped unexpectedly."
            )

    async def send_request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        request_id: Any = None,
    ) -> dict[str, Any]:
        del request_id
        await self._ensure_running()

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

        try:
            await self._write_raw(payload)
            if self._timeout is not None:
                try:
                    return await asyncio.wait_for(fut, timeout=self._timeout)
                except TimeoutError as exc:
                    raise TimeoutError(
                        f"Upstream MCP request '{method}' timed out after {self._timeout}s."
                    ) from exc
            return await fut
        finally:
            self._pending.pop(internal_id, None)

    async def send_notification(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        await self._ensure_running()
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        await self._write_raw(payload)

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
    max_concurrency: int = 16,
    alert_handler: AlertHandler | None = None,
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
        alert_handler=alert_handler,
    )

    write_lock = asyncio.Lock()
    sem = asyncio.Semaphore(max(1, max_concurrency))
    in_flight: set[asyncio.Task[None]] = set()

    async def _write_frame(payload: dict[str, Any] | list[dict[str, Any]]) -> None:
        encoded = (json.dumps(payload, separators=(",", ":"), default=str) + "\n").encode("utf-8")
        async with write_lock:
            writer.write(encoded)
            await writer.drain()

    async def _dispatch_single(msg: dict[str, Any]) -> dict[str, Any] | None:
        try:
            return await handler.handle_message(msg, session_id=sid)
        except Exception as exc:
            if "id" in msg:
                return jsonrpc_error(
                    msg.get("id"),
                    -32603,
                    f"Internal proxy error: {exc}",
                    data={"error_type": type(exc).__name__},
                )
            return None

    async def _handle_payload(payload: dict[str, Any] | list[Any]) -> None:
        async with sem:
            if isinstance(payload, list):
                responses: list[dict[str, Any]] = []
                for item in payload:
                    if not isinstance(item, dict):
                        responses.append(
                            jsonrpc_error(None, -32600, "Invalid Request: expected JSON object.")
                        )
                    else:
                        resp = await _dispatch_single(item)
                        if resp is not None:
                            responses.append(resp)
                if responses:
                    with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                        await _write_frame(responses)
                return

            resp = await _dispatch_single(payload)
            if resp is not None:
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    await _write_frame(resp)

    upstream.set_notification_handler(_write_frame)
    await upstream.start()
    try:
        while True:
            try:
                raw_line = await reader.readline()
            except ValueError as exc:
                err_resp = jsonrpc_error(
                    None, -32600, f"Invalid Request: frame exceeded line limit ({exc})."
                )
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    await _write_frame(err_resp)
                break
            if not raw_line:
                break
            text = raw_line.decode("utf-8", errors="replace").strip()
            if not text:
                continue

            try:
                msg = json.loads(text)
            except json.JSONDecodeError as exc:
                err_resp = jsonrpc_error(None, -32700, f"Parse error: {exc}")
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    await _write_frame(err_resp)
                continue

            if isinstance(msg, list):
                if not msg:
                    err_resp = jsonrpc_error(None, -32600, "Invalid Request: empty batch.")
                    with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                        await _write_frame(err_resp)
                    continue
            elif not isinstance(msg, dict):
                err_resp = jsonrpc_error(None, -32600, "Invalid Request: expected JSON object.")
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    await _write_frame(err_resp)
                continue

            task = asyncio.create_task(_handle_payload(msg))
            in_flight.add(task)
            task.add_done_callback(in_flight.discard)

        if in_flight:
            await asyncio.gather(*list(in_flight), return_exceptions=True)
    finally:
        for task in list(in_flight):
            if not task.done():
                task.cancel()
        if in_flight:
            await asyncio.gather(*list(in_flight), return_exceptions=True)
        upstream.set_notification_handler(None)
        await upstream.close()


async def run_stdio_proxy(
    *,
    upstream_cmd: Sequence[str],
    manifest: SagaManifest,
    db_path: str | Path = ".txunwind/txunwind.db",
    store_spec: str | None = None,
    dry_run: bool = False,
    auto_session: bool = True,
    inject_meta_tools: bool = True,
    env: dict[str, str] | None = None,
    timeout: float | None = 60.0,
    line_limit: int = DEFAULT_LINE_LIMIT,
    max_concurrency: int = 16,
    alert_handler: AlertHandler | None = None,
) -> None:
    """Attach the stdio MCP proxy to process stdin/stdout and run until EOF."""
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=line_limit)
    protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: protocol, sys.stdin.buffer)

    write_transport, write_protocol = await loop.connect_write_pipe(
        asyncio.streams.FlowControlMixin, sys.stdout.buffer
    )
    writer = asyncio.StreamWriter(write_transport, write_protocol, reader, loop)

    upstream = StdioUpstreamClient(
        upstream_cmd,
        env=env,
        timeout=timeout,
        line_limit=line_limit,
    )
    try:
        with contextlib.closing(open_wal_store(store_spec, db_path=db_path)) as store:
            recovered = recover_stale_inflight(store, stale_after_seconds=30.0)
            if recovered:
                sys.stderr.write(
                    f"[txunwind] Crash recovery: recovered {recovered} stale interrupted "
                    "in-flight record(s).\n"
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
                max_concurrency=max_concurrency,
                alert_handler=alert_handler,
            )
    finally:
        with contextlib.suppress(Exception):
            write_transport.close()
