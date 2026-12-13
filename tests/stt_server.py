"""Mock speech-to-text servers: one plays conformance/stt scenarios (see
conformance/README.md, "Speech-to-text scenarios"), one runs a test's own
handler for each connection."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from aiohttp import BodyPartReader, WSMsgType, web

STREAM_PATH = "/v1/speech-to-text/stream"
_WAIT = 5.0


def pattern(start: int, length: int) -> bytes:
    """The audio of every stream scenario: the byte at position p is p % 251."""
    return bytes(p % 251 for p in range(start, start + length))


def _subset(expected: Mapping[str, Any], actual: Mapping[str, Any]) -> bool:
    return all(key in actual and actual[key] == value for key, value in expected.items())


class _Server:
    def __init__(self) -> None:
        self.failures: list[str] = []
        self.ws_connections = 0
        self.http_attempts = 0
        self.headers: list[dict[str, str]] = []
        self._runner: web.AppRunner | None = None
        self._open: set[web.WebSocketResponse] = set()
        self.base_url = ""

    async def start(self) -> str:
        app = web.Application()
        app.router.add_get(STREAM_PATH, self._ws_entry)
        app.router.add_post("/transcribe", self._http)
        self._runner = web.AppRunner(app, handle_signals=False, shutdown_timeout=0.1)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "127.0.0.1", 0)
        await site.start()
        server = site._server
        assert isinstance(server, asyncio.Server)
        self.base_url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        return self.base_url

    async def stop(self) -> None:
        for ws in list(self._open):
            await ws.close()
        if self._runner is not None:
            await self._runner.cleanup()

    def fail(self, message: str) -> None:
        self.failures.append(message)

    async def _ws_entry(self, request: web.Request) -> web.StreamResponse:
        index = self.ws_connections
        self.ws_connections += 1
        self.headers.append({k.lower(): v for k, v in request.headers.items()})
        return await self._ws(request, index)

    async def _ws(self, request: web.Request, index: int) -> web.StreamResponse:
        raise NotImplementedError

    async def _http(self, request: web.Request) -> web.StreamResponse:
        self.http_attempts += 1
        self.fail("unexpected HTTP request")
        return web.Response(status=599)

    async def accept(
        self, request: web.Request, request_id: str | None = None
    ) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        if request_id is not None:
            ws.headers["X-Request-Id"] = request_id
        await ws.prepare(request)
        self._open.add(ws)
        return ws

    def done(self, ws: web.WebSocketResponse) -> None:
        self._open.discard(ws)


class ScriptedSTTServer(_Server):
    """Serves one scenario's ``exchanges`` (whole files) or ``connections`` (streams)."""

    def __init__(self, scenario: Mapping[str, Any]) -> None:
        super().__init__()
        self.exchanges: list[dict[str, Any]] = list(scenario.get("exchanges", []))
        self.connections: list[dict[str, Any]] = list(scenario.get("connections", []))

    # -- whole files ----------------------------------------------------------

    async def _http(self, request: web.Request) -> web.StreamResponse:
        index = self.http_attempts
        self.http_attempts += 1
        if index >= len(self.exchanges):
            self.fail(f"unexpected HTTP attempt #{index + 1}")
            return web.Response(status=599)
        exchange = self.exchanges[index]
        expected = exchange["expect_request"]
        where = f"attempt {index + 1}"
        if request.method != expected["method"] or request.path != expected["path"]:
            self.fail(f"{where}: {request.method} {request.path}")
        headers = {k.lower(): v for k, v in request.headers.items()}
        if not _subset(expected.get("headers", {}), headers):
            self.fail(f"{where}: headers lack {expected.get('headers')}")
        if "multipart" in expected:
            fields: list[list[str]] = []
            file: dict[str, Any] = {}
            reader = await request.multipart()
            while (part := await reader.next()) is not None:
                assert isinstance(part, BodyPartReader)
                data = await part.read()
                if part.name == "file":
                    file = {
                        "filename": part.filename,
                        "content_type": part.headers.get("Content-Type"),
                        "sha256": hashlib.sha256(data).hexdigest(),
                    }
                else:
                    fields.append([str(part.name), bytes(data).decode()])
            if fields != expected["multipart"]["fields"]:
                self.fail(f"{where}: fields {fields}")
            if file != expected["multipart"]["file"]:
                self.fail(f"{where}: file part {file}")
        response = exchange["response"]
        if response.get("network_error"):
            assert request.transport is not None
            request.transport.abort()
            raise asyncio.CancelledError
        body = (
            json.dumps(response["json"]).encode()
            if "json" in response
            else base64.b64decode(response.get("body_base64", ""))
        )
        return web.Response(
            status=response["status"], headers=dict(response.get("headers", {})), body=body
        )

    # -- streams --------------------------------------------------------------

    async def _ws(self, request: web.Request, index: int) -> web.StreamResponse:
        if index >= len(self.connections):
            self.fail(f"unexpected WebSocket connection #{index + 1}")
            return web.Response(status=599)
        connection = self.connections[index]
        headers = self.headers[-1]
        if not _subset(connection.get("expect_headers", {}), headers):
            self.fail(f"connection {index + 1}: headers lack {connection['expect_headers']}")
        if "reject" in connection:
            reject = connection["reject"]
            return web.Response(
                status=reject["status"],
                headers=reject.get("headers", {}),
                body=json.dumps(reject["json"]).encode(),
            )
        ws = await self.accept(request)
        try:
            await self._script(request, ws, index, connection["script"])
        finally:
            self.done(ws)
        return ws

    async def _next(self, ws: web.WebSocketResponse, here: str) -> Any:
        try:
            msg = await asyncio.wait_for(ws.receive(), _WAIT)
        except asyncio.TimeoutError:
            self.fail(f"{here}: no message within {_WAIT} s")
            return None
        if msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED, WSMsgType.ERROR):
            self.fail(f"{here}: the client closed the connection")
            return None
        return msg

    async def _text(self, ws: web.WebSocketResponse, here: str) -> str | None:
        msg = await self._next(ws, here)
        if msg is None:
            return None
        if msg.type is not WSMsgType.TEXT:
            self.fail(f"{here}: {msg.type}, expected text")
            return None
        return msg.data

    async def _script(
        self,
        request: web.Request,
        ws: web.WebSocketResponse,
        index: int,
        script: list[dict[str, Any]],
    ) -> None:
        leftover = b""
        for n, step in enumerate(script):
            here = f"connection {index + 1} step {n + 1}"
            if "recv_start" in step or "recv" in step:
                expected = step.get("recv_start", step.get("recv"))
                raw = await self._text(ws, here)
                if raw is None:
                    return
                if json.loads(raw) != expected:
                    self.fail(f"{here}: {raw} != {expected}")
            elif "recv_end" in step:
                raw = await self._text(ws, here)
                if raw is None:
                    return
                if raw != "":
                    self.fail(f"{here}: {raw!r}, expected the end of the audio")
            elif "recv_audio" in step:
                spec = step["recv_audio"]
                want, limit = spec["bytes"], spec.get("max_message")
                got = bytearray(leftover)
                while len(got) < want:
                    msg = await self._next(ws, here)
                    if msg is None:
                        return
                    if msg.type is not WSMsgType.BINARY:
                        self.fail(f"{here}: {msg.type} {msg.data!r} after {len(got)} audio bytes")
                        return
                    if limit is not None and len(msg.data) > limit:
                        self.fail(f"{here}: a message of {len(msg.data)} bytes")
                    got += msg.data
                data, leftover = bytes(got[:want]), bytes(got[want:])
                if data != pattern(spec["from"], want):
                    expected_audio = pattern(spec["from"], want)
                    at = next(i for i in range(want) if data[i] != expected_audio[i])
                    self.fail(f"{here}: audio differs at stream position {spec['from'] + at}")
            elif "send" in step:
                await ws.send_str(json.dumps(step["send"], ensure_ascii=False))
            elif "close" in step:
                close = step["close"]
                await ws.close(code=close["code"], message=close.get("reason", "").encode())
                return
            elif step.get("drop"):
                assert request.transport is not None
                request.transport.abort()
                return
            elif "expect_close" in step:
                code = step["expect_close"]["code"]
                try:
                    while True:
                        msg = await asyncio.wait_for(ws.receive(), _WAIT)
                        if msg.type is WSMsgType.CLOSE:
                            if msg.data != code:
                                self.fail(f"{here}: closed with {msg.data}, expected {code}")
                            return
                        if msg.type in (WSMsgType.CLOSING, WSMsgType.CLOSED, WSMsgType.ERROR):
                            self.fail(f"{here}: no close frame ({msg.type})")
                            return
                except asyncio.TimeoutError:
                    self.fail(f"{here}: the client did not close within {_WAIT} s")
                return
        async for _ in ws:  # later client messages are ignored
            pass


Handler = Callable[["HandlerSTTServer", web.WebSocketResponse, int], Awaitable[None]]


class HandlerSTTServer(_Server):
    """Runs ``handler(server, ws, index)`` for each stream connection, and answers
    ``/transcribe`` with ``transcribe(request)``."""

    def __init__(
        self,
        handler: Handler | None = None,
        transcribe: Callable[[web.Request], Awaitable[web.StreamResponse]] | None = None,
    ) -> None:
        super().__init__()
        self.handler = handler
        self.transcribe = transcribe
        self.received: list[tuple[int, str | bytes]] = []  # (connection, message)
        self.requests: list[web.Request] = []

    def texts(self, index: int | None = None) -> list[str]:
        return [m for i, m in self.received if isinstance(m, str) and (index is None or i == index)]

    def audio(self, index: int) -> bytes:
        return b"".join(m for i, m in self.received if i == index and isinstance(m, bytes))

    async def _ws(self, request: web.Request, index: int) -> web.StreamResponse:
        assert self.handler is not None
        ws = await self.accept(request, f"req_ws_{index}")
        try:
            await self.handler(self, ws, index)
        finally:
            self.done(ws)
        return ws

    async def recv(self, ws: web.WebSocketResponse, index: int) -> str | bytes | None:
        """The next message, recorded; None once the client closed."""
        msg = await ws.receive()
        if msg.type is WSMsgType.TEXT:
            self.received.append((index, msg.data))
            return msg.data
        if msg.type is WSMsgType.BINARY:
            self.received.append((index, msg.data))
            return msg.data
        return None

    async def _http(self, request: web.Request) -> web.StreamResponse:
        self.http_attempts += 1
        self.requests.append(request)
        assert self.transcribe is not None
        return await self.transcribe(request)
