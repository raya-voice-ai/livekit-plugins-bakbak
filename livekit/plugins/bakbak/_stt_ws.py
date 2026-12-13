# Copyright 2026 Raya Voice AI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The real-time speech-to-text stream over aiohttp (BEHAVIOR.md §12.3-§12.6).

`STTSession` is one recognition: it opens connections, writes the start message,
audio and control messages, reads every server message, keeps the heartbeat,
and reconnects with the audio that was not final yet, all as `_stt_core`
decides. One task supervises the connections; each connection has one writer,
one reader and one heartbeat task, so events are never held up by sends and a
send stuck behind a dead peer does not stop the heartbeat from noticing it.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import Any

import aiohttp
from livekit.agents import APIConnectionError, APIError, APITimeoutError

from . import _errors
from ._stt_core import Connection, StreamCore, StreamEvent
from ._ws import _NO_REDIRECTS, _Redirected
from .log import logger

STT_STREAM_PATH = "/v1/speech-to-text/stream"

_MAX_MESSAGE_SIZE = 4 * 1024 * 1024
_CLOSE_TIMEOUT = 1.0  # longest wait for the server to answer our close

Sleep = Callable[[float], Awaitable[None]]


class HandshakeSessions:
    """A session that refuses redirects (§8), sharing a given session's connections.

    aiohttp's ``ws_connect`` cannot be told not to follow redirects, and on a hop
    to another origin it keeps ``X-API-Key``: the handshake runs on a session
    whose trace stops any redirect."""

    def __init__(self, base: Callable[[], aiohttp.ClientSession]) -> None:
        self._base = base
        self._session: aiohttp.ClientSession | None = None
        self._stale: list[aiohttp.ClientSession] = []

    def base(self) -> aiohttp.ClientSession:
        return self._base()

    def get(self) -> aiohttp.ClientSession:
        base = self._base()
        if base.closed or base.connector is None:
            raise RuntimeError("Session is closed")
        session = self._session
        if session is None or session.closed or session.connector is not base.connector:
            if session is not None and not session.closed:
                self._stale.append(session)
            session = self._session = aiohttp.ClientSession(
                connector=base.connector,
                connector_owner=False,  # the given session owns, and closes, the connections
                trust_env=base.trust_env,
                trace_configs=[_NO_REDIRECTS],
            )
        return session

    async def aclose(self) -> None:
        sessions = [*self._stale, *([self._session] if self._session else [])]
        self._stale.clear()
        self._session = None
        for session in sessions:
            if not session.closed:
                await session.close()


class _OpenFailed(Exception):
    def __init__(self, error: APIError, retry_after: str | None) -> None:
        super().__init__(error.message)
        self.error = error
        self.retry_after = retry_after


def _drop(ws: aiohttp.ClientWebSocketResponse[Any]) -> None:
    """Drop the connection now, without a closing handshake: the reader returns."""
    conn = ws._response.connection
    transport = conn.transport if conn is not None else None
    if transport is not None:
        transport.abort()
    else:
        ws._response.close()


class STTSession:
    """One real-time stream across all its connections.

    ``send``, ``finalize`` and ``end`` never wait: they record the input and wake
    the writer, so live audio is never blocked by the network or an outage.
    """

    def __init__(
        self,
        *,
        url: str,
        headers: Mapping[str, str],
        start: Mapping[str, object],
        sessions: HandshakeSessions,
        max_retries: int,
        connect_timeout: float,
        heartbeat_interval: float | None,
        sleep: Sleep = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.url = url
        self._headers = dict(headers)
        self._sessions = sessions
        self._connect_timeout = connect_timeout
        self._sleep = sleep
        self.core = StreamCore(
            start, max_retries=max_retries, heartbeat_interval=heartbeat_interval, clock=clock
        )
        self._supervisor: asyncio.Task[None] | None = None
        self._first = asyncio.Event()  # the first connection attempt has an outcome
        self._changed = asyncio.Event()  # events or state for the event reader
        self._outgoing = asyncio.Event()  # input for the writer
        self.connect_seconds: float | None = None  # the first connection's handshake
        self.request_id: str | None = None  # X-Request-Id of the current connection

    # Input

    async def connect(self) -> None:
        """Open the first connection and send the start message (§12.6).

        Raises the error of a refused upgrade, after the retries of §12.4."""
        core = self.core
        if core.error is not None:
            raise core.error
        if core.closed:
            raise RuntimeError("the stream is closed")
        self._start()
        await self._first.wait()
        if core.connections == 0 and core.error is not None:
            raise core.error

    def send(self, audio: bytes) -> None:
        self.core.add_audio(audio)
        self._start()
        self._outgoing.set()

    def finalize(self) -> None:
        self.core.add_finalize()
        self._start()
        self._outgoing.set()

    def end(self) -> None:
        if self.core.add_end():
            self._start()
            self._outgoing.set()

    # Output

    async def events(self) -> AsyncIterator[StreamEvent]:
        """The stream's events in order, until ``Finished``; raises its error
        (after the events before it) if it fails for good."""
        core = self.core
        while True:
            event = core.pop_event()
            if event is not None:
                yield event
                continue
            if core.error is not None:
                raise core.error
            if core.over:
                return
            self._changed.clear()
            if not core.events and not core.over:
                await self._changed.wait()

    async def aclose(self) -> None:
        """Stop now: close the connection with 1000 without ending the audio."""
        conn = self.core.close()
        self._notify()
        self._first.set()
        if conn is not None:
            await _close(conn.transport)
        supervisor, self._supervisor = self._supervisor, None
        if supervisor is not None and not supervisor.done():
            supervisor.cancel()
            await asyncio.gather(supervisor, return_exceptions=True)

    # Internals

    def _notify(self) -> None:
        self._changed.set()

    def _start(self) -> None:
        if self._supervisor is None and not self.core.over:
            self._supervisor = asyncio.create_task(self._supervise(), name="bakbak-stt-stream")

    async def _supervise(self) -> None:
        core = self.core
        try:
            while not core.over:
                started = time.perf_counter()
                try:
                    ws = await self._open()
                except _OpenFailed as failed:
                    decision = core.on_connect_failed(failed.error, failed.retry_after)
                    self._first.set()
                    self._notify()
                    if decision.action != "reconnect":
                        break
                    await self._sleep(decision.delay)
                    continue
                if core.over:
                    await _close(ws)
                    break
                if self.connect_seconds is None:
                    self.connect_seconds = time.perf_counter() - started
                self.request_id = ws._response.headers.get("X-Request-Id")
                conn = core.opened(ws, self.request_id)
                self._first.set()
                self._notify()
                code, reason = await self._serve(conn)
                decision = core.on_close(conn, code, reason)
                self._notify()
                if decision.action != "reconnect":
                    break
                if decision.delay:
                    await self._sleep(decision.delay)
        except asyncio.CancelledError:
            raise
        except Exception:  # never leave a waiting reader without an outcome
            logger.exception("the Bakbak speech-to-text stream failed unexpectedly")
            core.fail(APIConnectionError("The stream failed unexpectedly.", retryable=False))
        finally:
            self._first.set()
            self._notify()

    async def _open(self) -> aiohttp.ClientWebSocketResponse[Any]:
        failure: _OpenFailed
        try:
            base = self._sessions.base()
            return await asyncio.wait_for(
                self._sessions.get().ws_connect(
                    self.url,
                    headers=self._headers,
                    compress=0,  # §12.6: compression off
                    max_msg_size=_MAX_MESSAGE_SIZE,
                    # The proxy LiveKit configures on its shared session (aiohttp 3.11+).
                    proxy=getattr(base, "_default_proxy", None),
                    proxy_auth=getattr(base, "_default_proxy_auth", None),
                ),
                self._connect_timeout,
            )
        except asyncio.TimeoutError as e:
            error: APIError = APITimeoutError("Timed out connecting to the Bakbak API.")
            failure = _OpenFailed(_errors.detached(error, e), None)
        except _Redirected as e:
            # A 3xx is reported with its status and never retried (BEHAVIOR.md §8).
            error = _errors.status_error(e.status, None, request_id=e.request_id)
            error.retryable = False
            failure = _OpenFailed(error, None)
        except aiohttp.WSServerHandshakeError as e:
            # aiohttp drops the refusal's body, so only its status and headers are known.
            headers = e.headers or {}
            error = _errors.status_error(e.status, None, request_id=headers.get("X-Request-Id"))
            failure = _OpenFailed(_errors.detached(error, e), headers.get("Retry-After"))
        except Exception as e:
            # aiohttp and OS errors, and the RuntimeError of a closed session.
            error = APIConnectionError("Could not connect to the Bakbak API.")
            failure = _OpenFailed(_errors.detached(error, e), None)
        raise failure  # outside the except block: see _errors.detached

    async def _serve(self, conn: Connection) -> tuple[int, str]:
        ws: aiohttp.ClientWebSocketResponse[Any] = conn.transport
        tasks = [asyncio.create_task(self._write(conn))]
        if self.core.heartbeat_interval is not None:
            tasks.append(asyncio.create_task(self._heartbeat(conn)))
        try:
            return await self._read(conn)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if not ws.closed:
                await _close(ws)

    async def _write(self, conn: Connection) -> None:
        ws: aiohttp.ClientWebSocketResponse[Any] = conn.transport
        core = self.core
        try:
            while conn is core.conn and not ws.closed:
                self._outgoing.clear()  # before taking, so no input is missed
                for item in core.take_outgoing(conn):
                    if isinstance(item, bytes):
                        await ws.send_bytes(item)
                    else:
                        await ws.send_str(item)
                await self._outgoing.wait()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            # The reader sees the drop; the audio is kept and sent again.
            logger.debug("Bakbak stream write failed on connection %d: %s", conn.id, e)
            _drop(ws)

    async def _heartbeat(self, conn: Connection) -> None:
        ws: aiohttp.ClientWebSocketResponse[Any] = conn.transport
        core = self.core
        while True:
            wait = core.heartbeat(conn)
            if conn.dead:
                logger.debug("Bakbak stream connection %d missed its heartbeat", conn.id)
                _drop(ws)
                return
            if conn.pings:
                self._outgoing.set()
            if wait is None:
                return
            await asyncio.sleep(wait)

    async def _read(self, conn: Connection) -> tuple[int, str]:
        ws: aiohttp.ClientWebSocketResponse[Any] = conn.transport
        core = self.core
        reason = ""
        try:
            while True:
                msg = await ws.receive()
                if msg.type is aiohttp.WSMsgType.TEXT:
                    close_now = core.on_text(conn, msg.data)
                    self._notify()
                    if close_now or core.finished:
                        await _close(ws)
                        break
                elif msg.type is aiohttp.WSMsgType.CLOSE:
                    reason = msg.extra if isinstance(msg.extra, str) else ""
                    break
                elif msg.type in (
                    aiohttp.WSMsgType.CLOSING,
                    aiohttp.WSMsgType.CLOSED,
                    aiohttp.WSMsgType.ERROR,
                ):
                    break
                # Binary messages are not part of the protocol: ignored.
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.debug("Bakbak stream read failed on connection %d: %s", conn.id, e)
        return ws.close_code or 1006, reason


async def _close(ws: aiohttp.ClientWebSocketResponse[Any]) -> None:
    if ws.closed:
        return
    # A peer that stopped answering never sends its close frame back; aiohttp
    # would wait 10 s for it. Cancelling the wait drops the connection.
    with contextlib.suppress(Exception):
        await asyncio.wait_for(ws.close(), _CLOSE_TIMEOUT)
    if not ws.closed:
        _drop(ws)
