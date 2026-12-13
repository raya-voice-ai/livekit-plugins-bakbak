"""conformance/stt/*.json against the plugin's speech-to-text transports.

- Whole files: every exchange is one attempt of ``_stt_http.transcribe`` with the
  scenario's exact file and the form fields the plugin's options produce (§12.2).
  An attempt the scenario retries must fail with a retryable error; the last one
  must give the expected result or error. LiveKit's ``STT.recognize`` owns the
  retries and their waits (§9), so the scenario's ``sleeps`` are not LiveKit's.
- Streams: the scenarios run on ``_stt_ws.STTSession``, the stream the plugin's
  ``SpeechStream`` drives, with its events in the §12.3 names, its reconnects,
  replay, waits and errors. Errors are mapped onto LiveKit's classes as in
  conformance_support.py; a stream error message's ``error_code`` is its
  ``error_type`` (§12.3), which the error's ``body`` holds under that name.
"""

from __future__ import annotations

import base64
import dataclasses
from collections.abc import AsyncIterator, Mapping
from typing import Any

import aiohttp
import pytest
from livekit.agents import APIError, APIStatusError

from livekit.plugins import bakbak
from livekit.plugins.bakbak import _stt_http
from livekit.plugins.bakbak._stt_core import StreamEvent
from livekit.plugins.bakbak._stt_ws import STT_STREAM_PATH, HandshakeSessions, STTSession
from livekit.plugins.bakbak.stt import _wss

from .conformance_support import assert_error, assert_sleeps, load
from .stt_server import ScriptedSTTServer, pattern

SCENARIOS = load("stt")
TRANSCRIBE = [s for s in SCENARIOS if s["kind"] == "transcribe"]
STREAM = [s for s in SCENARIOS if s["kind"] == "stream"]
START = {"model": "k1", "audio_format": "pcm_s16le", "sample_rate": 16000, "num_channels": 1}


def assert_stt_error(error: BaseException, expected: Mapping[str, Any]) -> None:
    wanted = dict(expected)
    if wanted.get("class") == "APIError":  # an unreadable body: the response's status
        assert isinstance(error, APIStatusError), repr(error)
        assert error.status_code == wanted["status"]
        assert error.request_id == wanted.get("request_id", error.request_id)
        return
    body = getattr(error, "body", None)
    if "error_code" in wanted and isinstance(body, Mapping) and "error_type" in body:
        assert body["error_type"] == wanted.pop("error_code")
    if body is None:
        # aiohttp drops the body of a refused upgrade: only its status and headers
        # are known, so the gateway's message and request id cannot be read.
        wanted.pop("message", None)
        wanted.pop("request_id", None)
    assert isinstance(error, APIError), repr(error)
    assert_error(error, wanted, audio_bytes=0)


# Whole files


@pytest.mark.parametrize("scenario", TRANSCRIBE, ids=[s["id"] for s in TRANSCRIBE])
async def test_transcribe(scenario: dict[str, Any], session: aiohttp.ClientSession) -> None:
    call, expect = scenario["call"], scenario["expect"]
    data = base64.b64decode(call["file"]["base64"])
    filename = call["file"].get("filename") or _stt_http.audio_name(data)
    params = dict(call["params"])
    language = params.pop("language", None)
    stt = bakbak.STT(api_key="test-key", http_session=session, **params)
    body, content_type = _stt_http.encode_form(data, filename, stt._opts.form_fields(language))
    server = ScriptedSTTServer(scenario)
    base = await server.start()
    outcomes: list[_stt_http.TranscribeResult | APIError] = []
    try:
        for _ in scenario["exchanges"]:
            try:
                outcomes.append(
                    await _stt_http.transcribe(
                        session,
                        f"{base}{_stt_http.TRANSCRIBE_PATH}",
                        headers=stt._headers,
                        body=body,
                        content_type=content_type,
                        timeout=5,
                    )
                )
            except APIError as e:
                outcomes.append(e)
    finally:
        await server.stop()
    assert server.failures == []
    *retried, last = outcomes
    for outcome in retried:
        assert isinstance(outcome, APIError), f"an attempt the scenario retries gave {outcome!r}"
        assert outcome.retryable, repr(outcome)
    if "error" in expect:
        assert isinstance(last, APIError), f"expected {expect['error']['class']}, got {last!r}"
        assert_stt_error(last, expect["error"])
        return
    assert isinstance(last, _stt_http.TranscribeResult), repr(last)
    actual = {
        "transcript": last.transcript,
        "status": last.status,
        "language": last.language,
        "duration_ms": last.duration_ms,
        "segments": last.segments,
        "request_id": last.request_id,
    }
    for key, value in expect["result"].items():
        assert actual[key] == value, key


# Real-time streams


def _drop_none(value: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in value.items() if v is not None}


def _event_dict(event: StreamEvent) -> dict[str, Any]:
    data: dict[str, Any] = {"type": event.type}
    for f in dataclasses.fields(event):
        data[f.name] = getattr(event, f.name)
    if "tokens" in data:
        data["tokens"] = [_drop_none(dataclasses.asdict(t)) for t in data["tokens"]]
    if "data" in data:
        data["data"] = dict(data["data"])
    return data


@pytest.mark.parametrize("scenario", STREAM, ids=[s["id"] for s in STREAM])
async def test_stream(scenario: dict[str, Any], session: aiohttp.ClientSession) -> None:
    expect = scenario["expect"]
    server = ScriptedSTTServer(scenario)
    base = await server.start()
    sleeps: list[float] = []

    async def record(delay: float) -> None:
        sleeps.append(delay)

    sessions = HandshakeSessions(lambda: session)
    stream = STTSession(
        url=_wss(base, STT_STREAM_PATH),
        headers=bakbak.STT(api_key="test-key", http_session=session)._headers,
        start={**START, **scenario["params"]},
        sessions=sessions,
        max_retries=int(scenario.get("options", {}).get("max_retries", 2)),
        connect_timeout=5,
        heartbeat_interval=None,
        sleep=record,
    )
    reader: AsyncIterator[StreamEvent] = stream.events()
    events: list[StreamEvent] = []
    error: BaseException | None = None
    connect_error: BaseException | None = None
    position = 0
    try:
        try:
            for op in scenario["client"]:
                kind = op["op"]
                if kind == "connect":
                    try:
                        await stream.connect()
                    except APIError as e:
                        connect_error = e
                        break
                elif kind == "send_audio":
                    total, chunk = op["bytes"], op.get("chunk") or op["bytes"]
                    end = position + total
                    while position < end:
                        n = min(chunk, end - position)
                        stream.send(pattern(position, n))
                        position += n
                elif kind == "finalize":
                    stream.finalize()
                elif kind == "end":
                    stream.end()
                elif kind == "close":
                    await stream.aclose()
                else:
                    assert kind == "wait_event", kind
                    seen = 0
                    while seen < op.get("count", 1):
                        try:
                            event = await reader.__anext__()
                        except StopAsyncIteration:
                            break
                        events.append(event)
                        seen += event.type == op["type"]
        except APIError as e:
            error = e
        try:
            async for event in reader:
                events.append(event)
        except APIError as e:
            error = error or e
        if connect_error is not None and error is connect_error:
            error = None
        transcript = stream.core.transcript
    finally:
        await stream.aclose()
        await sessions.aclose()
        await server.stop()

    assert server.failures == []
    actual = [_event_dict(e) for e in events]
    wanted_events = expect.get("events", [])
    assert [e["type"] for e in actual] == [e["type"] for e in wanted_events], actual
    for n, (got, want) in enumerate(zip(actual, wanted_events, strict=True)):
        for key, value in want.items():
            if key == "tokens":
                value = [_drop_none(t) for t in value]
            assert got[key] == value, f"event {n + 1}: {key} is {got[key]!r}, expected {value!r}"
    if "transcript" in expect:
        assert transcript == expect["transcript"]
    if "connect_error" in expect:
        assert connect_error is not None
        assert_stt_error(connect_error, expect["connect_error"])
    else:
        assert connect_error is None, repr(connect_error)
    if "error" in expect:
        assert error is not None
        assert_stt_error(error, expect["error"])
    elif "connect_error" not in expect:
        assert error is None, repr(error)
    if "connections" in expect:
        assert server.ws_connections == expect["connections"]
    assert_sleeps(sleeps, expect.get("sleeps", []))
