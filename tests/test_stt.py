"""The plugin's speech-to-text through LiveKit's STT interface, against mock servers:
the event mapping of BEHAVIOR.md §9, reconnects with replay (§12.4), the
heartbeat (§12.5), usage, and ``recognize()`` over ``/transcribe``."""

from __future__ import annotations

import asyncio
import io
import json
import wave
from collections.abc import AsyncIterator
from typing import Any

import aiohttp
import numpy as np
import pytest
from aiohttp import BodyPartReader, web
from livekit.agents import APIConnectOptions, APIStatusError
from livekit.agents import stt as agents_stt

from livekit import rtc
from livekit.plugins import bakbak
from livekit.plugins.bakbak import stt as stt_module
from livekit.plugins.bakbak._stt_core import StreamCore

from .stt_server import HandlerSTTServer

E = agents_stt.SpeechEventType
FAST = APIConnectOptions(max_retry=2, retry_interval=0.0, timeout=2)
FINISHED = {"tokens": [], "final_audio_proc_ms": 0, "total_audio_proc_ms": 0, "finished": True}


def tok(text: str, start: int, end: int, *, final: bool = True, lang: str = "hi") -> dict[str, Any]:
    return {
        "text": text,
        "start_ms": start,
        "end_ms": end,
        "confidence": 0.9,
        "is_final": final,
        "language": lang,
    }


def frame(ms: int = 100, rate: int = 16000, channels: int = 1, value: int = 0) -> rtc.AudioFrame:
    samples = rate * ms // 1000
    data = np.full(samples * channels, value, dtype=np.int16).tobytes()
    return rtc.AudioFrame(data, rate, channels, samples)


def _no_wait(retry: int) -> float:
    return 0.0


def make_stt(server: HandlerSTTServer, session: aiohttp.ClientSession, **kwargs: Any) -> bakbak.STT:
    kwargs.setdefault("heartbeat_interval", None)
    return bakbak.STT(api_key="test-key", base_url=server.base_url, http_session=session, **kwargs)


async def collect(stream: agents_stt.RecognizeStream) -> list[agents_stt.SpeechEvent]:
    return [ev async for ev in stream]


@pytest.fixture
async def servers() -> AsyncIterator[list[HandlerSTTServer]]:
    started: list[HandlerSTTServer] = []
    yield started
    for server in started:
        await server.stop()


async def serve(servers: list[HandlerSTTServer], **kwargs: Any) -> HandlerSTTServer:
    server = HandlerSTTServer(**kwargs)
    await server.start()
    servers.append(server)
    return server


async def until_audio(
    server: HandlerSTTServer, ws: web.WebSocketResponse, index: int, n: int
) -> None:
    """Read (and record) messages until `n` bytes of audio have arrived on this connection."""
    while len(server.audio(index)) < n:
        if await server.recv(ws, index) is None:
            return


async def until_text(
    server: HandlerSTTServer, ws: web.WebSocketResponse, index: int, wanted: str
) -> bool:
    """Read (and record) messages until the text message `wanted` arrives."""
    while True:
        msg = await server.recv(ws, index)
        if msg is None:
            return False
        if msg == wanted:
            return True


# Options


def test_start_message_has_the_defaults_and_options() -> None:
    stt = bakbak.STT(
        api_key="k",
        language="hi-IN",
        max_endpoint_delay_ms=800,
        style="native",
        k1_options={"events": True},
        sample_rate=8000,
        extra_body={"api_key": "leak", "new_field": 1},
    )
    assert stt._opts.start_message(stt._opts.language) == {
        "new_field": 1,
        "model": "k1",
        "audio_format": "pcm_s16le",
        "sample_rate": 8000,
        "num_channels": 1,
        "language_hints": ["hi"],
        "enable_endpoint_detection": True,
        "max_endpoint_delay_ms": 800,
        "k1": {"events": True, "style": "native"},
    }
    hinted = bakbak.STT(api_key="k", language="hindi", language_hints=["hi", "English"])
    assert hinted._opts.start_message("hi")["language_hints"] == ["hi", "en"]
    assert hinted._opts.form_fields("hi") == [("model", "k1"), ("language", "hi")]


def test_options_are_checked() -> None:
    with pytest.raises(ValueError, match="API key"):
        bakbak.STT()
    with pytest.raises(ValueError, match="sample_rate"):
        bakbak.STT(api_key="k", sample_rate=96000)
    with pytest.raises(ValueError, match="heartbeat"):
        bakbak.STT(api_key="k", heartbeat_interval=-1)
    caps = bakbak.STT(api_key="k").capabilities
    assert caps.streaming
    assert caps.interim_results


# recognize()


async def test_recognize_sends_one_wav_and_returns_the_transcript(
    servers: list[HandlerSTTServer], session: aiohttp.ClientSession
) -> None:
    seen: dict[str, Any] = {}

    async def transcribe(request: web.Request) -> web.StreamResponse:
        reader = await request.multipart()
        fields: list[tuple[str, str | None, str | None, bytes]] = []
        while (part := await reader.next()) is not None:
            assert isinstance(part, BodyPartReader)
            data = bytes(await part.read())
            fields.append((str(part.name), part.filename, part.headers.get("Content-Type"), data))
        seen["fields"] = fields
        seen["headers"] = dict(request.headers)
        body = {
            "transcript": "नमस्ते जी",
            "status": "success",
            "language": "hi",
            "duration_ms": 500,
            "segments": [{"start_ms": 20, "end_ms": 480, "text": "नमस्ते जी", "language": "hi"}],
        }
        return web.json_response(body, headers={"X-Request-Id": "req_1"})

    server = await serve(servers, transcribe=transcribe)
    stt = make_stt(server, session, language="hi", style="formatted")
    # 48 kHz stereo from the room: resampled to 16 kHz and mixed down to mono.
    event = await stt.recognize([frame(250, 48000, 2), frame(250, 48000, 2)], conn_options=FAST)
    assert event.type == E.FINAL_TRANSCRIPT
    assert event.request_id == "req_1"
    alt = event.alternatives[0]
    assert alt.text == "नमस्ते जी"
    assert alt.language == "hi"
    assert (alt.start_time, alt.end_time) == (0.02, 0.5)

    (name, filename, ctype, wav), *rest = seen["fields"]
    assert (name, filename, ctype) == ("file", "audio.wav", "audio/wav")
    assert [(n, bytes(d).decode()) for n, _, _, d in rest] == [
        ("model", "k1"),
        ("language", "hi"),
        ("style", "formatted"),
    ]
    with wave.open(io.BytesIO(bytes(wav))) as w:
        assert (w.getframerate(), w.getnchannels(), w.getsampwidth()) == (16000, 1, 2)
        assert abs(w.getnframes() - 8000) < 200
    assert seen["headers"]["X-API-Key"] == "test-key"
    assert seen["headers"]["X-Bakbak-Client"].startswith("livekit-plugins-bakbak/")


async def test_recognize_retries_a_503_but_not_a_402(
    servers: list[HandlerSTTServer], session: aiohttp.ClientSession
) -> None:
    answers = [
        (503, {"detail": "busy"}),
        (200, {"transcript": "ok"}),
        (402, {"error": "Insufficient credits", "message": "No credits."}),
    ]

    async def transcribe(request: web.Request) -> web.StreamResponse:
        await request.read()
        status, body = answers.pop(0)
        return web.json_response(body, status=status)

    server = await serve(servers, transcribe=transcribe)
    stt = make_stt(server, session)
    event = await stt.recognize([frame()], conn_options=FAST)
    assert event.alternatives[0].text == "ok"
    with pytest.raises(APIStatusError) as info:
        await stt.recognize([frame()], conn_options=FAST)
    assert info.value.status_code == 402
    assert info.value.retryable is False
    assert info.value.message == "No credits."
    assert server.http_attempts == 3


# stream(): events


async def test_stream_maps_turns_onto_livekit_events(
    servers: list[HandlerSTTServer], session: aiohttp.ClientSession
) -> None:
    async def handler(server: HandlerSTTServer, ws: web.WebSocketResponse, index: int) -> None:
        start = json.loads(str(await server.recv(ws, index)))
        assert start["enable_endpoint_detection"] is True
        await until_audio(server, ws, index, 3200)
        await ws.send_json({"tokens": [tok(" नमस्ते", 10, 300, final=False)]})
        await ws.send_json({"tokens": [tok(" नमस्ते", 10, 300), tok(" जी", 320, 400, final=False)]})
        await ws.send_json({"tokens": [tok(" जी", 320, 400), {"text": "<end>", "is_final": True}]})
        await ws.send_json({"tokens": [tok(" plot", 900, 1100, lang="en")]})
        assert await until_text(server, ws, index, "")
        await ws.send_json({"tokens": [{"text": "<end>", "is_final": True}]})
        await ws.send_json(FINISHED)

    server = await serve(servers, handler=handler)
    stream = make_stt(server, session).stream(conn_options=FAST)
    for _ in range(2):
        stream.push_frame(frame())
    stream.end_input()
    events = await collect(stream)
    got = [(ev.type, ev.alternatives[0].text if ev.alternatives else None) for ev in events]
    assert got == [
        (E.START_OF_SPEECH, None),
        (E.INTERIM_TRANSCRIPT, "नमस्ते"),
        (E.INTERIM_TRANSCRIPT, "नमस्ते जी"),
        (E.INTERIM_TRANSCRIPT, "नमस्ते जी"),
        (E.FINAL_TRANSCRIPT, "नमस्ते जी"),
        (E.END_OF_SPEECH, None),
        (E.START_OF_SPEECH, None),
        (E.INTERIM_TRANSCRIPT, "plot"),
        (E.FINAL_TRANSCRIPT, "plot"),
        (E.END_OF_SPEECH, None),
        (E.RECOGNITION_USAGE, None),
    ]
    assert {ev.request_id for ev in events} == {"req_ws_0"}
    final = events[4].alternatives[0]
    # Times are on the session's timeline (LiveKit's start_time_offset, ~0 here).
    assert (final.start_time, final.end_time) == pytest.approx((0.01, 0.4), abs=0.005)
    assert final.language == "hi"
    assert final.words is not None
    assert [str(w) for w in final.words] == ["नमस्ते", "जी"]
    assert events[8].alternatives[0].language == "en"
    # end_input() ends the audio; its flush is not sent as a separate finalize.
    assert '{"type":"finalize"}' not in server.texts()


async def test_flush_finalizes_and_is_answered_even_without_text(
    servers: list[HandlerSTTServer], session: aiohttp.ClientSession
) -> None:
    async def handler(server: HandlerSTTServer, ws: web.WebSocketResponse, index: int) -> None:
        await server.recv(ws, index)
        await ws.send_json({"tokens": [tok(" ठीक", 0, 200, final=False)]})
        assert await until_text(server, ws, index, '{"type":"finalize"}')
        await ws.send_json({"tokens": [tok(" ठीक", 0, 200), {"text": "<fin>", "is_final": True}]})
        assert await until_text(server, ws, index, '{"type":"finalize"}')
        await ws.send_json({"tokens": [{"text": "<fin>", "is_final": True}]})
        assert await until_text(server, ws, index, "")
        await ws.send_json(FINISHED)

    server = await serve(servers, handler=handler)
    stream = make_stt(server, session).stream(conn_options=FAST)
    stream.push_frame(frame())
    events: list[agents_stt.SpeechEvent] = []
    async for ev in stream:
        events.append(ev)
        if ev.type == E.INTERIM_TRANSCRIPT:
            stream.flush()
        elif ev.type == E.FINAL_TRANSCRIPT and ev.alternatives[0].text:
            stream.flush()  # nothing left to finalize
        elif ev.type == E.FINAL_TRANSCRIPT:
            stream.end_input()
    finals = [ev.alternatives[0].text for ev in events if ev.type == E.FINAL_TRANSCRIPT]
    assert finals == ["ठीक", ""]
    assert [ev.type for ev in events][-2:] == [E.END_OF_SPEECH, E.RECOGNITION_USAGE]


# stream(): reconnects


async def test_a_dropped_connection_resends_from_the_final_point(
    servers: list[HandlerSTTServer], session: aiohttp.ClientSession
) -> None:
    async def handler(server: HandlerSTTServer, ws: web.WebSocketResponse, index: int) -> None:
        await server.recv(ws, index)
        if index == 0:
            await until_audio(server, ws, index, 16000)
            msg = {"tokens": [tok(" नमस्ते", 50, 240)], "final_audio_proc_ms": 250}
            await ws.send_json(msg)
            await asyncio.sleep(0.05)
            request = ws._req
            assert request is not None
            assert request.transport is not None
            request.transport.abort()  # no close frame
            return
        await until_audio(server, ws, index, 1)
        await ws.send_json({"tokens": [tok(" जी", 10, 200)], "final_audio_proc_ms": 200})
        assert await until_text(server, ws, index, "")
        await ws.send_json(FINISHED)

    server = await serve(servers, handler=handler)
    stream = make_stt(server, session).stream(conn_options=FAST)
    pcm = [frame(100, value=i) for i in range(10)]  # 3200 bytes each, sample value = index
    for f in pcm[:5]:
        stream.push_frame(f)
    events: list[agents_stt.SpeechEvent] = []
    async for ev in stream:
        events.append(ev)
        if ev.type == E.INTERIM_TRANSCRIPT and ev.alternatives[0].text == "नमस्ते":
            for f in pcm[5:]:
                stream.push_frame(f)
            stream.end_input()
    finals = [ev.alternatives[0] for ev in events if ev.type == E.FINAL_TRANSCRIPT]
    assert [f.text for f in finals] == ["नमस्ते जी"]
    words = finals[0].words
    assert words is not None
    # The second connection's times are offset by the final point (250 ms).
    assert [str(w) for w in words] == ["नमस्ते", "जी"]
    times = [(w.start_time, w.end_time) for w in words]
    assert times == [pytest.approx((0.05, 0.24), abs=0.005), pytest.approx((0.26, 0.45), abs=0.005)]
    assert server.ws_connections == 2
    # The new connection got the audio from byte 8000 (250 ms) on: frame 2, half way.
    resent = server.audio(1)
    assert resent[:2] == np.int16(2).tobytes()
    assert len(resent) == 32000 - 8000


async def test_a_refused_stream_is_not_retried(
    servers: list[HandlerSTTServer], session: aiohttp.ClientSession
) -> None:
    async def handler(server: HandlerSTTServer, ws: web.WebSocketResponse, index: int) -> None:
        await server.recv(ws, index)
        await ws.send_json(
            {
                "tokens": [],
                "error_code": 400,
                "error_type": "invalid_request",
                "error_message": "max_endpoint_delay_ms must be from 500 to 3000",
            }
        )
        await ws.close()

    server = await serve(servers, handler=handler)
    stream = make_stt(server, session, max_endpoint_delay_ms=10).stream(conn_options=FAST)
    stream.push_frame(frame())
    with pytest.raises(APIStatusError) as info:
        await collect(stream)
    assert info.value.status_code == 400
    assert info.value.retryable is False
    assert isinstance(info.value.body, dict)
    assert info.value.body["error_type"] == "invalid_request"
    assert server.ws_connections == 1


async def test_the_final_error_is_not_retried_by_livekit(
    servers: list[HandlerSTTServer],
    session: aiohttp.ClientSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("livekit.plugins.bakbak._stt_core.backoff", _no_wait)

    async def handler(server: HandlerSTTServer, ws: web.WebSocketResponse, index: int) -> None:
        await server.recv(ws, index)
        await ws.send_json({"tokens": [], "error_code": 503, "error_type": "service_unavailable"})
        await ws.close()

    server = await serve(servers, handler=handler)
    options = APIConnectOptions(max_retry=1, retry_interval=0.0, timeout=2)
    stream = make_stt(server, session).stream(conn_options=options)
    stream.push_frame(frame())
    with pytest.raises(APIStatusError) as info:
        await collect(stream)
    assert info.value.status_code == 503
    assert info.value.retryable is False  # retried by the stream already
    assert server.ws_connections == 2  # 1 + max_retry, and no more from LiveKit


async def test_the_heartbeat_replaces_a_silent_connection(
    servers: list[HandlerSTTServer],
    session: aiohttp.ClientSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("livekit.plugins.bakbak._stt_core.backoff", _no_wait)

    async def handler(server: HandlerSTTServer, ws: web.WebSocketResponse, index: int) -> None:
        while (msg := await server.recv(ws, index)) is not None:
            if index == 0 or not isinstance(msg, str) or msg.startswith('{"model"'):
                continue  # the first connection never answers
            if msg == "":
                await ws.send_json(FINISHED)
            elif json.loads(msg).get("type") == "ping":
                await ws.send_json({"type": "pong", "id": json.loads(msg)["id"]})

    server = await serve(servers, handler=handler)
    stream = make_stt(server, session, heartbeat_interval=0.1).stream(conn_options=FAST)
    stream.push_frame(frame())
    for _ in range(100):
        if server.ws_connections >= 2:
            break
        await asyncio.sleep(0.02)
    await asyncio.sleep(0.4)  # pings on the second connection are answered
    stream.end_input()
    events = await collect(stream)
    assert server.ws_connections == 2
    pings = [json.loads(m) for m in server.texts(0) if m.startswith('{"type":"ping"')]
    assert pings[:1] == [{"type": "ping", "id": 1}]
    assert [ev.type for ev in events] == [E.RECOGNITION_USAGE]


# Usage


async def test_usage_reports_the_audio_sent(
    servers: list[HandlerSTTServer],
    session: aiohttp.ClientSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(stt_module, "_USAGE_EVERY", 0.05)

    async def handler(server: HandlerSTTServer, ws: web.WebSocketResponse, index: int) -> None:
        await server.recv(ws, index)
        assert await until_text(server, ws, index, "")
        await ws.send_json(FINISHED)

    server = await serve(servers, handler=handler)
    stream = make_stt(server, session).stream(conn_options=FAST)
    for _ in range(5):
        stream.push_frame(frame(100))
        await asyncio.sleep(0.06)
    stream.end_input()
    events = await collect(stream)
    usage = [ev.recognition_usage for ev in events if ev.type == E.RECOGNITION_USAGE]
    assert len(usage) >= 2
    assert sum(u.audio_duration for u in usage if u is not None) == pytest.approx(0.5)
    assert len(server.audio(0)) == 16000


def test_usage_is_counted_in_audio_written() -> None:
    core = StreamCore(
        {"model": "k1", "audio_format": "pcm_s16le", "sample_rate": 16000, "num_channels": 1},
        max_retries=2,
        heartbeat_interval=None,
    )
    conn = core.opened(object())
    core.add_audio(bytes(48000))
    core.take_outgoing(conn)
    assert core.audio_written == 48000


async def test_closing_mid_stream_closes_the_connection(
    servers: list[HandlerSTTServer], session: aiohttp.ClientSession
) -> None:
    closed = asyncio.Event()

    async def handler(server: HandlerSTTServer, ws: web.WebSocketResponse, index: int) -> None:
        await server.recv(ws, index)
        await ws.send_json({"tokens": [tok(" हाँ", 0, 100, final=False)]})
        while await server.recv(ws, index) is not None:
            pass
        closed.set()

    server = await serve(servers, handler=handler)
    stt = make_stt(server, session)
    stream = stt.stream(conn_options=FAST)
    stream.push_frame(frame(100, 48000, 2))
    async for ev in stream:
        if ev.type == E.INTERIM_TRANSCRIPT:
            break
    await stt.aclose()  # closes the stream too
    await asyncio.wait_for(closed.wait(), 2)
    # 100 ms of 48 kHz stereo, mixed down and resampled: all but the resampler's 4 ms.
    assert 3200 - 4.2 * 32 <= len(server.audio(0)) < 3200
    assert server.ws_connections == 1
