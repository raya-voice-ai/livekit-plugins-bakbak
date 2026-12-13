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

"""Bakbak speech-to-text (k1) for LiveKit Agents."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import time
import unicodedata
import weakref
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

import aiohttp
import numpy as np
from livekit.agents import (
    DEFAULT_API_CONNECT_OPTIONS,
    APIConnectOptions,
    APIError,
    stt,
    utils,
)
from livekit.agents.language import LanguageCode
from livekit.agents.types import NOT_GIVEN, NotGivenOr
from livekit.agents.utils import AudioBuffer, is_given
from livekit.agents.voice.io import TimedString

from livekit import rtc

from . import _stt_http
from ._resample import OUT_RATE, RATIOS, LowLatencyResampler
from ._stt_core import EndOfTurn, Finalized, Finished, ModelEvent, Token, Transcript
from ._stt_ws import STT_STREAM_PATH, HandshakeSessions, STTSession
from .log import logger
from .models import (
    DEFAULT_BASE_URL,
    DEFAULT_STT_MODEL,
    DEFAULT_STT_SAMPLE_RATE,
    STT_SAMPLE_RATES,
    STTLanguages,
    STTModels,
    STTStyles,
    normalize_stt_language,
)
from .tts import _CLIENT, _USER_AGENT, _env

__all__ = ["STT", "SpeechStream"]

DEFAULT_HEARTBEAT_INTERVAL = 5.0
_USAGE_EVERY = 5.0  # seconds between RECOGNITION_USAGE events, at most (§9)


@dataclass
class _STTOptions:
    api_key: str = field(repr=False)  # never in a repr or a log (BEHAVIOR.md §8)
    base_url: str
    model: str
    language: str | None
    language_hints: list[str] | None
    language_hints_strict: bool | None
    enable_endpoint_detection: bool
    max_endpoint_delay_ms: int | None
    style: str | None
    k1: dict[str, Any]
    sample_rate: int
    heartbeat_interval: float | None
    extra_body: dict[str, Any] = field(default_factory=dict)

    def start_message(self, language: str | None) -> dict[str, Any]:
        """The stream's start message (§12.3). `extra_body` adds fields; it cannot
        replace these, and an ``api_key`` is never sent."""
        start: dict[str, Any] = {
            **self.extra_body,
            "model": self.model,
            "audio_format": "pcm_s16le",
            "sample_rate": self.sample_rate,
            "num_channels": 1,
        }
        hints = self.language_hints or ([language] if language else None)
        if hints:
            start["language_hints"] = list(hints)
        if self.language_hints_strict is not None:
            start["language_hints_strict"] = self.language_hints_strict
        start["enable_endpoint_detection"] = self.enable_endpoint_detection
        if self.max_endpoint_delay_ms is not None:
            start["max_endpoint_delay_ms"] = self.max_endpoint_delay_ms
        k1 = dict(self.k1)
        if self.style is not None:
            k1["style"] = self.style
        if k1:
            start["k1"] = k1
        start.pop("api_key", None)
        return start

    def form_fields(self, language: str | None) -> list[tuple[str, object]]:
        """The ``/transcribe`` fields after the file, in the order of §12.2."""
        fields: list[tuple[str, object]] = [("model", self.model)]
        if language:
            fields.append(("language", language))
        if self.style is not None:
            fields.append(("style", self.style))
        fixed = {"file", "model", "language", "style", "api_key"}
        fields.extend((k, v) for k, v in self.extra_body.items() if k not in fixed)
        return fields


def _capabilities() -> stt.STTCapabilities:
    wanted: dict[str, Any] = {
        "streaming": True,
        "interim_results": True,
        "aligned_transcript": "word",
        # flush() sends a finalize, so LiveKit can end a turn without waiting for
        # k1's own endpoint (fields added in later livekit-agents releases are
        # set only where they exist).
        "manual_flush": True,
    }
    known = {f.name for f in dataclasses.fields(stt.STTCapabilities)}
    return stt.STTCapabilities(**{k: v for k, v in wanted.items() if k in known})


class STT(stt.STT):  # pyright: ignore[reportMissingTypeArgument]  # no events of its own
    def __init__(
        self,
        *,
        api_key: str | None = None,
        model: STTModels | str = DEFAULT_STT_MODEL,
        language: NotGivenOr[STTLanguages | str] = NOT_GIVEN,
        language_hints: NotGivenOr[Sequence[STTLanguages | str]] = NOT_GIVEN,
        language_hints_strict: NotGivenOr[bool] = NOT_GIVEN,
        enable_endpoint_detection: bool = True,
        max_endpoint_delay_ms: NotGivenOr[int] = NOT_GIVEN,
        style: NotGivenOr[STTStyles | str] = NOT_GIVEN,
        k1_options: Mapping[str, Any] | None = None,
        sample_rate: int = DEFAULT_STT_SAMPLE_RATE,
        heartbeat_interval: float | None = DEFAULT_HEARTBEAT_INTERVAL,
        base_url: str | None = None,
        http_session: aiohttp.ClientSession | None = None,
        extra_body: Mapping[str, Any] | None = None,
    ) -> None:
        """Bakbak speech-to-text with k1: real-time transcription of Indian languages and
        English, with interim results and end-of-turn detection.

        Args:
            api_key: Your Bakbak API key. Defaults to the ``BAKBAK_API_KEY`` environment
                variable.
            model: ``"k1"`` (default).
            language: The language spoken, e.g. ``"hi"``, if known. k1 detects the language
                by itself; a language makes it surer. BCP-47 tags and names are accepted:
                ``"hi-IN"`` and ``"hindi"`` become ``"hi"``. In a stream it is the language
                hint unless ``language_hints`` is given.
            language_hints: Languages the speech may be in, e.g. ``["hi", "en"]``.
            language_hints_strict: Transcribe only the hinted languages.
            enable_endpoint_detection: Let k1 find the end of each turn (default on), so
                ``turn_detection="stt"`` works and final transcripts arrive at each turn's end.
            max_endpoint_delay_ms: The longest k1 waits before ending a turn, 500 to 3000.
            style: How the transcript is written: ``"formatted"`` (the server's default),
                ``"mixed"``, ``"native"`` or ``"auto"``.
            k1_options: Other k1 options for the stream's ``k1`` object.
            sample_rate: The rate audio is sent at, 8000 to 48000 Hz (default 16000). Input
                frames at another rate are resampled; stereo input is mixed down to mono.
            heartbeat_interval: Seconds of quiet after which the stream pings the server
                (default 5). A ping unanswered for twice as long drops the connection and
                reconnects. ``None`` turns it off.
            base_url: The API's base URL. Defaults to ``BAKBAK_BASE_URL``, then the
                production API.
            http_session: An aiohttp session to use instead of LiveKit's shared one.
            extra_body: Extra start-message (and ``/transcribe``) fields for API features
                this plugin does not model yet. They cannot replace the fields above.
        """
        super().__init__(capabilities=_capabilities())
        resolved_key = api_key or _env("BAKBAK_API_KEY")
        if not resolved_key:
            raise ValueError(
                "A Bakbak API key is required: pass api_key=... or set the BAKBAK_API_KEY "
                "environment variable"
            )
        if any(ch.isspace() or unicodedata.category(ch)[0] == "C" for ch in resolved_key):
            # Said without echoing the key (BEHAVIOR.md §8).
            raise ValueError(
                "The Bakbak API key contains whitespace or control characters: check "
                "api_key or the BAKBAK_API_KEY environment variable"
            )
        if isinstance(sample_rate, bool) or sample_rate not in STT_SAMPLE_RATES:
            raise ValueError(f"sample_rate must be from 8000 to 48000 Hz, got {sample_rate}")
        if heartbeat_interval is not None and heartbeat_interval < 0:
            raise ValueError("heartbeat_interval must be positive, or None to turn it off")

        resolved_url = (base_url or _env("BAKBAK_BASE_URL") or DEFAULT_BASE_URL).rstrip("/")
        self._opts = _STTOptions(
            api_key=resolved_key,
            base_url=resolved_url,
            model=model,
            language=normalize_stt_language(language) if is_given(language) else None,
            language_hints=(
                [normalize_stt_language(h) for h in language_hints]
                if is_given(language_hints)
                else None
            ),
            language_hints_strict=(
                language_hints_strict if is_given(language_hints_strict) else None
            ),
            enable_endpoint_detection=enable_endpoint_detection,
            max_endpoint_delay_ms=(
                max_endpoint_delay_ms if is_given(max_endpoint_delay_ms) else None
            ),
            style=style if is_given(style) else None,
            k1=dict(k1_options or {}),
            sample_rate=sample_rate,
            heartbeat_interval=heartbeat_interval or None,
            extra_body=dict(extra_body or {}),
        )
        self._session = http_session
        self._handshakes = HandshakeSessions(self._ensure_session)
        self._headers = {
            "X-API-Key": resolved_key,
            "User-Agent": _USER_AGENT,
            "X-Bakbak-Client": _CLIENT,
        }
        self._streams = weakref.WeakSet[SpeechStream]()

    @property
    def model(self) -> str:
        return self._opts.model

    @property
    def provider(self) -> str:
        return "Bakbak"

    def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None:
            self._session = utils.http_context.http_session()
        return self._session

    def update_options(
        self,
        *,
        language: NotGivenOr[STTLanguages | str] = NOT_GIVEN,
        language_hints: NotGivenOr[Sequence[STTLanguages | str]] = NOT_GIVEN,
        style: NotGivenOr[STTStyles | str] = NOT_GIVEN,
    ) -> None:
        """Change the language settings. They apply from the next ``recognize()``/``stream()``."""
        if is_given(language):
            self._opts.language = normalize_stt_language(language)
        if is_given(language_hints):
            self._opts.language_hints = [normalize_stt_language(h) for h in language_hints]
        if is_given(style):
            self._opts.style = style

    async def _recognize_impl(
        self,
        buffer: AudioBuffer,
        *,
        language: NotGivenOr[str] = NOT_GIVEN,
        conn_options: APIConnectOptions,
    ) -> stt.SpeechEvent:
        opts = self._opts
        lang = normalize_stt_language(language) if is_given(language) else opts.language
        wav = _wav(rtc.combine_audio_frames(buffer), opts.sample_rate)
        body, content_type = _stt_http.encode_form(wav, "audio.wav", opts.form_fields(lang))
        result = await _stt_http.transcribe(
            self._ensure_session(),
            f"{opts.base_url}{_stt_http.TRANSCRIBE_PATH}",
            headers=self._headers,
            body=body,
            content_type=content_type,
            timeout=conn_options.timeout,
        )
        starts = [s.get("start_ms") for s in result.segments]
        ends = [s.get("end_ms") for s in result.segments]
        start_ms = next((v for v in starts if isinstance(v, (int, float))), 0)
        end_ms = result.duration_ms
        if end_ms is None:
            end_ms = next((v for v in reversed(ends) if isinstance(v, (int, float))), 0)
        return stt.SpeechEvent(
            type=stt.SpeechEventType.FINAL_TRANSCRIPT,
            request_id=result.request_id or "",
            alternatives=[
                stt.SpeechData(
                    language=LanguageCode(result.language or lang or ""),
                    text=result.transcript,
                    start_time=start_ms / 1000,
                    end_time=end_ms / 1000,
                )
            ],
        )

    def stream(
        self,
        *,
        language: NotGivenOr[STTLanguages | str] = NOT_GIVEN,
        conn_options: APIConnectOptions = DEFAULT_API_CONNECT_OPTIONS,
    ) -> SpeechStream:
        opts = replace(self._opts)
        if is_given(language):
            opts.language = normalize_stt_language(language)
        stream = SpeechStream(stt=self, opts=opts, conn_options=conn_options)
        self._streams.add(stream)
        return stream

    async def aclose(self) -> None:
        for stream in list(self._streams):
            await stream.aclose()
        self._streams.clear()
        await self._handshakes.aclose()


class SpeechStream(stt.RecognizeStream):
    """``stream()``: real-time recognition over one WebSocket that reconnects by itself.

    If the connection drops, the stream opens a new one and sends again the audio
    from the last final word on (BEHAVIOR.md §12.4), so the words being spoken are
    not lost and times stay on one timeline. Only a failure for good reaches
    LiveKit, as an error it does not retry.
    """

    def __init__(self, *, stt: STT, opts: _STTOptions, conn_options: APIConnectOptions) -> None:
        # Not LiveKit's resampling: it reads every frame as mono, so stereo audio at
        # another rate would be garbled. _Converter mixes down first, then resamples.
        super().__init__(stt=stt, conn_options=conn_options)
        self._stt_ref = stt
        self._opts = opts
        self._session: STTSession | None = None
        self._speaking = False
        self._pending: list[Token] = []  # final tokens since the last FINAL_TRANSCRIPT
        self._last_interim = ""
        self._reported_bytes = 0
        self._reported_at = time.monotonic()

    async def _run(self) -> None:
        opts = self._opts
        session = STTSession(
            url=_wss(opts.base_url, STT_STREAM_PATH),
            headers=self._stt_ref._headers,
            start=opts.start_message(opts.language),
            sessions=self._stt_ref._handshakes,
            max_retries=self._conn_options.max_retry,
            connect_timeout=self._conn_options.timeout,
            heartbeat_interval=opts.heartbeat_interval,
        )
        self._session = session
        forward = asyncio.create_task(self._forward(session))
        failed = False
        try:
            await session.connect()
            self._report_connection_acquired(session.connect_seconds or 0.0, False)
            async for event in session.events():
                self._on_event(event)
                self._report_usage(final=False)
        except APIError as e:
            # The stream has already reconnected and retried (§12.4): LiveKit's base
            # class must not start again on top of that.
            failed = True
            e.retryable = False
            raise
        finally:
            forward.cancel()
            await asyncio.gather(forward, return_exceptions=True)
            if failed or session.core.finished:
                self._report_usage(final=True)
            await session.aclose()

    async def _forward(self, session: STTSession) -> None:
        """Hand the input to the stream as it comes: audio, flushes, the end."""
        convert = _Converter(self._opts.sample_rate)
        try:
            async for data in self._input_ch:
                if isinstance(data, rtc.AudioFrame):
                    if pcm := convert.push(data):
                        session.send(pcm)
                    self._report_usage(final=False)
                    continue
                if pcm := convert.flush():
                    session.send(pcm)
                if not self._input_ch.closed:
                    session.finalize()
                # A flush that end_input() sent before closing the input: the end
                # finalizes everything, a separate finalize would only add a reply.
            session.end()
        except (APIError, RuntimeError):
            return  # the stream failed or closed: its reader reports why

    # Events (BEHAVIOR.md §9)

    def _on_event(self, event: Transcript | EndOfTurn | Finalized | Finished | ModelEvent) -> None:
        if isinstance(event, Transcript):
            self._on_transcript(event)
        elif isinstance(event, EndOfTurn):
            self._final_transcript(always=False)
            self._end_of_speech()
        elif isinstance(event, Finalized):
            # Sent even with no text: LiveKit waits for a final transcript after a
            # flush, and an empty one tells it at once that nothing more is coming.
            self._final_transcript(always=True)
        elif isinstance(event, Finished):
            self._final_transcript(always=False)
            self._end_of_speech()
        else:
            logger.debug("k1 event %s", event.kind)

    def _on_transcript(self, event: Transcript) -> None:
        if not event.tokens:
            # It only moved the final point, or cleared partial words shown before.
            text = _text(self._pending)
            if self._speaking and text != self._last_interim:
                self._emit(stt.SpeechEventType.INTERIM_TRANSCRIPT, self._pending)
                self._last_interim = text
            return
        self._pending.extend(t for t in event.tokens if t.is_final)
        tokens = [*self._pending, *(t for t in event.tokens if not t.is_final)]
        text = _text(tokens)
        if not text:
            return
        if not self._speaking:
            self._speaking = True
            self._send(self._marker(stt.SpeechEventType.START_OF_SPEECH))
        self._emit(stt.SpeechEventType.INTERIM_TRANSCRIPT, tokens)
        self._last_interim = text

    def _final_transcript(self, *, always: bool) -> None:
        if always or _text(self._pending):
            self._emit(stt.SpeechEventType.FINAL_TRANSCRIPT, self._pending)
        self._pending = []
        self._last_interim = ""

    def _end_of_speech(self) -> None:
        if self._speaking:
            self._speaking = False
            self._send(self._marker(stt.SpeechEventType.END_OF_SPEECH))

    def _marker(self, kind: stt.SpeechEventType) -> stt.SpeechEvent:
        return stt.SpeechEvent(type=kind, request_id=self._request_id())

    def _emit(self, kind: stt.SpeechEventType, tokens: Sequence[Token]) -> None:
        self._send(
            stt.SpeechEvent(
                type=kind,
                request_id=self._request_id(),
                alternatives=[self._speech_data(tokens)],
            )
        )

    def _speech_data(self, tokens: Sequence[Token]) -> stt.SpeechData:
        offset = self.start_time_offset
        timed = [t for t in tokens if t.start_ms is not None and t.end_ms is not None]
        languages = Counter(t.language for t in tokens if t.language)
        confidences = [t.confidence for t in tokens if t.confidence is not None]
        return stt.SpeechData(
            language=LanguageCode(
                languages.most_common(1)[0][0] if languages else self._opts.language or ""
            ),
            text=_text(tokens),
            start_time=(timed[0].start_ms or 0) / 1000 + offset if timed else 0.0,
            end_time=(timed[-1].end_ms or 0) / 1000 + offset if timed else 0.0,
            confidence=sum(confidences) / len(confidences) if confidences else 0.0,
            words=_words(tokens, offset) or None,
        )

    def _request_id(self) -> str:
        session = self._session
        return (session.request_id if session is not None else None) or ""

    def _report_usage(self, *, final: bool) -> None:
        """RECOGNITION_USAGE: the seconds of audio sent, at most every 5 s and at the end."""
        session = self._session
        if session is None:
            return
        core = session.core
        written = core.audio_written
        now = time.monotonic()
        due = final or now - self._reported_at >= _USAGE_EVERY
        if written <= self._reported_bytes or not due:
            return
        seconds = (written - self._reported_bytes) / core.bytes_per_second
        self._reported_bytes = written
        self._reported_at = now
        self._send(
            stt.SpeechEvent(
                type=stt.SpeechEventType.RECOGNITION_USAGE,
                request_id=self._request_id(),
                recognition_usage=stt.RecognitionUsage(audio_duration=seconds),
            )
        )

    def _send(self, event: stt.SpeechEvent) -> None:
        with contextlib.suppress(utils.aio.ChanClosed):
            self._event_ch.send_nowait(event)


def _text(tokens: Sequence[Token]) -> str:
    return "".join(t.text for t in tokens).strip()


def _words(tokens: Sequence[Token], offset: float) -> list[TimedString]:
    """Tokens as words: a token that starts with a space starts a new word."""
    words: list[tuple[str, int | None, int | None, list[float]]] = []
    for t in tokens:
        if not words or t.text[:1].isspace():
            words.append((t.text.strip(), t.start_ms, t.end_ms, []))
        else:
            text, start, _end, conf = words[-1]
            words[-1] = (text + t.text, start if start is not None else t.start_ms, t.end_ms, conf)
        if t.confidence is not None:
            words[-1][3].append(t.confidence)
    return [
        TimedString(
            text=text,
            start_time=start / 1000 + offset if start is not None else NOT_GIVEN,
            end_time=end / 1000 + offset if end is not None else NOT_GIVEN,
            confidence=sum(conf) / len(conf) if conf else NOT_GIVEN,
            start_time_offset=offset,
        )
        for text, start, end, conf in words
        if text
    ]


class _Converter:
    """Audio as the stream sends it: 16-bit mono at `rate`. Mixes down only when the
    input has more than one channel, and resamples only when its rate differs: from
    8, 24, 32 or 48 kHz to 16 kHz with the low-latency resampler (about 4 ms held
    back), otherwise with LiveKit's."""

    def __init__(self, rate: int) -> None:
        self._rate = rate
        self._fast: LowLatencyResampler | None = None
        self._resampler: rtc.AudioResampler | None = None

    def push(self, frame: rtc.AudioFrame) -> bytes:
        pcm = _mono_pcm(frame)
        if frame.sample_rate == self._rate:
            return pcm
        if self._rate == OUT_RATE and frame.sample_rate in RATIOS:
            if self._fast is None:
                self._fast = LowLatencyResampler(frame.sample_rate)
            return self._fast.push(pcm)
        if self._resampler is None:
            self._resampler = rtc.AudioResampler(
                frame.sample_rate,
                self._rate,
                num_channels=1,
                quality=rtc.AudioResamplerQuality.HIGH,  # as LiveKit's own resampling
            )
        mono = rtc.AudioFrame(pcm, frame.sample_rate, 1, frame.samples_per_channel)
        return b"".join(bytes(f.data.cast("B")) for f in self._resampler.push(mono))

    def flush(self) -> bytes:
        """The samples a resampler still holds, at a flush or the end."""
        if self._fast is not None:
            return self._fast.flush()
        if self._resampler is None:
            return b""
        return b"".join(bytes(f.data.cast("B")) for f in self._resampler.flush())


def _mono_pcm(frame: rtc.AudioFrame) -> bytes:
    """A frame's 16-bit samples, mixed down to mono."""
    if frame.num_channels == 1:
        return bytes(frame.data.cast("B"))
    samples = np.frombuffer(frame.data, dtype=np.int16).reshape(-1, frame.num_channels)
    return samples.mean(axis=1).round().astype(np.int16).tobytes()


def _wav(frame: rtc.AudioFrame, sample_rate: int) -> bytes:
    """The buffered audio as a 16-bit mono WAV file at `sample_rate` (§9: ``recognize()``)."""
    if frame.sample_rate != sample_rate and frame.samples_per_channel:
        resampler = rtc.AudioResampler(
            frame.sample_rate,
            sample_rate,
            num_channels=frame.num_channels,
            quality=rtc.AudioResamplerQuality.HIGH,
        )
        frames = [*resampler.push(frame), *resampler.flush()]
        if frames:
            frame = rtc.combine_audio_frames(frames)
    pcm = _mono_pcm(frame)
    mono = rtc.AudioFrame(pcm, frame.sample_rate, 1, len(pcm) // 2)
    return mono.to_wav_bytes()


def _wss(base_url: str, path: str) -> str:
    if base_url.startswith("https://"):
        return "wss://" + base_url[len("https://") :] + path
    if base_url.startswith("http://"):
        return "ws://" + base_url[len("http://") :] + path
    return base_url + path
