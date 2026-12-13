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

"""``POST /transcribe``: a whole file, transcribed by k1 (BEHAVIOR.md §12.2).

`transcribe` makes one attempt and raises LiveKit errors; LiveKit's
``STT.recognize`` decides whether to retry.
"""

from __future__ import annotations

import asyncio
import json
import os
import secrets
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import aiohttp
from livekit.agents import APIConnectionError, APIError, APIStatusError, APITimeoutError

from . import _errors

TRANSCRIBE_PATH = "/transcribe"

_TYPES = {".wav": "audio/wav", ".mp3": "audio/mpeg"}


@dataclass
class TranscribeResult:
    """A ``/transcribe`` response: its wire fields, request id and parsed body."""

    transcript: str
    status: str | None
    language: str | None
    duration_ms: int | None
    segments: list[dict[str, Any]]
    request_id: str | None
    body: dict[str, Any] = field(repr=False)

    def __repr__(self) -> str:  # never the text (BEHAVIOR.md §8)
        return (
            f"TranscribeResult(language={self.language!r}, duration_ms={self.duration_ms}, "
            f"segments={len(self.segments)}, request_id={self.request_id!r})"
        )


def content_type_for(filename: str) -> str:
    return _TYPES.get(os.path.splitext(filename)[1].lower(), "application/octet-stream")


def audio_name(data: bytes) -> str:
    """The filename for bytes given without one: by their first bytes (§12.2)."""
    if data[:4] == b"RIFF" and data[8:12] == b"WAVE":
        return "audio.wav"
    if data[:3] == b"ID3" or (len(data) > 1 and data[0] == 0xFF and data[1] & 0xE0 == 0xE0):
        return "audio.mp3"
    return "audio"


def _quote(value: str) -> str:
    # What browsers do with a form field's name or filename: no raw quote or line break.
    return value.replace("\r", "%0D").replace("\n", "%0A").replace('"', "%22")


def encode_form(
    data: bytes, filename: str, fields: Sequence[tuple[str, object]]
) -> tuple[bytes, str]:
    """The multipart body (the file first, then `fields` in order) and its Content-Type.

    Built once, by hand, so the field order is the one §12.2 fixes."""
    boundary = f"bakbak-{secrets.token_hex(16)}"
    parts: list[bytes] = [
        (
            f'--{boundary}\r\nContent-Disposition: form-data; name="file"; '
            f'filename="{_quote(filename)}"\r\nContent-Type: {content_type_for(filename)}\r\n\r\n'
        ).encode(),
        data,
        b"\r\n",
    ]
    for name, value in fields:
        text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
        disposition = f'form-data; name="{_quote(name)}"'
        parts.append(f"--{boundary}\r\nContent-Disposition: {disposition}\r\n\r\n".encode())
        parts.append(text.encode())
        parts.append(b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode())
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def _json_int(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return round(value)
    return None


def parse_result(status: int, raw: bytes, request_id: str | None) -> TranscribeResult:
    try:
        body: object = json.loads(raw)
    except ValueError:
        body = None
    transcript = body.get("transcript") if isinstance(body, dict) else None
    if not isinstance(body, dict) or not isinstance(transcript, str):
        raise APIStatusError(
            "The API returned a transcription the plugin cannot read.",
            status_code=status,
            request_id=request_id,
            body=body,
            retryable=False,
        )
    fields: dict[str, Any] = body
    segments = fields.get("segments")
    state = fields.get("status")
    language = fields.get("language")
    return TranscribeResult(
        transcript=transcript,
        status=state if isinstance(state, str) else None,
        language=language if isinstance(language, str) else None,
        duration_ms=_json_int(fields.get("duration_ms")),
        segments=[s for s in segments if isinstance(s, dict)] if isinstance(segments, list) else [],
        request_id=request_id,
        body=fields,
    )


async def transcribe(
    session: aiohttp.ClientSession,
    url: str,
    *,
    headers: Mapping[str, str],
    body: bytes,
    content_type: str,
    timeout: float,
) -> TranscribeResult:
    """POST one transcription request (a body from `encode_form`).

    Raises ``APIStatusError`` for a refusal or a body it cannot read,
    ``APITimeoutError`` when the server is silent for `timeout` seconds after the
    upload, and ``APIConnectionError`` when the connection fails or the response
    breaks off (both retryable: a transcription delivers no audio, §12.2).
    """
    failure: APIError
    try:
        async with session.post(
            url,
            data=body,
            headers={**headers, "Content-Type": content_type, "Accept": "application/json"},
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=timeout, sock_read=timeout),
            allow_redirects=False,  # a redirect would take X-API-Key elsewhere (§8)
        ) as resp:
            request_id = resp.headers.get("X-Request-Id")
            raw = await resp.read()
            if resp.status != 200:
                try:
                    parsed: object = json.loads(raw)
                except ValueError:
                    parsed = raw.decode("utf-8", errors="replace")
                raise _errors.status_error(
                    resp.status, parsed, request_id=request_id, reason=resp.reason
                )
            return parse_result(resp.status, raw, request_id)
    except APIError:
        raise
    except asyncio.TimeoutError as e:
        failure = _errors.detached(APITimeoutError("Timed out waiting for the transcription."), e)
    except (aiohttp.ClientError, OSError) as e:
        failure = _errors.detached(
            APIConnectionError("The transcription request failed before its response."), e
        )
    raise failure  # outside the except block, so the cause is all it carries
