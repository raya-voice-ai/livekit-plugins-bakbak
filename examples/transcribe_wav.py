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

"""Transcribe a WAV file with Bakbak's k1, without a LiveKit room.

    export BAKBAK_API_KEY=...
    python examples/transcribe_wav.py call.wav            # real time, as a call would send it
    python examples/transcribe_wav.py --recognize call.wav  # one whole-file request

The file must be 16-bit PCM WAV, any rate (it is resampled to 16 kHz). In real
time it is sent in 20 ms frames at the pace it was spoken, and the transcript is
printed as it arrives. Without a file, Bakbak first speaks a Hindi sentence.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import time
import wave

import aiohttp
from livekit.agents import stt as agents_stt

from livekit import rtc
from livekit.plugins import bakbak

FRAME_MS = 20  # what LiveKit's room audio delivers at a time
SAMPLE = "नमस्ते, मेरा पैकेज आज शाम तक पहुँच जाएगा। क्या आप delivery का समय बदल सकते हैं?"


def read_wav(path: str) -> rtc.AudioFrame:
    with wave.open(path, "rb") as w:
        if w.getsampwidth() != 2:
            raise SystemExit("the WAV file must be 16-bit PCM")
        data = w.readframes(w.getnframes())
        return rtc.AudioFrame(data, w.getframerate(), w.getnchannels(), w.getnframes())


async def speak(session: aiohttp.ClientSession) -> rtc.AudioFrame:
    tts = bakbak.TTS(language=os.environ.get("BAKBAK_LANGUAGE", "hi"), http_session=session)
    async with tts.synthesize(SAMPLE) as stream:
        frames = [ev.frame async for ev in stream]
    await tts.aclose()
    return rtc.combine_audio_frames(frames)


def frames_of(audio: rtc.AudioFrame) -> list[rtc.AudioFrame]:
    step = audio.sample_rate * FRAME_MS // 1000
    data = audio.data
    channels = audio.num_channels
    return [
        rtc.AudioFrame(
            data[i * channels : (i + step) * channels].tobytes(),
            audio.sample_rate,
            channels,
            min(step, audio.samples_per_channel - i),
        )
        for i in range(0, audio.samples_per_channel, step)
    ]


async def main(args: argparse.Namespace) -> None:
    # Inside an agent, LiveKit provides the HTTP session; a script brings its own.
    async with aiohttp.ClientSession() as session:
        audio = read_wav(args.file) if args.file else await speak(session)
        stt = bakbak.STT(language_hints=["hi", "en"], http_session=session)
        started = time.perf_counter()
        if args.recognize:
            event = await stt.recognize([audio])
            elapsed = time.perf_counter() - started
            print(event.alternatives[0].text)
            print(f"({audio.duration:.1f} s of audio in {elapsed:.2f} s)")
            return

        stream = stt.stream()

        async def microphone() -> None:
            for frame in frames_of(audio):
                stream.push_frame(frame)
                await asyncio.sleep(FRAME_MS / 1000)
            stream.end_input()

        feeder = asyncio.create_task(microphone())
        first: float | None = None
        async for ev in stream:
            text = ev.alternatives[0].text if ev.alternatives else ""
            if ev.type == agents_stt.SpeechEventType.INTERIM_TRANSCRIPT:
                first = first or time.perf_counter() - started
                print(f"\r… {text}", end="", flush=True)
            elif ev.type == agents_stt.SpeechEventType.FINAL_TRANSCRIPT and text:
                print(f"\r✓ {text}")
        await feeder
        await stt.aclose()
        if first is not None:
            print(f"(first words {first:.2f} s after the audio began)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Transcribe a WAV file with Bakbak k1.")
    parser.add_argument("file", nargs="?", help="a 16-bit PCM WAV file")
    parser.add_argument("--recognize", action="store_true", help="one whole-file request")
    asyncio.run(main(parser.parse_args()))
