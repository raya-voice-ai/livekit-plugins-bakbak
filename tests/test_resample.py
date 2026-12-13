"""The low-latency resampler the speech-to-text stream uses for 8, 24, 32 and 48 kHz."""

from __future__ import annotations

import numpy as np
import pytest

from livekit import rtc
from livekit.plugins.bakbak._resample import RATIOS, LowLatencyResampler


def tone(rate: int, hz: float, seconds: float = 1.0, amplitude: float = 8000.0) -> np.ndarray:
    t = np.arange(int(rate * seconds)) / rate
    return (amplitude * np.sin(2 * np.pi * hz * t)).astype(np.int16)


def run(rate: int, x: np.ndarray, chunks: list[int] | None = None) -> np.ndarray:
    r = LowLatencyResampler(rate)
    out = b""
    at = 0
    for size in chunks or [len(x)]:
        out += r.push(x[at : at + size].tobytes())
        at += size
    out += r.push(x[at:].tobytes()) + r.flush()
    return np.frombuffer(out, dtype=np.int16).astype(np.float64)


@pytest.mark.parametrize("rate", sorted(RATIOS))
def test_a_tone_comes_out_at_16k_on_time(rate: int) -> None:
    y = run(rate, tone(rate, 1000))
    assert len(y) == 16000
    ideal = 8000 * np.sin(2 * np.pi * 1000 * np.arange(len(y)) / 16000)
    # No delay and no loss of level: within a sample's rounding, away from the edges.
    assert np.max(np.abs(y[100:-100] - ideal[100:-100])) < 2


@pytest.mark.parametrize("rate", sorted(RATIOS))
def test_chunking_does_not_change_the_output(rate: int) -> None:
    x = tone(rate, 440, 0.5)
    rng = np.random.default_rng(rate)
    chunks = [int(c) for c in rng.integers(1, rate // 40, size=40)]
    assert np.array_equal(run(rate, x), run(rate, x, chunks))


@pytest.mark.parametrize("rate", [24000, 32000, 48000])
@pytest.mark.parametrize("hz", [8400, 9000, 11000])
def test_nothing_above_8k_folds_back(rate: int, hz: int) -> None:
    y = run(rate, tone(rate, hz))
    rms = np.sqrt(np.mean(y[200:-200] ** 2))
    assert 20 * np.log10(max(rms, 1e-9) / (8000 / np.sqrt(2))) < -70


@pytest.mark.parametrize("rate", sorted(RATIOS))
def test_only_about_4_ms_is_held_back(rate: int) -> None:
    r = LowLatencyResampler(rate)
    frame = tone(rate, 1000, 0.02).tobytes()  # one 20 ms room frame
    out = sum(len(r.push(frame)) for _ in range(10)) // 2
    assert 3200 - out <= 4.2 * 16  # samples at 16 kHz
    assert r.delay_ms < 4.2


def test_flush_ends_a_segment_and_keeps_the_timeline() -> None:
    r = LowLatencyResampler(48000)
    a = r.push(tone(48000, 1000, 0.1).tobytes()) + r.flush()
    b = r.push(tone(48000, 1000, 0.05).tobytes()) + r.flush()
    assert (len(a) // 2, len(b) // 2) == (1600, 800)
    assert r.flush() == b""


def test_lower_latency_than_livekits_resampler() -> None:
    x = tone(48000, 1000, 0.2)
    lk = rtc.AudioResampler(48000, 16000, quality=rtc.AudioResamplerQuality.HIGH)
    ours = LowLatencyResampler(48000)
    lk_out = ours_out = 0
    for i in range(0, len(x), 960):
        chunk = x[i : i + 960]
        frame = rtc.AudioFrame(chunk.tobytes(), 48000, 1, len(chunk))
        lk_out += sum(f.samples_per_channel for f in lk.push(frame))
        ours_out += len(ours.push(chunk.tobytes())) // 2
    assert ours_out - lk_out > 400  # LiveKit's holds back about 36 ms more
