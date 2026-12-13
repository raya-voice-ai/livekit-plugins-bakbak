"""A low-latency streaming resampler to 16 kHz for the rates LiveKit delivers.

LiveKit's own resampler (soxr, quality HIGH) holds back about 36 ms of audio and
releases it in bursts of two frames, so every transcript of a 24 or 48 kHz room
would arrive that much later. This one is the polyphase FIR the k1 server uses for
the same ratios: a linear-phase, Kaiser-windowed sinc at the up-sampled rate,
delay-compensated (output sample ``n`` is the signal at time ``n / 16000``), that
releases every output sample as soon as the input it needs has arrived. Its only
latency is the filter's half length, about 4 ms, with a stopband of about 100 dB
from the output's Nyquist frequency on, so nothing folds back.
"""

from __future__ import annotations

import math

import numpy as np

OUT_RATE = 16000
# input rate -> (up, down), with rate * up / down == 16000
RATIOS: dict[int, tuple[int, int]] = {
    8000: (2, 1),
    24000: (2, 3),
    32000: (1, 2),
    48000: (1, 3),
}


def _kaiser_beta(atten: float) -> float:
    if atten > 50:
        return 0.1102 * (atten - 8.7)
    if atten >= 21:
        return 0.5842 * (atten - 21) ** 0.4 + 0.07886 * (atten - 21)
    return 0.0


def design(up: int, down: int, rate_in: int, atten: float = 100.0) -> tuple[np.ndarray, int]:
    """The low-pass at ``rate_in * up``, and its centre (the delay, in up-sampled samples)."""
    fu = rate_in * up
    nyquist = min(rate_in, fu / down) / 2.0
    if down == 1:
        # Up-sampling: half-band, -6 dB at the input's Nyquist frequency.
        transition = 0.2 * nyquist
        cutoff = nyquist
    else:
        # Down-sampling: nothing may fold back, so the stopband starts at the
        # output's Nyquist frequency (7.2 to 8.0 kHz).
        transition = 0.1 * nyquist
        cutoff = nyquist - transition / 2
    dw = 2 * math.pi * transition / fu
    taps = math.ceil((atten - 8.0) / (2.285 * dw))
    half = (taps + 3) // 4 * 2  # even: a x2 half-band keeps its input samples
    t = np.arange(-half, half + 1, dtype=np.float64)
    fc = cutoff / fu
    h = 2 * fc * np.sinc(2 * fc * t) * np.kaiser(2 * half + 1, _kaiser_beta(atten))
    h *= up / h.sum()  # unity gain in the passband after zero-stuffing
    return h, half


class LowLatencyResampler:
    """16-bit PCM at ``rate_in`` (a key of ``RATIOS``) to 16 kHz, as it arrives.

    ``push`` returns every output sample that can be computed so far; ``flush``
    returns the rest, so that a segment of ``n`` input samples gives exactly
    ``ceil(n * 16000 / rate_in)`` output samples and times stay on one timeline.
    """

    def __init__(self, rate_in: int) -> None:
        self.up, self.down = RATIOS[rate_in]
        self.h, self.centre = design(self.up, self.down, rate_in)
        # Sub-filter of phase p: taps p, p + up, ...; reversed, to dot with oldest..newest.
        self._phases = [self.h[p :: self.up][::-1].copy() for p in range(self.up)]
        self._longest = max(len(s) for s in self._phases)
        self.delay_ms = 1000.0 * self.centre / (rate_in * self.up)
        self._reset()

    def _reset(self) -> None:
        self._hist = np.zeros(self._longest, dtype=np.float64)  # zeros before the start
        self._base = -self._longest  # input index of _hist[0]
        self._n_in = 0
        self._n_out = 0

    def push(self, pcm: bytes) -> bytes:
        x = np.frombuffer(pcm, dtype=np.int16)
        if len(x):
            self._hist = np.concatenate([self._hist, x.astype(np.float64)])
            self._n_in += len(x)
        # Output n is at up-sampled time n * down + centre and needs the input up to
        # (n * down + centre) // up.
        last = (self.up * self._n_in - 1 - self.centre) // self.down
        return self._run(last)

    def flush(self) -> bytes:
        """The held-back end of the segment; the next push starts a new one."""
        total = -(-self._n_in * self.up // self.down)
        needed = -(-((total - 1) * self.down + self.centre + 1) // self.up)
        pad = max(0, needed - self._n_in)
        if pad:
            self._hist = np.concatenate([self._hist, np.zeros(pad, dtype=np.float64)])
        out = self._run(total - 1)
        self._reset()
        return out

    def _run(self, last: int) -> bytes:
        first = self._n_out
        if last < first:
            return b""
        n = np.arange(first, last + 1)
        t = n * self.down + self.centre
        newest = t // self.up
        phase = t - newest * self.up
        y = np.empty(len(n), dtype=np.float64)
        for p, taps in enumerate(self._phases):
            sel = np.nonzero(phase == p)[0] if self.up > 1 else slice(None)
            starts = newest[sel] - len(taps) + 1 - self._base
            windows = np.lib.stride_tricks.sliding_window_view(self._hist, len(taps))
            y[sel] = windows[starts] @ taps
        self._n_out = last + 1
        # Keep only the input the next output can still need.
        keep_from = (self._n_out * self.down + self.centre) // self.up - self._longest
        drop = keep_from - self._base
        if drop > 0:
            self._hist = self._hist[drop:]
            self._base += drop
        return np.clip(np.rint(y), -32768, 32767).astype(np.int16).tobytes()
