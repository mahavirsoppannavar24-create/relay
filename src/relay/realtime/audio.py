"""Audio formats, frames and the G.711 mu-law codec.

Both supported carriers deliver and accept 8 kHz mono mu-law (Twilio Media Streams always;
Telnyx with ``stream_bidirectional_codec=PCMU``), and every speech adapter is configured to
consume and produce exactly that format, so the hot path never transcodes. The codec below
exists for tests, level metering and any adapter that cannot produce mu-law natively.
``audioop`` is not used: it is deprecated and removed in Python 3.13.
"""

from __future__ import annotations

import sys
from array import array
from dataclasses import dataclass
from enum import StrEnum

FRAME_MS = 20
"""Outbound pacing unit. Carriers packetise at 20 ms; we pace sends at the same cadence."""


class AudioEncoding(StrEnum):
    MULAW = "mulaw"
    PCM16LE = "pcm16le"


@dataclass(frozen=True, slots=True)
class AudioFormat:
    encoding: AudioEncoding
    sample_rate: int
    channels: int = 1

    def __post_init__(self) -> None:
        if self.sample_rate <= 0 or self.channels <= 0:
            raise ValueError("sample_rate and channels must be positive")

    @property
    def bytes_per_sample(self) -> int:
        return 1 if self.encoding is AudioEncoding.MULAW else 2

    @property
    def bytes_per_second(self) -> int:
        return self.sample_rate * self.channels * self.bytes_per_sample

    def bytes_for_ms(self, ms: int) -> int:
        total = self.bytes_per_second * ms
        if total % 1000:
            raise ValueError(f"{ms} ms is not a whole number of samples at {self.sample_rate} Hz")
        return total // 1000

    def duration_ms(self, nbytes: int) -> float:
        return nbytes * 1000.0 / self.bytes_per_second

    @property
    def silence_byte(self) -> int:
        return MULAW_SILENCE if self.encoding is AudioEncoding.MULAW else 0


MULAW_SILENCE = 0xFF
MULAW_8K = AudioFormat(AudioEncoding.MULAW, 8000)
PCM16_8K = AudioFormat(AudioEncoding.PCM16LE, 8000)


@dataclass(frozen=True, slots=True)
class AudioFrame:
    data: bytes
    format: AudioFormat

    @property
    def duration_ms(self) -> float:
        return self.format.duration_ms(len(self.data))


class FrameAssembler:
    """Re-chunks an arbitrary byte stream into fixed-duration frames.

    TTS providers return chunks of arbitrary size; the outbound pacer needs exact 20 ms
    frames so that audio position (and therefore playback-mark position) is a whole number
    of frames.
    """

    def __init__(self, fmt: AudioFormat, frame_ms: int = FRAME_MS) -> None:
        self._fmt = fmt
        self._frame_bytes = fmt.bytes_for_ms(frame_ms)
        self._buf = bytearray()

    @property
    def pending_bytes(self) -> int:
        return len(self._buf)

    def push(self, data: bytes) -> list[AudioFrame]:
        self._buf.extend(data)
        frames: list[AudioFrame] = []
        while len(self._buf) >= self._frame_bytes:
            frames.append(AudioFrame(bytes(self._buf[: self._frame_bytes]), self._fmt))
            del self._buf[: self._frame_bytes]
        return frames

    def flush(self, *, pad: bool = True) -> AudioFrame | None:
        """Emit the remainder as a final frame, padded with silence when ``pad``."""
        if not self._buf:
            return None
        data = bytes(self._buf)
        self._buf.clear()
        if pad:
            data += bytes([self._fmt.silence_byte]) * (self._frame_bytes - len(data))
        return AudioFrame(data, self._fmt)

    def reset(self) -> None:
        self._buf.clear()


# --- G.711 mu-law ---------------------------------------------------------------------

_BIAS = 0x84
_CLIP = 32635


def _decode_sample(u: int) -> int:
    u = ~u & 0xFF
    t = ((u & 0x0F) << 3) + _BIAS
    t <<= (u & 0x70) >> 4
    return (_BIAS - t) if (u & 0x80) else (t - _BIAS)


def _encode_sample(sample: int) -> int:
    sign = 0x80 if sample < 0 else 0
    magnitude = min(-sample if sign else sample, _CLIP) + _BIAS
    exponent = max(0, ((magnitude >> 7) & 0xFF).bit_length() - 1)
    mantissa = (magnitude >> (exponent + 3)) & 0x0F
    return ~(sign | (exponent << 4) | mantissa) & 0xFF


_DECODE_TABLE: tuple[int, ...] = tuple(_decode_sample(u) for u in range(256))
_ENCODE_TABLE: bytes = bytes(_encode_sample(i - 65536 if i >= 32768 else i) for i in range(65536))
_SWAP = sys.byteorder != "little"


def mulaw_decode(data: bytes) -> bytes:
    """mu-law bytes -> 16-bit little-endian PCM."""
    pcm = array("h", (_DECODE_TABLE[b] for b in data))
    if _SWAP:
        pcm.byteswap()
    return pcm.tobytes()


def mulaw_encode(pcm16le: bytes) -> bytes:
    """16-bit little-endian PCM -> mu-law bytes."""
    if len(pcm16le) % 2:
        raise ValueError("PCM16 input must have an even number of bytes")
    pcm = array("h")
    pcm.frombytes(pcm16le)
    if _SWAP:
        pcm.byteswap()
    return bytes(_ENCODE_TABLE[s & 0xFFFF] for s in pcm)


def pcm16_rms(pcm16le: bytes) -> float:
    """Root-mean-square amplitude in [0, 32768]; 0.0 for empty input."""
    if not pcm16le:
        return 0.0
    pcm = array("h")
    pcm.frombytes(pcm16le)
    if _SWAP:
        pcm.byteswap()
    return float((sum(s * s for s in pcm) / len(pcm)) ** 0.5)
