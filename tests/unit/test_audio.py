from __future__ import annotations

import struct

import pytest

from relay.realtime.audio import (
    MULAW_8K,
    MULAW_SILENCE,
    PCM16_8K,
    AudioEncoding,
    AudioFormat,
    FrameAssembler,
    mulaw_decode,
    mulaw_encode,
    pcm16_rms,
)


def test_frame_sizes() -> None:
    assert MULAW_8K.bytes_for_ms(20) == 160
    assert PCM16_8K.bytes_for_ms(20) == 320
    assert MULAW_8K.duration_ms(800) == 100.0
    odd_rate = AudioFormat(AudioEncoding.PCM16LE, 11025)
    with pytest.raises(ValueError, match="whole number of samples"):
        odd_rate.bytes_for_ms(1)


def test_mulaw_decode_encode_is_identity_on_codewords() -> None:
    every = bytes(range(256))
    reencoded = mulaw_encode(mulaw_decode(every))
    # 0x7F and 0xFF both decode to zero; the encoder canonicalises to 0xFF.
    for original, back in zip(every, reencoded, strict=True):
        if original == 0x7F:
            assert back == MULAW_SILENCE
        else:
            assert back == original


def test_mulaw_known_values() -> None:
    assert mulaw_decode(bytes([MULAW_SILENCE])) == struct.pack("<h", 0)
    loudest_positive, loudest_negative = struct.unpack("<2h", mulaw_decode(bytes([0x80, 0x00])))
    assert loudest_positive == 32124
    assert loudest_negative == -32124


def test_mulaw_encode_quantisation_error_is_bounded() -> None:
    samples = list(range(-32768, 32768, 37))
    pcm = struct.pack(f"<{len(samples)}h", *samples)
    decoded = struct.unpack(f"<{len(samples)}h", mulaw_decode(mulaw_encode(pcm)))
    for s, d in zip(samples, decoded, strict=True):
        # G.711 segment step is at most 1024 at the top segment; error is half a step.
        assert abs(s - d) <= max(512, abs(s) // 16 + 8)


def test_rms() -> None:
    assert pcm16_rms(b"") == 0.0
    assert pcm16_rms(struct.pack("<4h", 1000, -1000, 1000, -1000)) == pytest.approx(1000.0)


def test_frame_assembler_rechunks_and_flushes_with_padding() -> None:
    asm = FrameAssembler(MULAW_8K)
    assert asm.push(b"\x01" * 100) == []
    frames = asm.push(b"\x02" * 300)
    assert [len(f.data) for f in frames] == [160, 160]
    assert asm.pending_bytes == 80
    tail = asm.flush()
    assert tail is not None
    assert len(tail.data) == 160
    assert tail.data.endswith(bytes([MULAW_SILENCE]) * 80)
    assert asm.flush() is None
