"""Static conformance with ``relay.realtime.protocols``.

The assignments below are checked by mypy (strict, run over ``tests``): an adapter that
drifts from a protocol fails type checking, not just this test.
"""

from __future__ import annotations

from relay.realtime.audio import MULAW_8K
from relay.realtime.protocols import (
    RecognitionStream,
    SpeechRecognizer,
    SpeechSynthesizer,
    SynthesisConnection,
    SynthesisStream,
)
from relay.realtime.speech import (
    AssemblyAIRecognizer,
    CartesiaSynthesizer,
    DeepgramRecognizer,
    ElevenLabsSynthesizer,
)
from relay.realtime.speech.assemblyai import AssemblyAIStream
from relay.realtime.speech.cartesia import CartesiaConnection, CartesiaStream
from relay.realtime.speech.deepgram import DeepgramStream
from relay.realtime.speech.elevenlabs import ElevenLabsConnection, ElevenLabsStream


def _recognition_streams(a: DeepgramStream, b: AssemblyAIStream) -> list[RecognitionStream]:
    return [a, b]


def _synthesis_streams(a: ElevenLabsStream, b: CartesiaStream) -> list[SynthesisStream]:
    return [a, b]


def _synthesis_connections(
    a: ElevenLabsConnection, b: CartesiaConnection
) -> list[SynthesisConnection]:
    return [a, b]


def test_adapters_satisfy_the_provider_protocols() -> None:
    recognizers: list[SpeechRecognizer] = [
        DeepgramRecognizer(api_key="k"),
        AssemblyAIRecognizer(api_key="k"),
    ]
    synthesizers: list[SpeechSynthesizer] = [
        ElevenLabsSynthesizer(api_key="k", voice_id="v"),
        CartesiaSynthesizer(api_key="k", voice_id="v"),
    ]
    assert [r.name for r in recognizers] == ["deepgram", "assemblyai"]
    assert [s.name for s in synthesizers] == ["elevenlabs", "cartesia"]
    # open()/connect() build context managers lazily: no I/O until entered.
    for recognizer in recognizers:
        recognizer.open(MULAW_8K)
    for synthesizer in synthesizers:
        synthesizer.connect(MULAW_8K)
