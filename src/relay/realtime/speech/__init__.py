"""Streaming speech providers: recognizers (Deepgram, AssemblyAI) and synthesizers
(ElevenLabs, Cartesia) behind the ``relay.realtime.protocols`` seams.

All adapters exchange 8 kHz mono mu-law with the engine (16-bit PCM is also accepted),
own every task they start for at most the lifetime of their async context manager, and
report failures as typed ``ProviderError``s. ``build_recognizer`` / ``build_synthesizer``
select the configured provider and fail with ``CapabilityUnavailable`` when it is not
configured.
"""

from relay.realtime.speech._ws import WsOptions
from relay.realtime.speech.assemblyai import AssemblyAIOptions, AssemblyAIRecognizer
from relay.realtime.speech.cartesia import CartesiaOptions, CartesiaSynthesizer
from relay.realtime.speech.deepgram import DeepgramOptions, DeepgramRecognizer
from relay.realtime.speech.elevenlabs import ElevenLabsOptions, ElevenLabsSynthesizer
from relay.realtime.speech.factory import build_recognizer, build_synthesizer

__all__ = [
    "AssemblyAIOptions",
    "AssemblyAIRecognizer",
    "CartesiaOptions",
    "CartesiaSynthesizer",
    "DeepgramOptions",
    "DeepgramRecognizer",
    "ElevenLabsOptions",
    "ElevenLabsSynthesizer",
    "WsOptions",
    "build_recognizer",
    "build_synthesizer",
]
