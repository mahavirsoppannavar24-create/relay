"""Construct the configured speech providers.

Selection follows ``RELAY_VOICE__RECOGNIZER`` / ``RELAY_VOICE__SYNTHESIZER``. A selected
provider without credentials raises ``CapabilityUnavailable`` naming the missing
variables; another provider is never substituted, because a silent switch would change
latency, cost and voice without anyone deciding it.
"""

from __future__ import annotations

from pydantic import SecretStr

from relay.config.settings import Settings
from relay.domain.errors import CapabilityUnavailable
from relay.realtime.protocols import SpeechRecognizer, SpeechSynthesizer
from relay.realtime.speech._ws import WsOptions
from relay.realtime.speech.assemblyai import AssemblyAIOptions, AssemblyAIRecognizer
from relay.realtime.speech.cartesia import CartesiaSynthesizer
from relay.realtime.speech.deepgram import DeepgramOptions, DeepgramRecognizer
from relay.realtime.speech.elevenlabs import ElevenLabsOptions, ElevenLabsSynthesizer

RECOGNITION = "speech.recognition"
SYNTHESIS = "speech.synthesis"


def _require(capability: str, selector: str, values: dict[str, str | SecretStr | None]) -> None:
    missing = [
        env
        for env, value in values.items()
        if value is None
        or (isinstance(value, SecretStr) and not value.get_secret_value())
        or (isinstance(value, str) and not value)
    ]
    if missing:
        raise CapabilityUnavailable(capability, f"{selector}; missing {', '.join(missing)}")


def _secret(value: SecretStr | None) -> str:
    assert value is not None
    return value.get_secret_value()


def build_recognizer(
    settings: Settings, *, ws_options: WsOptions | None = None
) -> SpeechRecognizer:
    choice = settings.voice.recognizer
    selector = f"RELAY_VOICE__RECOGNIZER={choice}"
    if choice == "deepgram":
        dg = settings.deepgram
        _require(RECOGNITION, selector, {"RELAY_DEEPGRAM__API_KEY": dg.api_key})
        return DeepgramRecognizer(
            api_key=_secret(dg.api_key),
            model=dg.model,
            language=dg.language,
            base_url=dg.base_url,
            options=DeepgramOptions(
                endpointing_ms=dg.endpointing_ms, utterance_end_ms=dg.utterance_end_ms
            ),
            ws_options=ws_options,
        )
    aai = settings.assemblyai
    _require(RECOGNITION, selector, {"RELAY_ASSEMBLYAI__API_KEY": aai.api_key})
    return AssemblyAIRecognizer(
        api_key=_secret(aai.api_key),
        speech_model=aai.speech_model,
        base_url=aai.base_url,
        options=AssemblyAIOptions(
            min_turn_silence_ms=aai.min_turn_silence_ms,
            max_turn_silence_ms=aai.max_turn_silence_ms,
        ),
        ws_options=ws_options,
    )


def build_synthesizer(
    settings: Settings, *, ws_options: WsOptions | None = None
) -> SpeechSynthesizer:
    choice = settings.voice.synthesizer
    selector = f"RELAY_VOICE__SYNTHESIZER={choice}"
    if choice == "elevenlabs":
        el = settings.elevenlabs
        _require(
            SYNTHESIS,
            selector,
            {"RELAY_ELEVENLABS__API_KEY": el.api_key, "RELAY_ELEVENLABS__VOICE_ID": el.voice_id},
        )
        assert el.voice_id is not None
        return ElevenLabsSynthesizer(
            api_key=_secret(el.api_key),
            voice_id=el.voice_id,
            model_id=el.model_id,
            base_url=el.base_url,
            options=ElevenLabsOptions(mulaw_source=el.output_source),
            ws_options=ws_options,
        )
    ca = settings.cartesia
    _require(
        SYNTHESIS,
        selector,
        {"RELAY_CARTESIA__API_KEY": ca.api_key, "RELAY_CARTESIA__VOICE_ID": ca.voice_id},
    )
    assert ca.voice_id is not None
    return CartesiaSynthesizer(
        api_key=_secret(ca.api_key),
        voice_id=ca.voice_id,
        model_id=ca.model_id,
        api_version=ca.api_version,
        base_url=ca.base_url,
        ws_options=ws_options,
    )
