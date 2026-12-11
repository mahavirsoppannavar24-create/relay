"""Provider selection and the no-fallback rule."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import SecretStr

from relay.config.settings import (
    AssemblyAISettings,
    CartesiaSettings,
    DeepgramSettings,
    ElevenLabsSettings,
    Settings,
    VoiceSettings,
)
from relay.domain.errors import CapabilityUnavailable
from relay.realtime.speech import (
    AssemblyAIRecognizer,
    CartesiaSynthesizer,
    DeepgramRecognizer,
    ElevenLabsSynthesizer,
    build_recognizer,
    build_synthesizer,
)


def settings(**sections: Any) -> Settings:
    # model_construct applies field defaults without reading RELAY_* from the environment.
    return Settings.model_construct(**sections)


def test_selected_recognizer_is_built() -> None:
    s = settings(deepgram=DeepgramSettings(api_key=SecretStr("k")))
    assert isinstance(build_recognizer(s), DeepgramRecognizer)
    s = settings(
        voice=VoiceSettings(recognizer="assemblyai"),
        assemblyai=AssemblyAISettings(api_key=SecretStr("k")),
    )
    assert isinstance(build_recognizer(s), AssemblyAIRecognizer)


def test_selected_synthesizer_is_built() -> None:
    s = settings(elevenlabs=ElevenLabsSettings(api_key=SecretStr("k"), voice_id="v"))
    assert isinstance(build_synthesizer(s), ElevenLabsSynthesizer)
    s = settings(
        voice=VoiceSettings(synthesizer="cartesia"),
        cartesia=CartesiaSettings(api_key=SecretStr("k"), voice_id="v"),
    )
    assert isinstance(build_synthesizer(s), CartesiaSynthesizer)


def test_missing_recognizer_key_names_the_variable_and_never_falls_back() -> None:
    # AssemblyAI is fully configured, but Deepgram is the selected provider.
    s = settings(
        deepgram=DeepgramSettings(api_key=None),
        assemblyai=AssemblyAISettings(api_key=SecretStr("k")),
    )
    with pytest.raises(CapabilityUnavailable) as info:
        build_recognizer(s)
    assert info.value.capability == "speech.recognition"
    assert "RELAY_DEEPGRAM__API_KEY" in info.value.reason
    assert "RELAY_VOICE__RECOGNIZER=deepgram" in info.value.reason


def test_missing_synthesizer_settings_are_all_named() -> None:
    s = settings(
        voice=VoiceSettings(synthesizer="cartesia"),
        cartesia=CartesiaSettings(api_key=SecretStr(""), voice_id=None),
        elevenlabs=ElevenLabsSettings(api_key=SecretStr("k"), voice_id="v"),
    )
    with pytest.raises(CapabilityUnavailable) as info:
        build_synthesizer(s)
    assert "RELAY_CARTESIA__API_KEY" in info.value.reason
    assert "RELAY_CARTESIA__VOICE_ID" in info.value.reason


def test_voice_id_alone_is_not_enough() -> None:
    s = settings(elevenlabs=ElevenLabsSettings(api_key=None, voice_id="v"))
    with pytest.raises(CapabilityUnavailable, match="RELAY_ELEVENLABS__API_KEY"):
        build_synthesizer(s)


def test_adapters_do_not_expose_credentials_in_repr() -> None:
    s = settings(
        deepgram=DeepgramSettings(api_key=SecretStr("dg-secret")),
        elevenlabs=ElevenLabsSettings(api_key=SecretStr("el-secret"), voice_id="v"),
    )
    assert "dg-secret" not in repr(build_recognizer(s))
    assert "el-secret" not in repr(build_synthesizer(s))


def test_provider_tuning_comes_from_settings() -> None:
    dg = build_recognizer(
        settings(
            deepgram=DeepgramSettings(
                api_key=SecretStr("k"), endpointing_ms=450, utterance_end_ms=2000
            )
        )
    )
    assert isinstance(dg, DeepgramRecognizer)
    assert (dg._options.endpointing_ms, dg._options.utterance_end_ms) == (450, 2000)
    aai = build_recognizer(
        settings(
            voice=VoiceSettings(recognizer="assemblyai"),
            assemblyai=AssemblyAISettings(api_key=SecretStr("k"), max_turn_silence_ms=1200),
        )
    )
    assert isinstance(aai, AssemblyAIRecognizer)
    assert aai._options.max_turn_silence_ms == 1200
    assert aai._speech_model == AssemblyAISettings().speech_model
    el = build_synthesizer(
        settings(
            elevenlabs=ElevenLabsSettings(
                api_key=SecretStr("k"), voice_id="v", output_source="pcm_8000"
            )
        )
    )
    assert isinstance(el, ElevenLabsSynthesizer)
    assert el._options.mulaw_source == "pcm_8000"
