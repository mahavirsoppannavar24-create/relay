from __future__ import annotations

import pytest

from relay.config.capabilities import evaluate_capabilities
from relay.config.settings import Settings
from relay.domain.errors import CapabilityUnavailable


def _clear_env(monkeypatch: pytest.MonkeyPatch) -> None:
    import os

    for name in list(os.environ):
        if name.startswith("RELAY_"):
            monkeypatch.delenv(name)


def test_unconfigured_process_reports_every_capability_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_env(monkeypatch)
    caps = evaluate_capabilities(Settings())
    assert not any(c.available for c in caps.values())
    assert "RELAY_DEEPGRAM__API_KEY" in caps["speech.recognition"].missing
    with pytest.raises(CapabilityUnavailable):
        caps["voice"].require()
    # Alternatives name the variables each would need, not only the sub-capability.
    assert caps["paging"].missing == (
        "one of: paging.webhook (RELAY_PAGING__WEBHOOK_URL, RELAY_PAGING__WEBHOOK_SECRET)",
        "one of: paging.pagerduty (RELAY_PAGING__PAGERDUTY_ROUTING_KEY)",
    )


def test_nested_environment_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_env(monkeypatch)
    monkeypatch.setenv("RELAY_TWILIO__ACCOUNT_SID", "AC00000000000000000000000000000000")
    monkeypatch.setenv("RELAY_TWILIO__AUTH_TOKEN", "test-token")
    monkeypatch.setenv("RELAY_TWILIO__FROM_NUMBER", "+15555550100")
    monkeypatch.setenv("RELAY_HTTP__PUBLIC_BASE_URL", "https://relay.example.com/")
    settings = Settings()
    assert settings.http.public_base_url == "https://relay.example.com"
    assert settings.twilio.auth_token is not None
    assert "test-token" not in repr(settings)
    caps = evaluate_capabilities(settings)
    assert caps["messaging.sms"].available
    assert caps["voice.carrier.twilio"].available
    assert caps["voice.carrier"].available
    assert not caps["voice"].available  # speech and dialogue providers still missing


def test_public_base_url_must_be_https(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_env(monkeypatch)
    monkeypatch.setenv("RELAY_HTTP__PUBLIC_BASE_URL", "http://relay.example.com")
    with pytest.raises(ValueError, match="https"):
        Settings()


def test_example_environment_file_loads_and_empty_values_mean_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exporting .env.example as is must start: every empty assignment is "not set"."""
    from pathlib import Path

    _clear_env(monkeypatch)
    example = Path(__file__).resolve().parents[2] / ".env.example"
    for line in example.read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            name, _, value = line.partition("=")
            monkeypatch.setenv(name, value)
    settings = Settings()
    assert settings.http.public_base_url is None
    assert settings.twilio.auth_token is None
    assert settings.temporal.api_key is None
    assert settings.sendgrid.inbound_token is None
    caps = evaluate_capabilities(settings)
    assert caps["database"].available
    assert "RELAY_TWILIO__AUTH_TOKEN" in caps["messaging.sms"].missing
