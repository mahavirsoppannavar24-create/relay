"""SendGrid Inbound Parse path token strength (process configuration)."""

from __future__ import annotations

import pytest
from pydantic import SecretStr, ValidationError

from relay.config.settings import SendGridSettings


@pytest.mark.parametrize(
    "token",
    ["short", "a" * 31, "has space" + "a" * 32, "slash/" + "a" * 32, "dot." + "a" * 32],
)
def test_weak_or_non_url_safe_inbound_tokens_are_refused(token: str) -> None:
    with pytest.raises(ValidationError, match="at least 32 URL-safe"):
        SendGridSettings(inbound_token=SecretStr(token))


def test_strong_inbound_token_is_accepted_and_empty_means_unset() -> None:
    token = "Ab0_-" + "x" * 27
    assert SendGridSettings(inbound_token=SecretStr(token)).inbound_token is not None
    assert SendGridSettings(inbound_token=SecretStr("")).inbound_token is None
    assert SendGridSettings().inbound_token is None


def test_settings_errors_do_not_echo_the_rejected_value(monkeypatch: pytest.MonkeyPatch) -> None:
    from relay.config.settings import Settings

    monkeypatch.setenv("RELAY_SENDGRID__INBOUND_TOKEN", "weak-secret-value")
    with pytest.raises(ValidationError) as info:
        Settings()
    assert "weak-secret-value" not in str(info.value)
