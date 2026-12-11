"""Process configuration from the environment (``RELAY_*``; nested fields use ``__``).

Secrets are ``SecretStr`` and arrive only through the environment (in deployment, Key Vault
references resolved by the platform into environment variables). Provider sections are
optional: an unconfigured provider makes the capabilities that need it report
``unavailable`` with the missing variable names -- see ``relay.config.capabilities``. Nothing
falls back to a simulated provider.
"""

from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_HTTP_PORT = 18100


class HttpSettings(BaseModel):
    host: str = "0.0.0.0"  # noqa: S104 - container default; bind address is configuration
    port: int = DEFAULT_HTTP_PORT
    public_base_url: str | None = None
    """Externally reachable https origin (e.g. ``https://relay.example.com``). Required for
    webhook signature verification (signatures cover the public URL) and for the media
    stream URLs handed to carriers."""
    drain_timeout_s: float = 600.0
    """On shutdown, how long active calls may continue before being ended."""

    @field_validator("public_base_url")
    @classmethod
    def _https_origin(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.rstrip("/")
        if not value.startswith("https://"):
            raise ValueError("public_base_url must be an https:// origin")
        return value


class DatabaseSettings(BaseModel):
    url: SecretStr | None = None
    min_pool: int = 1
    max_pool: int = 10
    statement_timeout_ms: int = 5000


class TemporalSettings(BaseModel):
    address: str | None = None
    namespace: str = "default"
    task_queue: str = "relay-maintenance"
    api_key: SecretStr | None = None
    tls: bool = False


class TwilioSettings(BaseModel):
    account_sid: str | None = None
    auth_token: SecretStr | None = None
    messaging_service_sid: str | None = None
    from_number: str | None = None
    shared_signing_keys: dict[str, SecretStr] = Field(default_factory=dict)
    api_base_url: str = "https://api.twilio.com"


class TelnyxSettings(BaseModel):
    api_key: SecretStr | None = None
    public_key: str | None = None
    """Base64 Ed25519 public key used to verify webhooks and media-stream connections."""
    api_base_url: str = "https://api.telnyx.com"
    speak_voice: str = "AWS.Polly.Joanna-Neural"
    """Call Control ``speak`` voice used for spoken call rejections."""


class DeepgramSettings(BaseModel):
    api_key: SecretStr | None = None
    model: str = "nova-3"
    language: str = "en-US"
    base_url: str = "wss://api.deepgram.com"
    endpointing_ms: int = Field(default=300, ge=10)
    """Silence after speech before Deepgram marks a segment final (``endpointing``)."""
    utterance_end_ms: int = Field(default=1000, ge=1000, le=5000)
    """Word-gap after which Deepgram sends ``UtteranceEnd`` (provider range 1000-5000)."""


class AssemblyAISettings(BaseModel):
    api_key: SecretStr | None = None
    speech_model: str = "assemblyai-stt-3-7-realtime-agent"
    """Universal Streaming v3 requires ``speech_model`` on every connection."""
    base_url: str = "wss://streaming.assemblyai.com"
    min_turn_silence_ms: int | None = Field(default=None, gt=0)
    """``None`` leaves the provider's turn-detection default in place."""
    max_turn_silence_ms: int | None = Field(default=None, gt=0)


class ElevenLabsSettings(BaseModel):
    api_key: SecretStr | None = None
    voice_id: str | None = None
    model_id: str = "eleven_flash_v2_5"
    base_url: str = "wss://api.elevenlabs.io"
    output_source: Literal["ulaw_8000", "pcm_8000"] = "ulaw_8000"
    """How 8 kHz mu-law is obtained: requested natively, or as ``pcm_8000`` encoded locally
    (for accounts or endpoints that do not offer ``ulaw_8000`` on multi-stream input)."""


class CartesiaSettings(BaseModel):
    api_key: SecretStr | None = None
    voice_id: str | None = None
    model_id: str = "sonic-3"
    api_version: str = "2026-08-14"
    base_url: str = "wss://api.cartesia.ai"


class AnthropicSettings(BaseModel):
    api_key: SecretStr | None = None
    voice_model: str = "claude-haiku-5-5"
    text_model: str = "claude-sonnet-5-5"
    classify_model: str = "claude-haiku-5-5"
    summarize_model: str = "claude-haiku-5-5"
    timeout_s: float = 30.0
    """Overall bound on one model request, retries included."""
    first_event_timeout_s: float = 10.0
    """Bound on each attempt's wait for the stream's first event (``message_start``)."""


class BuildiumSettings(BaseModel):
    client_id: str | None = None
    client_secret: SecretStr | None = None
    base_url: str = "https://api.buildium.com"
    """``https://apisandbox.buildium.com`` for the Buildium sandbox."""


_INBOUND_TOKEN = re.compile(r"[A-Za-z0-9_-]{32,}")


class SendGridSettings(BaseModel):
    api_key: SecretStr | None = None
    from_email: str | None = None
    api_base_url: str = "https://api.sendgrid.com"
    """``https://api.eu.sendgrid.com`` for EU-regional subusers."""
    inbound_token: SecretStr | None = None
    """Secret path segment for the Inbound Parse webhook URL: at least 32 URL-safe
    characters (``A-Z a-z 0-9 - _``), e.g. ``python -c 'import secrets;
    print(secrets.token_urlsafe(32))'``. It is the only credential on an unsigned Parse
    webhook, so a short or guessable value is refused at startup."""
    inbound_public_key: str | None = None
    """Verification key (PEM, or base64 DER) of the Inbound Parse security policy. When set,
    every inbound request must carry a valid, fresh signature over its body; the path token
    alone is a static secret that ends up in proxy logs. A public key, not a secret."""

    @field_validator("inbound_token")
    @classmethod
    def _strong_inbound_token(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None or not value.get_secret_value():
            return None
        if _INBOUND_TOKEN.fullmatch(value.get_secret_value()) is None:
            raise ValueError(
                "RELAY_SENDGRID__INBOUND_TOKEN must be at least 32 URL-safe characters "
                "(A-Z, a-z, 0-9, '-', '_')"
            )
        return value


class PagingSettings(BaseModel):
    webhook_url: str | None = None
    webhook_secret: SecretStr | None = None
    pagerduty_routing_key: SecretStr | None = None


class OidcSettings(BaseModel):
    issuer: str | None = None
    audience: str | None = None
    roles_claim: str = "roles"
    """Dotted path to the roles array in the access token (e.g. ``realm_access.roles``)."""
    subject_name_claim: str = "name"
    console_client_id: str | None = None
    """Public (PKCE) client id the operator console uses to sign in at ``issuer``."""
    portfolios_claim: str = "relay_portfolios"
    """Dotted path to the array of portfolio slugs an operator may see (``*`` for all)."""
    require_portfolio_scope: bool = True
    """Refuse tokens without ``portfolios_claim``. Set false only where a single operator
    organisation sees every portfolio; ``/v1/capabilities`` reports which mode is in force."""
    algorithms: list[str] = Field(default_factory=lambda: ["RS256", "ES256"])
    jwks_cache_s: int = 600


class VoiceSettings(BaseModel):
    recognizer: Literal["deepgram", "assemblyai"] = "deepgram"
    synthesizer: Literal["elevenlabs", "cartesia"] = "elevenlabs"
    max_concurrent_calls: int = 50
    admit_timeout_s: float = 3.0
    """Bound on call admission inside the carrier's webhook; a slower admission becomes a
    spoken rejection instead of dead air."""


class ObservabilitySettings(BaseModel):
    otlp_endpoint: str | None = None
    service_name: str = "relay"
    log_level: str = "INFO"
    log_json: bool = True


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="RELAY_",
        env_nested_delimiter="__",
        # An exported but empty variable (``RELAY_TWILIO__AUTH_TOKEN=``, as in
        # .env.example) means "not set": the default applies and capabilities that need it
        # report it missing, instead of an empty credential being treated as configured.
        env_ignore_empty=True,
        # Validation errors must not echo values: several fields are credentials.
        hide_input_in_errors=True,
        extra="ignore",
        case_sensitive=False,
    )

    environment: str = "development"
    http: HttpSettings = Field(default_factory=HttpSettings)
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    temporal: TemporalSettings = Field(default_factory=TemporalSettings)
    twilio: TwilioSettings = Field(default_factory=TwilioSettings)
    telnyx: TelnyxSettings = Field(default_factory=TelnyxSettings)
    deepgram: DeepgramSettings = Field(default_factory=DeepgramSettings)
    assemblyai: AssemblyAISettings = Field(default_factory=AssemblyAISettings)
    elevenlabs: ElevenLabsSettings = Field(default_factory=ElevenLabsSettings)
    cartesia: CartesiaSettings = Field(default_factory=CartesiaSettings)
    anthropic: AnthropicSettings = Field(default_factory=AnthropicSettings)
    buildium: BuildiumSettings = Field(default_factory=BuildiumSettings)
    sendgrid: SendGridSettings = Field(default_factory=SendGridSettings)
    paging: PagingSettings = Field(default_factory=PagingSettings)
    oidc: OidcSettings = Field(default_factory=OidcSettings)
    voice: VoiceSettings = Field(default_factory=VoiceSettings)
    observability: ObservabilitySettings = Field(default_factory=ObservabilitySettings)


def load_settings() -> Settings:
    return Settings()
