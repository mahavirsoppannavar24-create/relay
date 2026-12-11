"""Typed failures of carrier media streams.

All of them are ``ProviderError``s (the carrier is the provider) so the host's generic
provider-failure handling applies; ``provider_code`` carries the carrier's own error code
where one exists (Telnyx stream error frames).
"""

from __future__ import annotations

from relay.domain.errors import ProviderError


class MediaStreamError(ProviderError):
    """The carrier's media stream violated the documented protocol or reported a failure."""

    code = "media_stream_error"

    def __init__(
        self,
        provider: str,
        message: str,
        *,
        provider_code: str | None = None,
        retryable: bool = False,
    ) -> None:
        super().__init__(provider, message, retryable=retryable, provider_code=provider_code)


class StreamHandshakeError(MediaStreamError):
    """``connected``/``start`` did not arrive, arrived malformed, or arrived out of place."""

    code = "stream_handshake_failed"


class StreamBindingInvalid(StreamHandshakeError):
    """The stream does not belong to the call Relay admitted for its URL (Twilio stream
    binding: malformed, expired, reused, or the ``start`` frame names another call or other
    parameters). Such a stream is closed with a policy violation and never acted on."""

    code = "stream_binding_invalid"


class UnsupportedMediaFormat(MediaStreamError):
    """The stream's media format is not 8 kHz mono mu-law; Relay never transcodes on the
    hot path, so such a stream is refused rather than adapted."""

    code = "unsupported_media_format"


class CarrierStreamError(MediaStreamError):
    """The carrier sent an error frame on the stream (Telnyx codes 100002-100005)."""

    code = "carrier_stream_error"
