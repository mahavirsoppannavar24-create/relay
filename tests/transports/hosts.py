"""Test-only call host, carrier REST recorder and settings for the route tests."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

import httpx
from fastapi import APIRouter, FastAPI
from pydantic import SecretStr
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from relay.config.settings import HttpSettings, Settings, TelnyxSettings, TwilioSettings
from relay.domain.errors import RelayError
from relay.realtime.contracts import CallAdmission, IncomingCall
from relay.realtime.protocols import CallInfo, MediaTransport, TransportEvent
from tests.transports.fixtures import TWILIO_ACCOUNT_SID

PUBLIC_BASE_URL = "https://relay.example.test"
TWILIO_AUTH_TOKEN = "test-twilio-auth-token"
TELNYX_API_KEY = "test-telnyx-api-key"

type OnEvent = Callable[[MediaTransport, TransportEvent], Awaitable[None]]


@dataclass
class RecordingHandler:
    """``CallHandler`` double: fixed admission decision, records every event it sees."""

    admission: CallAdmission = field(
        default_factory=lambda: CallAdmission(True, {"call_session_id": "cs-1", "portfolio": "p-1"})
    )
    admit_delay_s: float = 0.0
    on_event: OnEvent | None = None
    incoming: list[IncomingCall] = field(default_factory=list)
    calls: list[CallInfo] = field(default_factory=list)
    events: list[TransportEvent] = field(default_factory=list)
    errors: list[RelayError] = field(default_factory=list)

    async def admit(self, call: IncomingCall) -> CallAdmission:
        self.incoming.append(call)
        if self.admit_delay_s:
            await asyncio.sleep(self.admit_delay_s)
        return self.admission

    async def run_call(self, transport: MediaTransport) -> None:
        self.calls.append(transport.call)
        async for event in transport.events():
            self.events.append(event)
            if self.on_event is not None:
                try:
                    await self.on_event(transport, event)
                except RelayError as exc:
                    self.errors.append(exc)


class CarrierApi:
    """Records carrier REST requests (httpx.MockTransport) and answers them."""

    def __init__(self, respond: Callable[[httpx.Request], httpx.Response] | None = None) -> None:
        self.requests: list[httpx.Request] = []
        self._respond = respond

    def _handle(self, request: httpx.Request) -> httpx.Response:
        request.read()
        self.requests.append(request)
        if self._respond is not None:
            return self._respond(request)
        return httpx.Response(200, json={"data": {"result": "ok"}})

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self._handle))

    def json_bodies(self) -> list[dict[str, object]]:
        return [json.loads(r.content) for r in self.requests]


def settings(
    *,
    public: str | None = PUBLIC_BASE_URL,
    twilio_token: str | None = TWILIO_AUTH_TOKEN,
    telnyx_public_key: str | None = None,
    telnyx_api_key: str | None = TELNYX_API_KEY,
) -> Settings:
    return Settings(
        http=HttpSettings(public_base_url=public),
        twilio=TwilioSettings(
            account_sid=TWILIO_ACCOUNT_SID,
            auth_token=SecretStr(twilio_token) if twilio_token else None,
        ),
        telnyx=TelnyxSettings(
            api_key=SecretStr(telnyx_api_key) if telnyx_api_key else None,
            public_key=telnyx_public_key,
        ),
    )


def client_for(router: APIRouter) -> TestClient:
    app = FastAPI()
    app.include_router(router)
    return TestClient(app)


def refused_close_code(client: TestClient, path: str, headers: dict[str, str]) -> int:
    """Connect and expect the server to refuse the handshake; return its close code."""
    try:
        with client.websocket_connect(path, headers=headers):
            pass
    except WebSocketDisconnect as exc:
        return exc.code
    raise AssertionError(f"handshake to {path} was accepted")
