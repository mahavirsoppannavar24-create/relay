from __future__ import annotations

import uuid

import pytest

from relay.domain.enums import ActorKind, RequestStage, Severity
from relay.domain.ids import canonical_json, derive_key, new_uuid7, request_hash
from relay.domain.refs import Actor, ExternalRef


def test_severity_orders_by_rank_not_alphabet() -> None:
    assert Severity.ROUTINE < Severity.URGENT < Severity.EMERGENCY
    assert Severity.EMERGENCY > Severity.ROUTINE
    assert Severity.URGENT >= Severity.URGENT
    assert max(Severity.URGENT, Severity.EMERGENCY, Severity.ROUTINE) is Severity.EMERGENCY
    assert sorted([Severity.EMERGENCY, Severity.ROUTINE, Severity.URGENT]) == [
        Severity.ROUTINE,
        Severity.URGENT,
        Severity.EMERGENCY,
    ]


def test_terminal_stages() -> None:
    terminal = {s for s in RequestStage if s.is_terminal}
    assert terminal == {
        RequestStage.CLOSED,
        RequestStage.CANCELLED,
        RequestStage.REJECTED,
        RequestStage.MERGED,
    }


def test_uuid7_layout_and_order() -> None:
    a = new_uuid7(unix_ms=1_700_000_000_000, rand=bytes(10))
    b = new_uuid7(unix_ms=1_700_000_000_001, rand=bytes(10))
    assert a.version == 7
    assert a.variant == uuid.RFC_4122
    assert a < b
    assert int.from_bytes(a.bytes[:6], "big") == 1_700_000_000_000


def test_derive_key_is_stable_and_unambiguous() -> None:
    k1 = derive_key("sms.reply", "conv-1", 7)
    assert k1 == derive_key("sms.reply", "conv-1", 7)
    assert k1 != derive_key("sms.reply", "conv-17")
    # separators inside parts cannot collide with part boundaries
    assert derive_key("ns", "a/b", "c") != derive_key("ns", "a", "b/c")
    # mapping order does not matter
    assert derive_key("tool", {"x": 1, "y": [1, 2]}) == derive_key("tool", {"y": [1, 2], "x": 1})
    long_key = derive_key("ns", "x" * 500)
    assert len(long_key) <= 255
    assert long_key.startswith("ns/sha256:")


def test_canonical_json_and_request_hash() -> None:
    assert canonical_json({"b": 1, "a": [True, None]}) == '{"a":[true,null],"b":1}'
    assert request_hash({"a": 1, "b": 2}) == request_hash({"b": 2, "a": 1})


def test_external_ref_roundtrip() -> None:
    ref = ExternalRef("buildium", "vendor", "2001")
    assert str(ref) == "buildium:vendor:2001"
    assert ExternalRef.parse("buildium:vendor:2001") == ref
    with pytest.raises(ValueError, match="not an external reference"):
        ExternalRef.parse("buildium-vendor")
    with pytest.raises(ValueError, match="invalid ExternalRef"):
        ExternalRef("buildium", "vendor", "")


def test_actor_json_roundtrip() -> None:
    actor = Actor(kind=ActorKind.OPERATOR, id="op-1", display_name="Op", roles=("approver",))
    assert Actor.from_json(actor.to_json()) == actor
    assert Actor.system("outbox").kind is ActorKind.SYSTEM
