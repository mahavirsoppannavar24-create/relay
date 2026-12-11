"""Value objects referring to things Relay does not own (PMS records) and to actors."""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from relay.domain.enums import ActorKind

_REF_PART = re.compile(r"^[A-Za-z0-9_.\-]+$")


@dataclass(frozen=True, slots=True, order=True)
class ExternalRef:
    """Reference to a record in an external system, e.g. ``buildium:tenant:12345``.

    Persisted as its string form. ``system`` names the integration, ``kind`` the record type
    within it; ``id`` is the provider's identifier verbatim.
    """

    system: str
    kind: str
    id: str

    def __post_init__(self) -> None:
        for name in ("system", "kind"):
            if not _REF_PART.match(getattr(self, name)):
                raise ValueError(f"invalid ExternalRef.{name}: {getattr(self, name)!r}")
        if not self.id or ":" in self.id:
            raise ValueError(f"invalid ExternalRef.id: {self.id!r}")

    def __str__(self) -> str:
        return f"{self.system}:{self.kind}:{self.id}"

    @classmethod
    def parse(cls, value: str) -> ExternalRef:
        parts = value.split(":")
        if len(parts) != 3:
            raise ValueError(f"not an external reference: {value!r}")
        return cls(parts[0], parts[1], parts[2])


@dataclass(frozen=True, slots=True)
class Actor:
    """Who performed an action. Recorded on every decision and event."""

    kind: ActorKind
    id: str
    display_name: str = ""
    roles: tuple[str, ...] = field(default_factory=tuple)

    @classmethod
    def system(cls, component: str) -> Actor:
        return cls(kind=ActorKind.SYSTEM, id=component, display_name=component)

    def to_json(self) -> dict[str, object]:
        return {
            "kind": self.kind.value,
            "id": self.id,
            "display_name": self.display_name,
            "roles": list(self.roles),
        }

    @classmethod
    def from_json(cls, data: dict[str, object]) -> Actor:
        roles = data.get("roles") or []
        if not isinstance(roles, list):
            raise ValueError("actor.roles must be a list")
        return cls(
            kind=ActorKind(str(data["kind"])),
            id=str(data["id"]),
            display_name=str(data.get("display_name", "")),
            roles=tuple(str(r) for r in roles),
        )
