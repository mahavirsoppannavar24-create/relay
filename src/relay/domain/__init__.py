"""Domain vocabulary shared by all components: identifiers, enums, value objects, errors."""

from relay.domain.enums import (
    ActorKind,
    Channel,
    ContactKind,
    IssueCategory,
    OutboxChannel,
    OutboxStatus,
    PartyKind,
    RequestStage,
    Role,
    Severity,
)
from relay.domain.refs import Actor, ExternalRef

__all__ = [
    "Actor",
    "ActorKind",
    "Channel",
    "ContactKind",
    "ExternalRef",
    "IssueCategory",
    "OutboxChannel",
    "OutboxStatus",
    "PartyKind",
    "RequestStage",
    "Role",
    "Severity",
]
