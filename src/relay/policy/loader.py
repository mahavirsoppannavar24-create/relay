"""Parse and validate policy documents, reporting every violation with its document path."""

from __future__ import annotations

import hashlib
from pathlib import Path

import yaml
from pydantic import ValidationError

from relay.domain.errors import PolicyInvalid, PolicyViolation
from relay.domain.ids import canonical_json
from relay.policy.model import Policy
from relay.policy.safety import validate_rule_phrases


def _path(loc: tuple[int | str, ...]) -> str:
    out = ""
    for part in loc:
        if isinstance(part, int):
            out += f"[{part}]"
        else:
            out += f".{part}" if out else str(part)
    return out or "<root>"


def parse_policy(document: object) -> Policy:
    """Validate an already-parsed document (mapping). Raises ``PolicyInvalid``."""
    if not isinstance(document, dict):
        raise PolicyInvalid([PolicyViolation("<root>", "policy document must be a mapping")])
    try:
        policy = Policy.model_validate(document)
    except ValidationError as exc:
        violations = [PolicyViolation(_path(tuple(err["loc"])), err["msg"]) for err in exc.errors()]
        raise PolicyInvalid(violations) from None
    violations = policy.cross_reference_violations()
    violations.extend(
        PolicyViolation(f"safety.rules[id={rule_id}].phrases", error)
        for rule_id, error in validate_rule_phrases(policy.safety)
    )
    if violations:
        raise PolicyInvalid(violations)
    return policy


def load_policy_text(text: str) -> Policy:
    try:
        document = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise PolicyInvalid([PolicyViolation("<yaml>", str(exc))]) from None
    return parse_policy(document)


def load_policy_file(path: Path) -> Policy:
    return load_policy_text(path.read_text(encoding="utf-8"))


def policy_document(policy: Policy) -> dict[str, object]:
    """Canonical JSON-compatible form stored in ``policy_versions.document``."""
    return policy.model_dump(mode="json")


def policy_sha256(policy: Policy) -> str:
    """Content hash of the canonical form; identical semantics produce identical hashes
    regardless of YAML formatting, key order or comments."""
    return hashlib.sha256(canonical_json(policy_document(policy)).encode()).hexdigest()
