from __future__ import annotations

import copy
from datetime import date
from pathlib import Path
from typing import Any

import pytest
import yaml

from relay.domain.enums import IssueCategory, Severity
from relay.domain.errors import PolicyInvalid
from relay.policy.durations import format_duration, parse_duration
from relay.policy.loader import load_policy_file, parse_policy, policy_sha256
from relay.policy.model import Policy
from relay.policy.safety import evaluate_safety, find_phrase, merge_severity, tokenize

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "policy" / "portfolio.example.yaml"
JANUARY = date(2027, 1, 15)
JULY = date(2027, 7, 15)


@pytest.fixture(scope="module")
def document() -> dict[str, Any]:
    loaded = yaml.safe_load(EXAMPLE.read_text())
    assert isinstance(loaded, dict)
    return loaded


@pytest.fixture(scope="module")
def policy() -> Policy:
    return load_policy_file(EXAMPLE)


def _violations(doc: dict[str, Any]) -> list[str]:
    with pytest.raises(PolicyInvalid) as info:
        parse_policy(doc)
    return [f"{v.path}: {v.message}" for v in info.value.violations]


# --- durations ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "seconds"),
    [("90s", 90), ("30m", 1800), ("2h", 7200), ("1d", 86400), ("1h30m", 5400), (45, 45)],
)
def test_parse_duration(text: str | int, seconds: int) -> None:
    assert parse_duration(text).total_seconds() == seconds


@pytest.mark.parametrize("bad", ["", "5", "1x", "1h1h", "-5m", "1.5h"])
def test_parse_duration_rejects(bad: str) -> None:
    with pytest.raises(ValueError):
        parse_duration(bad)


def test_format_duration_roundtrip() -> None:
    for text in ["90s", "30m", "2h", "1d", "1h30m"]:
        assert parse_duration(format_duration(parse_duration(text))) == parse_duration(text)


# --- example document ------------------------------------------------------------------


def test_example_policy_is_valid(policy: Policy) -> None:
    assert policy.metadata.portfolio == "example-portfolio"
    assert set(policy.triage.categories) == set(IssueCategory)
    assert policy.approval.nte_for("pms:property:100") == 75000
    assert policy.approval.nte_for("pms:property:999") == 50000
    assert policy.vendors.vendors_for("hvac", "pms:property:100") == ["pms:vendor:2202"]
    assert policy.vendors.vendors_for("hvac", None) == ["pms:vendor:2201", "pms:vendor:2202"]
    assert str(policy.timezone_for("pms:property:100")) == "America/Denver"
    assert str(policy.timezone_for(None)) == "America/Chicago"


def test_policy_hash_ignores_formatting(document: dict[str, Any]) -> None:
    a = parse_policy(document)
    b = parse_policy(yaml.safe_load(yaml.safe_dump(document, sort_keys=True)))
    assert policy_sha256(a) == policy_sha256(b)


# --- invalid documents -------------------------------------------------------------------


def test_unknown_contact_is_reported(document: dict[str, Any]) -> None:
    doc = copy.deepcopy(document)
    doc["safety"]["on_call_chain"][0]["contact"] = "nobody"
    assert any("nobody" in v for v in _violations(doc))


def test_missing_category_is_reported(document: dict[str, Any]) -> None:
    doc = copy.deepcopy(document)
    del doc["triage"]["categories"]["gas"]
    assert any("gas" in v for v in _violations(doc))


def test_emergency_rule_without_guidance_is_reported(document: dict[str, Any]) -> None:
    doc = copy.deepcopy(document)
    rule = next(r for r in doc["safety"]["rules"] if r["id"] == "gas-odor")
    del rule["guidance"]
    assert any("gas-odor" in v for v in _violations(doc))


def test_unknown_field_is_rejected(document: dict[str, Any]) -> None:
    doc = copy.deepcopy(document)
    doc["approval"]["auto_approve"] = True
    assert any(v.startswith("approval.auto_approve") for v in _violations(doc))


def test_bad_phrase_is_reported(document: dict[str, Any]) -> None:
    doc = copy.deepcopy(document)
    doc["safety"]["rules"][0]["phrases"] = ["... gas"]
    assert any("phrases" in v for v in _violations(doc))


def test_overlapping_business_hours_rejected(document: dict[str, Any]) -> None:
    doc = copy.deepcopy(document)
    doc["business_hours"]["weekly"]["mon"] = ["08:00-12:00", "11:00-18:00"]
    assert any("business_hours" in v for v in _violations(doc))


def test_every_violation_is_reported_at_once(document: dict[str, Any]) -> None:
    doc = copy.deepcopy(document)
    doc["safety"]["on_call_chain"][0]["contact"] = "nobody"
    del doc["triage"]["categories"]["pest"]
    assert len(_violations(doc)) >= 2


# --- deterministic safety rules ------------------------------------------------------------


def test_tokenize_normalises() -> None:
    assert tokenize("There's GAS, it's   everywhere!") == ["theres", "gas", "its", "everywhere"]


def test_phrase_gaps_and_prefixes() -> None:
    tokens = tokenize("I think I smell some gas in the kitchen")
    assert find_phrase("smell* ... gas", tokens) == 3
    assert find_phrase("gas leak*", tokenize("there is a gas leaking")) == 3
    assert find_phrase("smell* ... gas", tokenize("smell of old socks and burnt toast gas")) is None


@pytest.mark.parametrize(
    ("utterance", "severity", "category"),
    [
        ("I smell gas in my kitchen", Severity.EMERGENCY, IssueCategory.GAS),
        ("there's smoke coming out of the outlet", Severity.EMERGENCY, IssueCategory.FIRE_SMOKE),
        ("my CO alarm keeps going off", Severity.EMERGENCY, IssueCategory.CARBON_MONOXIDE),
        ("a pipe burst and water is pouring in", Severity.EMERGENCY, IssueCategory.FLOODING),
        ("the faucet is dripping", Severity.URGENT, IssueCategory.WATER_LEAK),
        ("my dishwasher makes a weird noise", None, None),
    ],
)
def test_safety_rules(
    policy: Policy, utterance: str, severity: Severity | None, category: IssueCategory | None
) -> None:
    result = evaluate_safety(utterance, policy.safety, local_date=JANUARY)
    assert result.severity == severity
    assert result.category == category


def test_highest_severity_wins_and_carries_guidance(policy: Policy) -> None:
    result = evaluate_safety(
        "the ceiling is leaking and I smell gas", policy.safety, local_date=JANUARY
    )
    assert result.severity is Severity.EMERGENCY
    assert result.category is IssueCategory.GAS
    assert result.guidance_key == "gas"
    assert {m.rule_id for m in result.matches} >= {"gas-odor", "water-leak"}


def test_seasonal_rule_depends_on_property_local_date(policy: Policy) -> None:
    winter = evaluate_safety("we have no heat", policy.safety, local_date=JANUARY)
    summer = evaluate_safety("we have no heat", policy.safety, local_date=JULY)
    assert winter.severity is Severity.EMERGENCY
    assert summer.severity is Severity.URGENT


def test_llm_opinion_can_only_raise_severity() -> None:
    assert merge_severity(Severity.EMERGENCY, Severity.ROUTINE) is Severity.EMERGENCY
    assert merge_severity(Severity.ROUTINE, Severity.URGENT) is Severity.URGENT
    assert merge_severity(Severity.URGENT, None) is Severity.URGENT
