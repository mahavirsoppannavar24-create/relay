"""Deterministic safety triage: the first, authoritative layer of severity classification.

The same evaluator runs in three places -- on every committed caller utterance in a voice
session, on every inbound text message, and in the maintenance workflow's triage step -- so a
hazard is recognised identically regardless of channel. An LLM classification may later
*raise* the resulting severity (``merge_severity``); nothing may lower it.

Matching works on normalized tokens (NFKC, lower-case, apostrophes removed, other
punctuation as separators). Phrase syntax:

* ``smell* gas`` -- ``*`` suffix matches any token with that prefix (smell, smells, smelling);
* ``smell* ... gas`` -- ``...`` matches a gap of zero to three tokens ("smells like gas",
  "smell of gas", "smell some kind of gas").
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from relay.domain.enums import IssueCategory, Severity
from relay.policy.model import SafetyPolicy, SafetyRule

GAP = "..."
MAX_GAP = 3
NEGATION_WINDOW = 3
NEGATIONS = frozenset(
    {"no", "not", "dont", "doesnt", "didnt", "isnt", "never", "without", "nothing"}
)

_SPLIT = re.compile(r"[^\w*]+|_+")


def tokenize(text: str) -> list[str]:
    normalized = unicodedata.normalize("NFKC", text).lower()
    normalized = normalized.replace("\u2019", "").replace("'", "")
    return [t for t in _SPLIT.split(normalized) if t]


def _compile_phrase(phrase: str) -> list[str]:
    tokens: list[str] = []
    for raw in phrase.split():
        if raw == GAP:
            if not tokens or tokens[-1] == GAP:
                raise ValueError(f"phrase {phrase!r}: '...' must follow a word")
            tokens.append(GAP)
            continue
        star = raw.endswith("*")
        parts = tokenize(raw.rstrip("*"))
        if not parts:
            raise ValueError(f"phrase {phrase!r}: empty token")
        if star:
            parts[-1] += "*"
        tokens.extend(parts)
    if not tokens or tokens[-1] == GAP:
        raise ValueError(f"phrase {phrase!r}: must end with a word")
    return tokens


def _token_matches(pattern: str, token: str) -> bool:
    if pattern.endswith("*"):
        return token.startswith(pattern[:-1])
    return token == pattern


def _match_at(pattern: Sequence[str], tokens: Sequence[str], start: int) -> int | None:
    """Return the end index (exclusive) of a match of ``pattern`` beginning at ``start``."""
    pos = start
    i = 0
    while i < len(pattern):
        p = pattern[i]
        if p == GAP:
            nxt = pattern[i + 1]
            for skip in range(MAX_GAP + 1):
                if pos + skip < len(tokens) and _token_matches(nxt, tokens[pos + skip]):
                    end = _match_at(pattern[i + 1 :], tokens, pos + skip)
                    if end is not None:
                        return end
            return None
        if pos >= len(tokens) or not _token_matches(p, tokens[pos]):
            return None
        pos += 1
        i += 1
    return pos


def find_phrase(phrase: str, tokens: Sequence[str]) -> int | None:
    """Index of the first token of the first occurrence of ``phrase``, or ``None``."""
    pattern = _compile_phrase(phrase)
    for start in range(len(tokens)):
        if _match_at(pattern, tokens, start) is not None:
            return start
    return None


@dataclass(frozen=True, slots=True)
class RuleMatch:
    rule_id: str
    category: IssueCategory
    severity: Severity
    phrase: str
    guidance_key: str | None


@dataclass(frozen=True, slots=True)
class SafetyAssessment:
    severity: Severity | None
    """Highest severity among matched rules; ``None`` when no rule matched."""
    category: IssueCategory | None
    matches: tuple[RuleMatch, ...]
    guidance_key: str | None

    @property
    def is_emergency(self) -> bool:
        return self.severity is Severity.EMERGENCY

    @classmethod
    def none(cls) -> SafetyAssessment:
        return cls(severity=None, category=None, matches=(), guidance_key=None)


def _negated(tokens: Sequence[str], start: int) -> bool:
    window = tokens[max(0, start - NEGATION_WINDOW) : start]
    return any(t in NEGATIONS for t in window)


def _rule_match(rule: SafetyRule, tokens: Sequence[str], local_date: date) -> RuleMatch | None:
    if (
        rule.when is not None
        and rule.when.months is not None
        and local_date.month not in rule.when.months
    ):
        return None
    if any(find_phrase(p, tokens) is None for p in rule.require_all):
        return None
    for phrase in rule.phrases:
        start = find_phrase(phrase, tokens)
        if start is None:
            continue
        if rule.suppress_on_negation and _negated(tokens, start):
            continue
        return RuleMatch(rule.id, rule.category, rule.severity, phrase, rule.guidance)
    return None


def evaluate_safety(text: str, policy: SafetyPolicy, *, local_date: date) -> SafetyAssessment:
    """Evaluate every rule against ``text``.

    ``local_date`` is the property-local date (seasonal rules such as "no heat" are
    conditional on it). The winning rule is the first, in document order, among those with
    the highest severity; its category and guidance describe the assessment.
    """
    tokens = tokenize(text)
    if not tokens:
        return SafetyAssessment.none()
    matches = [m for r in policy.rules if (m := _rule_match(r, tokens, local_date)) is not None]
    if not matches:
        return SafetyAssessment.none()
    top = max(m.severity for m in matches)
    winner = next(m for m in matches if m.severity is top)
    guidance = winner.guidance_key or next(
        (m.guidance_key for m in matches if m.severity is top and m.guidance_key), None
    )
    return SafetyAssessment(
        severity=top, category=winner.category, matches=tuple(matches), guidance_key=guidance
    )


def validate_rule_phrases(policy: SafetyPolicy) -> list[tuple[str, str]]:
    """Return ``(rule_id, error)`` for phrases that do not compile."""
    errors: list[tuple[str, str]] = []
    for rule in policy.rules:
        for phrase in [*rule.phrases, *rule.require_all]:
            try:
                _compile_phrase(phrase)
            except ValueError as exc:
                errors.append((rule.id, str(exc)))
    return errors


def merge_severity(deterministic: Severity, llm_opinion: Severity | None) -> Severity:
    """The LLM second opinion can raise severity, never lower it."""
    if llm_opinion is None:
        return deterministic
    return max(deterministic, llm_opinion)
