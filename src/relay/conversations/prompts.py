"""Text replies to pending prompts: the reply grammar and resolution against
``pending_prompts``.

Prompts are issued by workflow activities (rows: ``kind``, ``code``, ``options``). Grammar,
case-insensitive and tolerant of surrounding punctuation:

* ``2`` / ``option 2`` / ``#2``           -> choose option 2 of the party's latest prompt
* ``YES 4821 1 3`` / ``NO 4821 [note]``  -> accept (with proposed windows 1 and 3) or decline
                                           the vendor offer with code 4821
* ``DONE 4821 [note]``                   -> report the job with code 4821 complete
* ``YES`` / ``NO`` (optionally followed by punctuation and a note: ``No, still leaking``)
                                        -> answer the latest verification question

A bare ``yes``/``no`` must be the whole message or be followed by punctuation: "no hot water"
is a new problem, not an answer, and goes to the dialogue model.

Resolution: a code selects the party's open prompt with that code; without a code the
party's most recent open prompt is the target. A reply that is recognisably meant for a
prompt but cannot be applied (wrong code, option out of range, reply form that does not fit
the prompt) yields a clarification instead of a guess. The prompt is marked resolved with
``UPDATE ... WHERE resolved_at IS NULL``: the first resolver wins, a later one is told the
question was already answered. The resolution row stores the workflow signal it produced,
so re-delivery of the same inbound message replays the identical signal (same id) even if
projections have moved on since.
"""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from relay.conversations.protocols import PartyRecord
from relay.domain.enums import PartyKind
from relay.domain.ids import derive_key
from relay.domain.jsontypes import JsonValue
from relay.storage.db import Connection
from relay.workflows.contracts import (
    ActorRef,
    CompletionReport,
    ContractorResponse,
    SlotSelection,
    TimeWindow,
    VerificationResponse,
)


class PromptKind(StrEnum):
    SLOT_SELECTION = "slot_selection"
    VENDOR_OFFER = "vendor_offer"
    COMPLETION_CHECK = "completion_check"
    VERIFICATION = "verification"


@dataclass(frozen=True, slots=True)
class PromptOption:
    label: str
    start: datetime
    end: datetime


@dataclass(frozen=True, slots=True)
class OpenPrompt:
    id: uuid.UUID
    kind: PromptKind
    request_id: uuid.UUID
    code: str | None
    options: tuple[PromptOption, ...]
    created_at: datetime
    expires_at: datetime
    conversation_id: uuid.UUID | None


_PROMPT_COLUMNS = "id, kind, request_id, code, options, created_at, expires_at, conversation_id"


def _prompt(row: Any) -> OpenPrompt:
    return OpenPrompt(
        id=row["id"],
        kind=PromptKind(row["kind"]),
        request_id=row["request_id"],
        code=row["code"],
        options=tuple(
            PromptOption(
                label=str(o["label"]),
                start=datetime.fromisoformat(str(o["start"])),
                end=datetime.fromisoformat(str(o["end"])),
            )
            for o in (row["options"] or [])
        ),
        created_at=row["created_at"],
        expires_at=row["expires_at"],
        conversation_id=row["conversation_id"],
    )


async def load_open_prompts(
    conn: Connection, party_id: uuid.UUID, *, now: datetime
) -> list[OpenPrompt]:
    rows = await conn.fetch(
        f"""
        SELECT {_PROMPT_COLUMNS} FROM pending_prompts
        WHERE party_id = $1 AND resolved_at IS NULL AND expires_at > $2
        ORDER BY created_at DESC, id DESC
        """,  # noqa: S608 - constant column list
        party_id,
        now,
    )
    return [_prompt(r) for r in rows]


# --- grammar ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class OptionReply:
    number: int
    """One-based, as the party typed it."""


@dataclass(frozen=True, slots=True)
class CodedReply:
    verb: Literal["yes", "no", "done"]
    code: str
    windows: tuple[int, ...] = ()
    note: str | None = None


@dataclass(frozen=True, slots=True)
class YesNoReply:
    yes: bool
    note: str | None = None


@dataclass(frozen=True, slots=True)
class MalformedReply:
    """Looks like a prompt answer but cannot be one (e.g. ``1 3``, ``YES 48``)."""

    reason: str


type ParsedReply = OptionReply | CodedReply | YesNoReply | MalformedReply

_VERBS: dict[str, Literal["yes", "no", "done"]] = {
    "yes": "yes", "y": "yes", "accept": "yes",
    "no": "no", "n": "no", "decline": "no",
    "done": "done", "complete": "done", "completed": "done",
}  # fmt: skip
_OPTION = re.compile(r"^(?:(?:option|opt|choice|number|num)\s*)?#?\s*(\d{1,2})[\s.!)]*$", re.I)
_CODED = re.compile(r"^([a-z]+)[\s,.:;!\-]*(\d+)\b(.*)$", re.I | re.S)
_YES_NO = re.compile(r"^(yes|y|yeah|yep|no|n|nope)(?:[\s]*$|\s*[,.!;:\-]+\s*(.*)$)", re.I | re.S)
_SEVERAL_NUMBERS = re.compile(r"^#?\d{1,2}(?:\s*(?:,|and|&|\s)\s*#?\d{1,2})+[\s.!]*$", re.I)
_WINDOW_TOKEN = re.compile(r"\s*(?:,|and\b|&)?\s*(\d{1,2})\b", re.I)


def _note(text: str) -> str | None:
    cleaned = text.strip(" \t\r\n,.;:-")
    return cleaned or None


def parse_reply(text: str) -> ParsedReply | None:
    """Parse ``text`` as a prompt answer; ``None`` means it is ordinary conversation."""
    value = text.strip().strip("\"'")
    if not value:
        return None
    if m := _OPTION.match(value):
        return OptionReply(int(m.group(1)))
    if _SEVERAL_NUMBERS.match(value):
        return MalformedReply("several_options")
    if (m := _CODED.match(value)) and m.group(1).lower() in _VERBS:
        verb = _VERBS[m.group(1).lower()]
        code = m.group(2)
        if len(code) != 4:
            return MalformedReply("bad_code")
        rest = m.group(3).lstrip(" \t,.:;-")
        windows: list[int] = []
        if verb == "yes":
            pos = 0
            while wm := _WINDOW_TOKEN.match(rest, pos):
                windows.append(int(wm.group(1)))
                pos = wm.end()
            rest = rest[pos:]
        return CodedReply(verb, code, tuple(windows), _note(rest))
    if m := _YES_NO.match(value):
        return YesNoReply(m.group(1).lower().startswith("y"), _note(m.group(2) or ""))
    if re.fullmatch(r"\d{4}[\s.!]*", value):
        return MalformedReply("code_without_verb")
    return None


# --- resolution ---------------------------------------------------------------------------

type WorkflowSignal = SlotSelection | ContractorResponse | CompletionReport | VerificationResponse


@dataclass(frozen=True, slots=True)
class PromptAnswer:
    prompt_id: uuid.UUID
    request_id: uuid.UUID
    kind: PromptKind
    answer: str
    outcome: str
    signal: WorkflowSignal
    replayed: bool = False
    """True when this inbound message had already resolved the prompt (re-delivery)."""

    def resolution(self, inbound_id: uuid.UUID) -> dict[str, JsonValue]:
        return {
            "by_inbound_id": str(inbound_id),
            "answer": self.answer,
            "outcome": self.outcome,
            "signal": signal_to_json(self.signal),
        }


@dataclass(frozen=True, slots=True)
class Clarification:
    text: str
    reason: str
    prompt_id: uuid.UUID | None = None


def signal_id(inbound_id: uuid.UUID) -> str:
    return derive_key("inbox.reply", inbound_id)


def _window_json(w: TimeWindow) -> dict[str, JsonValue]:
    return {"start": w.start.isoformat(), "end": w.end.isoformat()}


def signal_to_json(signal: WorkflowSignal) -> dict[str, JsonValue]:
    if isinstance(signal, SlotSelection):
        return {
            "type": "slot_selected",
            "selection_id": signal.selection_id,
            "prompt_id": signal.prompt_id,
            "option_index": signal.option_index,
            "received_at": signal.received_at.isoformat(),
        }
    if isinstance(signal, ContractorResponse):
        return {
            "type": "contractor_response",
            "response_id": signal.response_id,
            "offer_id": signal.offer_id,
            "vendor_ref": signal.vendor_ref,
            "accepted": signal.accepted,
            "received_at": signal.received_at.isoformat(),
            "proposed_windows": [_window_json(w) for w in signal.proposed_windows],
            "note": signal.note,
        }
    if isinstance(signal, CompletionReport):
        return {
            "type": "completion_reported",
            "report_id": signal.report_id,
            "by": {
                "kind": signal.by.kind,
                "id": signal.by.id,
                "display_name": signal.by.display_name,
            },
            "completed_at": signal.completed_at.isoformat(),
            "notes": signal.notes,
        }
    return {
        "type": "verification_response",
        "response_id": signal.response_id,
        "resolved": signal.resolved,
        "received_at": signal.received_at.isoformat(),
        "note": signal.note,
    }


def signal_from_json(data: dict[str, Any]) -> WorkflowSignal:
    kind = data["type"]
    if kind == "slot_selected":
        return SlotSelection(
            data["selection_id"],
            data["prompt_id"],
            int(data["option_index"]),
            datetime.fromisoformat(data["received_at"]),
        )
    if kind == "contractor_response":
        return ContractorResponse(
            response_id=data["response_id"],
            offer_id=data["offer_id"],
            vendor_ref=data["vendor_ref"],
            accepted=bool(data["accepted"]),
            received_at=datetime.fromisoformat(data["received_at"]),
            proposed_windows=[
                TimeWindow(datetime.fromisoformat(w["start"]), datetime.fromisoformat(w["end"]))
                for w in data["proposed_windows"]
            ],
            note=data.get("note"),
        )
    if kind == "completion_reported":
        by = data["by"]
        return CompletionReport(
            report_id=data["report_id"],
            by=ActorRef(by["kind"], by["id"], by.get("display_name", "")),
            completed_at=datetime.fromisoformat(data["completed_at"]),
            notes=data.get("notes"),
        )
    if kind == "verification_response":
        return VerificationResponse(
            response_id=data["response_id"],
            resolved=bool(data["resolved"]),
            received_at=datetime.fromisoformat(data["received_at"]),
            note=data.get("note"),
        )
    raise ValueError(f"unknown stored signal type {kind!r}")


def _instruction(prompt: OpenPrompt) -> str:
    code = prompt.code or ""
    if prompt.kind is PromptKind.SLOT_SELECTION:
        return (
            f"Please reply with a single number from 1 to {len(prompt.options)} to choose a time."
        )
    if prompt.kind is PromptKind.VENDOR_OFFER:
        if prompt.options:
            return (
                f"To accept, reply YES {code} followed by the numbers of the windows you can do "
                f"(for example YES {code} 1 3). To decline, reply NO {code}."
            )
        return f"To accept, reply YES {code}. To decline, reply NO {code}."
    if prompt.kind is PromptKind.COMPLETION_CHECK:
        return f"To report the job complete, reply DONE {code}."
    return "Please reply YES if the issue is resolved or NO if it is not."


class PromptResolver:
    """Resolves one inbound text against the sender's open prompts.

    Must be given the connection of a transaction: the prompt resolution commits together
    with whatever the caller records about it.
    """

    async def resolve(
        self,
        conn: Connection,
        *,
        party: PartyRecord,
        inbound_id: uuid.UUID,
        text: str,
        received_at: datetime,
    ) -> PromptAnswer | Clarification | None:
        replay = await conn.fetchrow(
            """
            SELECT id, request_id, kind, resolution FROM pending_prompts
            WHERE party_id = $1 AND resolution->>'by_inbound_id' = $2
            """,
            party.id,
            str(inbound_id),
        )
        if replay is not None:
            res = replay["resolution"]
            return PromptAnswer(
                prompt_id=replay["id"],
                request_id=replay["request_id"],
                kind=PromptKind(replay["kind"]),
                answer=str(res["answer"]),
                outcome=str(res["outcome"]),
                signal=signal_from_json(res["signal"]),
                replayed=True,
            )

        parsed = parse_reply(text)
        if parsed is None:
            return None
        open_prompts = await load_open_prompts(conn, party.id, now=received_at)

        if isinstance(parsed, CodedReply):
            expected = (
                PromptKind.COMPLETION_CHECK if parsed.verb == "done" else PromptKind.VENDOR_OFFER
            )
            target = next(
                (p for p in open_prompts if p.code == parsed.code and p.kind is expected), None
            )
            if target is None:
                return await self._unmatched_code(conn, party, parsed.code, open_prompts)
            outcome = await self._coded(conn, party, target, parsed, inbound_id, received_at)
        else:
            if not open_prompts:
                return None  # not answering anything: ordinary conversation
            target = open_prompts[0]
            uncoded = self._uncoded(target, parsed, inbound_id, received_at)
            if uncoded is None:
                return None
            outcome = uncoded
        if isinstance(outcome, Clarification):
            return outcome

        claimed = await conn.fetchval(
            """
            UPDATE pending_prompts SET resolved_at = $2, resolution = $3
            WHERE id = $1 AND resolved_at IS NULL RETURNING id
            """,
            outcome.prompt_id,
            received_at,
            outcome.resolution(inbound_id),
        )
        if claimed is None:
            return Clarification(
                "That question has already been answered, so no change was made.",
                "already_resolved",
                outcome.prompt_id,
            )
        return outcome

    async def _unmatched_code(
        self, conn: Connection, party: PartyRecord, code: str, open_prompts: list[OpenPrompt]
    ) -> Clarification | None:
        known = await conn.fetchval(
            "SELECT id FROM pending_prompts WHERE party_id = $1 AND code = $2 "
            "ORDER BY created_at DESC LIMIT 1",
            party.id,
            code,
        )
        if known is not None:
            return Clarification(
                f"Code {code} has already been answered or is no longer open.",
                "closed_code",
                known,
            )
        if not open_prompts and party.kind is not PartyKind.VENDOR:
            return None
        return Clarification(
            f"We couldn't match code {code} to anything awaiting your reply. "
            "Please check the code in our message and try again.",
            "unknown_code",
        )

    async def _coded(
        self,
        conn: Connection,
        party: PartyRecord,
        prompt: OpenPrompt,
        reply: CodedReply,
        inbound_id: uuid.UUID,
        received_at: datetime,
    ) -> PromptAnswer | Clarification:
        sid = signal_id(inbound_id)
        if prompt.kind is PromptKind.COMPLETION_CHECK:
            signal: WorkflowSignal = CompletionReport(
                report_id=sid,
                by=ActorRef(
                    PartyKind.VENDOR.value if party.kind is PartyKind.VENDOR else "tenant",
                    party.external_ref or str(party.id),
                    party.display_name,
                ),
                completed_at=received_at,
                notes=reply.note,
            )
            return PromptAnswer(
                prompt.id, prompt.request_id, prompt.kind, f"DONE {reply.code}", "completed",
                signal,
            )  # fmt: skip
        offer = await conn.fetchrow(
            """
            SELECT id, vendor_ref FROM vendor_offers
            WHERE request_id = $1 AND code = $2 AND status = 'open' AND vendor_ref = $3
            """,
            prompt.request_id,
            reply.code,
            party.external_ref,
        )
        if offer is None:
            return Clarification(
                f"Offer {reply.code} is no longer open.", "offer_not_open", prompt.id
            )
        windows: list[TimeWindow] = []
        if reply.verb == "yes":
            if prompt.options and not reply.windows:
                return Clarification(_instruction(prompt), "windows_required", prompt.id)
            for n in reply.windows:
                if not 1 <= n <= len(prompt.options):
                    return Clarification(
                        f"Window numbers for {reply.code} are 1 to {len(prompt.options)}. "
                        + _instruction(prompt),
                        "window_out_of_range",
                        prompt.id,
                    )
                option = prompt.options[n - 1]
                window = TimeWindow(option.start, option.end)
                if window not in windows:
                    windows.append(window)
        accepted = reply.verb == "yes"
        chosen = " ".join(str(n) for n in dict.fromkeys(reply.windows))
        answer = f"YES {reply.code} {chosen}".strip() if accepted else f"NO {reply.code}"
        signal = ContractorResponse(
            response_id=sid,
            offer_id=str(offer["id"]),
            vendor_ref=str(offer["vendor_ref"]),
            accepted=accepted,
            received_at=received_at,
            proposed_windows=windows,
            note=reply.note,
        )
        return PromptAnswer(
            prompt.id,
            prompt.request_id,
            prompt.kind,
            answer,
            "offer_accepted" if accepted else "offer_declined",
            signal,
        )

    def _uncoded(
        self,
        prompt: OpenPrompt,
        reply: ParsedReply,
        inbound_id: uuid.UUID,
        received_at: datetime,
    ) -> PromptAnswer | Clarification | None:
        sid = signal_id(inbound_id)
        if (
            isinstance(reply, YesNoReply)
            and reply.note
            and prompt.kind is not PromptKind.VERIFICATION
        ):
            # "No, none of those times work for me" is conversation, not a malformed answer.
            return None
        if prompt.kind is PromptKind.SLOT_SELECTION and isinstance(reply, OptionReply):
            if not 1 <= reply.number <= len(prompt.options):
                return Clarification(_instruction(prompt), "option_out_of_range", prompt.id)
            return PromptAnswer(
                prompt.id,
                prompt.request_id,
                prompt.kind,
                str(reply.number),
                "slot_selected",
                SlotSelection(sid, str(prompt.id), reply.number - 1, received_at),
            )
        if prompt.kind is PromptKind.VERIFICATION and isinstance(reply, YesNoReply):
            return PromptAnswer(
                prompt.id,
                prompt.request_id,
                prompt.kind,
                "YES" if reply.yes else "NO",
                "verified_resolved" if reply.yes else "verified_unresolved",
                VerificationResponse(sid, reply.yes, received_at, reply.note),
            )
        return Clarification(_instruction(prompt), "reply_does_not_fit_prompt", prompt.id)


__all__ = [
    "Clarification",
    "CodedReply",
    "MalformedReply",
    "OpenPrompt",
    "OptionReply",
    "PromptAnswer",
    "PromptKind",
    "PromptOption",
    "PromptResolver",
    "WorkflowSignal",
    "YesNoReply",
    "load_open_prompts",
    "parse_reply",
    "signal_from_json",
    "signal_id",
]
