"""Reply grammar and resolution against pending prompts."""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta

import pytest

from relay.conversations.identity import party_by_id
from relay.conversations.prompts import (
    Clarification,
    CodedReply,
    MalformedReply,
    OptionReply,
    PromptAnswer,
    PromptResolver,
    YesNoReply,
    parse_reply,
    signal_id,
)
from relay.conversations.protocols import PartyRecord
from relay.domain.ids import new_uuid7
from relay.storage.db import Database
from relay.workflows.contracts import (
    CompletionReport,
    ContractorResponse,
    SlotSelection,
    TimeWindow,
    VerificationResponse,
)
from tests.conversations.support import T0, Seeded, seed_prompt, seed_request, seed_tenant


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2", OptionReply(2)),
        (" Option 2. ", OptionReply(2)),
        ("#3", OptionReply(3)),
        ("option #1!", OptionReply(1)),
        ("YES 4821 1 3", CodedReply("yes", "4821", (1, 3))),
        ("yes 4821 1, 3 and 2", CodedReply("yes", "4821", (1, 3, 2))),
        ("Yes, 4821: 2 - see you then", CodedReply("yes", "4821", (2,), "see you then")),
        ("NO 4821", CodedReply("no", "4821")),
        ("no 4821 fully booked this week", CodedReply("no", "4821", (), "fully booked this week")),
        ("DONE 4821", CodedReply("done", "4821")),
        ("done 4821 replaced the valve.", CodedReply("done", "4821", (), "replaced the valve")),
        ("YES", YesNoReply(True)),
        ("yes!", YesNoReply(True)),
        ("No", YesNoReply(False)),
        ("No, still leaking", YesNoReply(False, "still leaking")),
        ("1 3", MalformedReply("several_options")),
        ("YES 48", MalformedReply("bad_code")),
        ("4821", MalformedReply("code_without_verb")),
        ("no hot water since this morning", None),
        ("yes the sink is still broken", None),
        ("my unit is 12", None),
        ("", None),
    ],
)
def test_reply_grammar(text: str, expected: object) -> None:
    assert parse_reply(text) == expected


pytestmark = pytest.mark.postgres


async def _party(db: Database, seeded: Seeded, kind: str = "tenant") -> PartyRecord:
    pid = await seed_tenant(
        db,
        seeded.portfolio_id,
        name="Ana Ruiz" if kind == "tenant" else "Rapid Plumbing",
        phone="+15555550111" if kind == "tenant" else "+15555550177",
        kind=kind,
        external_ref=None if kind == "tenant" else "pms:vendor:2001",
    )
    return await party_by_id(db, pid)


async def _resolve(
    db: Database, party: PartyRecord, text: str, inbound: uuid.UUID | None = None
) -> PromptAnswer | Clarification | None:
    async with db.transaction() as conn:
        return await PromptResolver().resolve(
            conn,
            party=party,
            inbound_id=inbound or new_uuid7(),
            text=text,
            received_at=T0,
        )


async def test_slot_selection_by_number(db: Database, seeded: Seeded) -> None:
    party = await _party(db, seeded)
    older, _ = await seed_prompt(db, seeded.portfolio_id, party.id, kind="verification",
                                 created_at=T0 - timedelta(days=1))  # fmt: skip
    prompt, request = await seed_prompt(
        db, seeded.portfolio_id, party.id, kind="slot_selection", options=3
    )
    inbound = new_uuid7()
    answer = await _resolve(db, party, "option 2", inbound)
    assert isinstance(answer, PromptAnswer)
    assert (answer.prompt_id, answer.request_id, answer.outcome) == (
        prompt,
        request,
        "slot_selected",
    )
    assert answer.signal == SlotSelection(signal_id(inbound), str(prompt), 1, T0)

    # Re-delivery of the same inbound message replays the identical signal.
    replay = await _resolve(db, party, "option 2", inbound)
    assert isinstance(replay, PromptAnswer)
    assert replay.replayed
    assert replay.signal == answer.signal

    # The latest open prompt is now the older verification question.
    verification = await _resolve(db, party, "Yes.")
    assert isinstance(verification, PromptAnswer)
    assert verification.prompt_id == older
    assert isinstance(verification.signal, VerificationResponse)
    assert verification.signal.resolved is True


async def test_out_of_range_and_mismatched_replies_ask_for_clarification(
    db: Database, seeded: Seeded
) -> None:
    party = await _party(db, seeded)
    prompt, _ = await seed_prompt(db, seeded.portfolio_id, party.id, kind="slot_selection",
                                  options=3)  # fmt: skip
    for text, reason in (("7", "option_out_of_range"), ("YES", "reply_does_not_fit_prompt"),
                         ("1 3", "reply_does_not_fit_prompt")):  # fmt: skip
        result = await _resolve(db, party, text)
        assert isinstance(result, Clarification), text
        assert result.reason == reason
        assert "1 to 3" in result.text
    # Ordinary conversation is not treated as an answer.
    assert await _resolve(db, party, "No, none of those times work") is None
    assert await _resolve(db, party, "when will someone come?") is None
    async with db.acquire() as conn:
        assert (
            await conn.fetchval("SELECT resolved_at FROM pending_prompts WHERE id = $1", prompt)
            is None
        )


async def test_no_open_prompt_means_not_a_reply(db: Database, seeded: Seeded) -> None:
    party = await _party(db, seeded)
    assert await _resolve(db, party, "2") is None
    assert await _resolve(db, party, "NO 1234 is my unit") is None


async def test_vendor_offer_accept_with_windows_and_decline(db: Database, seeded: Seeded) -> None:
    vendor = await _party(db, seeded, kind="vendor")
    request = await seed_request(db, seeded.portfolio_id, unit_ref="pms:unit:41")
    offer_id = new_uuid7()
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO vendor_offers (id, request_id, vendor_ref, round, code, offered_at, "
            "expires_at) VALUES ($1, $2, 'pms:vendor:2001', 1, '4821', $3, $4)",
            offer_id,
            request,
            T0 - timedelta(hours=1),
            T0 + timedelta(hours=2),
        )
    prompt, _ = await seed_prompt(db, seeded.portfolio_id, vendor.id, kind="vendor_offer",
                                  code="4821", options=3, request_id=request)  # fmt: skip

    missing = await _resolve(db, vendor, "YES 4821")
    assert isinstance(missing, Clarification)
    assert missing.reason == "windows_required"
    out_of_range = await _resolve(db, vendor, "YES 4821 1 5")
    assert isinstance(out_of_range, Clarification)
    assert out_of_range.reason == "window_out_of_range"
    wrong = await _resolve(db, vendor, "YES 9999 1")
    assert isinstance(wrong, Clarification)
    assert wrong.reason == "unknown_code"

    inbound = new_uuid7()
    answer = await _resolve(db, vendor, "yes 4821 1 3", inbound)
    assert isinstance(answer, PromptAnswer)
    assert answer.answer == "YES 4821 1 3"
    signal = answer.signal
    assert isinstance(signal, ContractorResponse)
    assert (signal.response_id, signal.offer_id, signal.vendor_ref, signal.accepted) == (
        signal_id(inbound), str(offer_id), "pms:vendor:2001", True,
    )  # fmt: skip
    assert signal.proposed_windows == [
        TimeWindow(T0 + timedelta(days=1), T0 + timedelta(days=1, hours=4)),
        TimeWindow(T0 + timedelta(days=1, hours=8), T0 + timedelta(days=1, hours=12)),
    ]
    async with db.acquire() as conn:
        resolution = await conn.fetchval(
            "SELECT resolution FROM pending_prompts WHERE id = $1", prompt
        )
    assert resolution["by_inbound_id"] == str(inbound)
    assert resolution["outcome"] == "offer_accepted"

    # The code is now spent.
    again = await _resolve(db, vendor, "NO 4821")
    assert isinstance(again, Clarification)
    assert again.reason == "closed_code"


async def test_vendor_decline_and_completion(db: Database, seeded: Seeded) -> None:
    vendor = await _party(db, seeded, kind="vendor")
    request = await seed_request(db, seeded.portfolio_id, unit_ref="pms:unit:41")
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO vendor_offers (id, request_id, vendor_ref, round, code, offered_at, "
            "expires_at) VALUES ($1, $2, 'pms:vendor:2001', 1, '1111', $3, $4)",
            new_uuid7(), request, T0, T0 + timedelta(hours=2),
        )  # fmt: skip
    await seed_prompt(db, seeded.portfolio_id, vendor.id, kind="vendor_offer", code="1111",
                      request_id=request)  # fmt: skip
    await seed_prompt(db, seeded.portfolio_id, vendor.id, kind="completion_check", code="2222",
                      request_id=request)  # fmt: skip

    declined = await _resolve(db, vendor, "NO 1111 booked solid")
    assert isinstance(declined, PromptAnswer)
    assert isinstance(declined.signal, ContractorResponse)
    assert (declined.signal.accepted, declined.signal.note) == (False, "booked solid")

    done = await _resolve(db, vendor, "DONE 2222 replaced the trap")
    assert isinstance(done, PromptAnswer)
    assert isinstance(done.signal, CompletionReport)
    assert done.signal.by.kind == "vendor"
    assert done.signal.by.id == "pms:vendor:2001"
    assert done.signal.notes == "replaced the trap"


async def test_first_resolver_wins(db: Database, seeded: Seeded) -> None:
    party = await _party(db, seeded)
    prompt, _ = await seed_prompt(db, seeded.portfolio_id, party.id, kind="verification")
    resolver = PromptResolver()

    async def second_resolver() -> PromptAnswer | Clarification | None:
        async with db.transaction() as conn:
            return await resolver.resolve(
                conn, party=party, inbound_id=new_uuid7(), text="NO", received_at=T0
            )

    first_inbound = new_uuid7()
    async with db.transaction() as conn:
        first = await resolver.resolve(
            conn, party=party, inbound_id=first_inbound, text="YES", received_at=T0
        )
        assert isinstance(first, PromptAnswer)
        # The second resolver sees the prompt open (first is uncommitted) and blocks on the
        # row in its conditional UPDATE until the first commits.
        racer = asyncio.create_task(second_resolver())
        await asyncio.sleep(0.3)
        assert not racer.done()
    second = await racer
    assert isinstance(second, Clarification)
    assert second.reason == "already_resolved"
    async with db.acquire() as conn:
        resolution = await conn.fetchval(
            "SELECT resolution FROM pending_prompts WHERE id = $1", prompt
        )
    assert resolution["by_inbound_id"] == str(first_inbound)
    assert resolution["outcome"] == "verified_resolved"
