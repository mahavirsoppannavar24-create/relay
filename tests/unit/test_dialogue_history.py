from __future__ import annotations

import pytest

from relay.dialogue.types import (
    HistoryInvalid,
    Message,
    TextPart,
    ToolResultPart,
    ToolUsePart,
    validate_history,
)


def _tool_round() -> list[Message]:
    return [
        Message.user_text("my sink is leaking"),
        Message("assistant", (TextPart("Let me file that."), ToolUsePart("t1", "report", {}))),
        Message("user", (ToolResultPart("t1", "filed"),)),
        Message.assistant_text("Done, it is filed."),
    ]


def test_valid_history() -> None:
    validate_history([])
    validate_history(_tool_round())


def test_must_start_with_user() -> None:
    with pytest.raises(HistoryInvalid, match="start with a user"):
        validate_history([Message.assistant_text("hi")])


def test_roles_alternate() -> None:
    with pytest.raises(HistoryInvalid, match="consecutive user"):
        validate_history([Message.user_text("a"), Message.user_text("b")])


def test_tool_use_needs_result() -> None:
    history = _tool_round()[:2]
    with pytest.raises(HistoryInvalid, match="unanswered"):
        validate_history(history)
    with pytest.raises(HistoryInvalid, match="do not answer"):
        validate_history([*history, Message.user_text("hello?")])


def test_results_precede_text() -> None:
    history = _tool_round()[:2]
    bad = Message("user", (TextPart("also"), ToolResultPart("t1", "filed")))
    with pytest.raises(HistoryInvalid, match="precede"):
        validate_history([*history, bad])
