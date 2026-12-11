"""Clause chunking of streamed LLM text for TTS.

Chunks are contiguous slices of the input: their concatenation is exactly the text received,
which keeps TTS text offsets (and therefore spoken-truth reconciliation) aligned with the
generated text. A boundary is clause punctuation (optionally followed by closing quotes or
brackets) followed by whitespace; requiring the whitespace means "3.50" or "e.g." mid-token
never splits, at the cost of holding the final clause until the stream ends.
"""

from __future__ import annotations

import re

from relay.realtime.contracts import ChunkingConfig

_BOUNDARY = re.compile(r"[.,;:!?]+[\"')\]]*\s+")
_SPACE = re.compile(r"\s+")


class ClauseChunker:
    def __init__(self, cfg: ChunkingConfig) -> None:
        self._cfg = cfg
        self._buf = ""
        self._emitted = False

    def push(self, text: str) -> list[str]:
        self._buf += text
        out: list[str] = []
        while (chunk := self._take()) is not None:
            out.append(chunk)
        return out

    def flush(self) -> str | None:
        rest, self._buf = self._buf, ""
        return rest or None

    def _take(self) -> str | None:
        minimum = self._cfg.min_chunk_chars if self._emitted else self._cfg.first_chunk_min_chars
        cut: int | None = None
        for match in _BOUNDARY.finditer(self._buf):
            if match.start() + 1 >= minimum:
                cut = match.end()
                break
        if cut is None and len(self._buf) > self._cfg.max_chunk_chars:
            space = _SPACE.search(self._buf, self._cfg.max_chunk_chars)
            if space is not None:
                cut = space.end()
        if cut is None:
            return None
        chunk, self._buf = self._buf[:cut], self._buf[cut:]
        self._emitted = True
        return chunk
