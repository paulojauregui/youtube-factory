"""Deterministic, lossless narration chunking for TTS synthesis.

This module splits script narration into sentence and clause sized chunks that
respect a hard maximum character budget. Chunking is deterministic (identical
input always yields identical output) and lossless (whitespace-collapsed
characters are never dropped or reordered).

The pipeline is deliberately layered so each stage can be reasoned about in
isolation:

1. Sentences are split on terminal punctuation.
2. Overlong sentences are split into clauses on clause delimiters.
3. Clauses are greedily packed up to the character budget.
4. Overlong packed clauses are wrapped on word boundaries.
5. Words longer than the budget are hard sliced.

Invariants are asserted after chunking so a regression fails loudly instead of
silently truncating narration.

Pre-conditions:
    Callers supply narration text and a ``max_chars`` budget of at least 1.
    This module performs no I/O and keeps no cross-call state, so every
    function is deterministic and safe to call repeatedly or concurrently.

Post-conditions:
    Inputs are never mutated. Identical inputs always yield identical chunk
    sequences; otherwise a ``TTSDataError`` is raised instead of silently
    dropping, reordering, or truncating narration.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from yt_tts.config import MAX_SENTENCE_CHARS, ShortScriptPayload
from yt_tts.errors import TTSDataError

_SENTENCE_TERMINATOR_RE: re.Pattern[str] = re.compile(r"""([.!?]["')\]]*)\s+""")
_CLAUSE_DELIMITERS: frozenset[str] = frozenset({";", ":", ",", "\u2014"})
_DASH_DELIMITER: str = " - "

__all__ = ["TextChunk", "build_narration_chunks", "chunk_sentence_text"]


@dataclass(frozen=True)
class TextChunk:
    """One deterministic synthesis chunk with its global and per-scene positions.

    Pre-conditions:
        index, scene_number, and sentence_index_in_scene are non-negative integers
        produced by the deterministic chunker; text is a non-empty stripped utterance.

    Post-conditions:
        Immutable value object whose fields are stable for the entire run, so it can
        be hashed, compared, and reused as a timing key across stages.

    Attributes:
        index: Zero-based position of the chunk across the whole script.
        scene_number: Scene number the chunk originated from.
        sentence_index_in_scene: Zero-based index of the chunk within its
            scene, restarting at zero for every scene.
        text: The chunk text, already stripped of surrounding whitespace.
    """

    index: int
    scene_number: int
    sentence_index_in_scene: int
    text: str


def _split_into_clauses(sentence: str) -> list[str]:
    """Split a sentence into clauses at delimiter boundaries.

    Pre-conditions:
        sentence: Any string; delimiters are recognised only as themselves
            (``;``, ``:``, ``,``, em dash) or as the spaced dash delimiter.

    Post-conditions:
        Returns clauses with surrounding whitespace stripped and each retained
        delimiter appended to the clause that precedes it. Delimiters that only
        adjoined whitespace stay attached to the following clause, so joining
        the results reintroduces no lost characters beyond whitespace.
    """
    clauses: list[str] = []
    buffer: list[str] = []
    position = 0
    while position < len(sentence):
        delimiter: str | None = None
        if sentence[position] in _CLAUSE_DELIMITERS:
            delimiter = sentence[position]
        elif sentence.startswith(_DASH_DELIMITER, position):
            delimiter = _DASH_DELIMITER

        if delimiter is None:
            buffer.append(sentence[position])
            position += 1
            continue

        if "".join(buffer).strip():
            buffer.append(delimiter)
            clauses.append("".join(buffer).strip())
            buffer = []
        else:
            buffer.append(delimiter)
        position += len(delimiter)

    tail = "".join(buffer).strip()
    if tail:
        clauses.append(tail)
    return clauses


def _pack_clauses(clauses: list[str], max_chars: int) -> list[str]:
    """Greedily join adjacent clauses while they fit the character budget.

    Pre-conditions:
        clauses: Clause strings in narration order, empty strings allowed.
        max_chars: Maximum length of a packed item; must be >= 1.

    Post-conditions:
        Returns packed items in narration order, separated by single spaces in
        the joined reconstruction. A new item starts only when the pending item
        is non-empty and the candidate would exceed ``max_chars``; therefore an
        oversized single clause is returned unsplit for later stages to handle.
    """
    packed: list[str] = []
    current = ""
    for clause in clauses:
        candidate = f"{current} {clause}".strip() if current else clause
        if current and len(candidate) > max_chars:
            packed.append(current)
            current = clause
        else:
            current = candidate
    if current:
        packed.append(current)
    return packed


def _wrap_words(piece: str, max_chars: int) -> list[str]:
    """Greedily wrap a piece of text on word boundaries.

    Pre-conditions:
        piece: Text to wrap; runs of spaces are treated as a single separator.
        max_chars: Maximum length of a wrapped line; must be >= 1.

    Post-conditions:
        Returns non-empty lines in reading order, joined by single spaces in
        the reconstruction. A new line starts only when the pending line is
        non-empty and the candidate would exceed ``max_chars``, so a single
        oversized word is returned as-is for hard slicing.
    """
    lines: list[str] = []
    current = ""
    for word in piece.split(" "):
        if not word:
            continue
        candidate = f"{current} {word}" if current else word
        if current and len(candidate) > max_chars:
            lines.append(current)
            current = word
        else:
            current = candidate
    if current:
        lines.append(current)
    return lines


def _hard_slice(token: str, max_chars: int) -> list[str]:
    """Slice an unsplittable token into fixed length pieces.

    Pre-conditions:
        token: The token to slice; no whitespace handling is applied.
        max_chars: Slice width; must be >= 1.

    Post-conditions:
        Returns pieces whose concatenation equals ``token`` exactly and whose
        lengths are all <= ``max_chars``.
    """
    return [token[start : start + max_chars] for start in range(0, len(token), max_chars)]


def _chunk_long_sentence(sentence: str, max_chars: int) -> list[str]:
    """Reduce one overlong sentence to chunks within the character budget.

    Pre-conditions:
        sentence: A whitespace-collapsed sentence longer than ``max_chars``.
        max_chars: Maximum chunk length; must be >= 1.

    Post-conditions:
        Returns non-empty, whitespace-stripped chunks in narration order, each
        of length <= ``max_chars``, via clause packing, word wrapping, and hard
        slicing as a last resort.
    """
    chunks: list[str] = []
    for clause in _pack_clauses(_split_into_clauses(sentence), max_chars):
        for line in _wrap_words(clause, max_chars):
            if len(line) <= max_chars:
                chunks.append(line)
            else:
                chunks.extend(_hard_slice(line, max_chars))
    return [chunk for chunk in (item.strip() for item in chunks) if chunk]


def _assert_chunk_invariants(collapsed: str, chunks: list[str], max_chars: int) -> None:
    """Validate that chunks are lossless, non-empty, and budget compliant.

    Pre-conditions:
        collapsed: The whitespace-collapsed source text the chunks came from.
        chunks: Candidate chunks; order is significant.
        max_chars: Maximum allowed chunk length; must be >= 1.

    Post-conditions:
        Returns ``None`` when every invariant holds, otherwise raises
        ``TTSDataError`` for character loss or reordering, empty chunks, or
        chunks exceeding ``max_chars``.
    """
    if "".join("".join(chunks).split()) != "".join(collapsed.split()):
        raise TTSDataError("narration chunking lost or reordered characters")
    for chunk in chunks:
        if not chunk.strip():
            raise TTSDataError("narration chunking produced an empty chunk")
        if len(chunk) > max_chars:
            raise TTSDataError("narration chunking exceeded max_chars")


def _split_sentences(collapsed: str) -> list[str]:
    """Split collapsed text into sentences, keeping terminal punctuation.

    Pre-conditions:
        collapsed: Whitespace-collapsed text; no assumptions about sentence
            count or trailing punctuation.

    Post-conditions:
        Returns non-empty sentences in order, each keeping its closing quote or
        bracket plus terminal punctuation. Any unterminated trailing text is
        returned as the final sentence.
    """
    sentences: list[str] = []
    parts = _SENTENCE_TERMINATOR_RE.split(collapsed)
    for position in range(0, len(parts) - 1, 2):
        sentence = (parts[position] + (parts[position + 1] or "")).strip()
        if sentence:
            sentences.append(sentence)
    tail = parts[-1].strip()
    if tail:
        sentences.append(tail)
    return sentences


def chunk_sentence_text(text: str, max_chars: int = MAX_SENTENCE_CHARS) -> list[str]:
    """Chunk narration text into budget compliant pieces.

    Pre-conditions:
        text: Raw narration; arbitrary whitespace is collapsed to single
            spaces before chunking.
        max_chars: Maximum chunk length; must be >= 1.

    Post-conditions:
        Returns an empty list for blank text, otherwise non-empty chunks in
        narration order, each of length <= ``max_chars``, preserving the
        whitespace-collapsed characters of ``text``. Raises ``TTSDataError`` if
        ``max_chars`` is invalid or an invariant is violated.
    """
    if max_chars < 1:
        raise TTSDataError("max_chars must be >= 1")

    collapsed = " ".join(text.split())
    if not collapsed:
        return []

    chunks: list[str] = []
    for sentence in _split_sentences(collapsed):
        if len(sentence) <= max_chars:
            chunks.append(sentence)
        else:
            chunks.extend(_chunk_long_sentence(sentence, max_chars))

    _assert_chunk_invariants(collapsed, chunks, max_chars)
    return chunks


def build_narration_chunks(
    script: ShortScriptPayload,
    max_chars: int = MAX_SENTENCE_CHARS,
) -> list[TextChunk]:
    """Build ordered, indexed narration chunks for an entire script.

    Pre-conditions:
        script: A script payload whose scenes carry narration; scenes are
            processed in ascending ``scene_number`` order regardless of the
            order they appear in ``script.scenes``.
        max_chars: Maximum chunk length; must be >= 1.

    Post-conditions:
        Returns frozen :class:`TextChunk` values with a script-wide continuous
        ``index`` and a per-scene ``sentence_index_in_scene``, each holding a
        chunk of length <= ``max_chars``. Raises ``TTSDataError`` if the script
        yields no chunks or if chunking violates an invariant.
    """
    chunks: list[TextChunk] = []
    global_index = 0
    for scene in sorted(script.scenes, key=lambda item: item.scene_number):
        for local_index, text in enumerate(chunk_sentence_text(scene.narration, max_chars)):
            chunks.append(
                TextChunk(
                    index=global_index,
                    scene_number=scene.scene_number,
                    sentence_index_in_scene=local_index,
                    text=text,
                )
            )
            global_index += 1

    if not chunks:
        raise TTSDataError("script produced no narration chunks")
    return chunks
