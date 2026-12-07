"""Deterministic reconciliation of CTC word rows onto script tokens.

Single pure entry point that maps ``whisperx``-style word dictionaries back onto
the exact whitespace tokens of the script (casing, symbols and punctuation are
preserved verbatim), linearly interpolates the spans the aligner failed to
resolve, and emits monotonic, in-bounds :class:`WordTiming` records. No ``av``
or ``pyannote`` symbols are imported anywhere in this module.
"""

from __future__ import annotations

import math
import re
from collections import deque
from collections.abc import Sequence
from typing import Any, Final, NamedTuple

from yt_aligner.aligner import AlignerDataError, AlignmentSegment
from yt_aligner.ass_writer import WordTiming

MIN_GAP_SEC: Final[float] = 1e-3
_DEFAULT_SCORE: Final[float] = 1.0
_MATCH_LOOKAHEAD: Final[int] = 4
_TOKEN_NOISE_RE: Final[re.Pattern[str]] = re.compile(r"[^\w']+", re.UNICODE)


class _TokenSpan(NamedTuple):
    """Mutable-free candidate interval for one script token."""

    start: float
    end: float
    score: float
    interpolated: bool


def _finite_float(value: Any) -> float | None:
    """Return ``value`` as a finite float.

    Pre-conditions:
        ``value`` is any JSON-ish scalar; booleans are rejected explicitly.
    Post-conditions:
        Returns the float form of ``int``/``float`` inputs that are finite and
        ``None`` for missing, boolean, non-numeric, NaN or infinite inputs.
    """

    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _normalize_token(text: str) -> str:
    """Return the matching key of ``text`` used only for candidate lookup.

    Pre-conditions:
        ``text`` is a raw word or script token.
    Post-conditions:
        Returns a casefolded, punctuation-stripped key. The emitted token is
        never derived from this value and therefore keeps its exact spelling.
    """

    return _TOKEN_NOISE_RE.sub("", text).casefold()


def _scene_key(row: dict[str, Any]) -> int | None:
    """Return the integer ``scene_number`` of ``row`` or ``None`` when absent.

    Pre-conditions:
        ``row`` is an aligned word dictionary.
    Post-conditions:
        Returns the integral scene tag as ``int``, or ``None`` when the field is
        missing, boolean, non-numeric or fractional.
    """

    number = _finite_float(row.get("scene_number"))
    if number is None or not number.is_integer():
        return None
    return int(number)


def _resolved_span(row: dict[str, Any]) -> _TokenSpan | None:
    """Build a resolved span from ``row`` or ``None`` when its timing is invalid.

    Pre-conditions:
        ``row`` is an aligned word dictionary potentially holding ``start``,
        ``end`` and ``score`` fields.
    Post-conditions:
        Returns ``None`` unless ``start``/``end`` are finite non-boolean numbers
        with ``end > start``; ``score`` is clamped to ``[0.0, 1.0]`` and
        defaults to ``1.0`` when missing or invalid.
    """

    start = _finite_float(row.get("start"))
    end = _finite_float(row.get("end"))
    if start is None or end is None or end <= start:
        return None
    score = _finite_float(row.get("score"))
    return _TokenSpan(
        start=max(0.0, start),
        end=end,
        score=_DEFAULT_SCORE if score is None else min(1.0, max(0.0, score)),
        interpolated=False,
    )


def _build_pools(
    segments: Sequence[AlignmentSegment],
    aligned_words: Sequence[dict[str, Any]],
) -> list[deque[dict[str, Any]]]:
    """Return one consumption queue per segment for ``aligned_words``.

    Pre-conditions:
        ``segments`` is the ordered timeline and ``aligned_words`` is the flat
        list of aligned rows in document order.
    Post-conditions:
        When every row carries ``scene_number`` each segment draws from the
        queue of its own scene; otherwise all segments share one queue so rows
        are consumed strictly sequentially. The shared queue keeps a global
        cursor, so a row is never handed to two segments.
    """

    rows: list[dict[str, Any]] = [row for row in aligned_words if isinstance(row, dict)]
    scene_keys = [_scene_key(row) for row in rows]
    if rows and all(key is not None for key in scene_keys):
        queues: dict[int, deque[dict[str, Any]]] = {}
        for row, key in zip(rows, scene_keys, strict=True):
            if key is not None:
                queues.setdefault(key, deque()).append(row)
        return [queues.get(segment.scene_number, deque()) for segment in segments]
    shared: deque[dict[str, Any]] = deque(rows)
    return [shared for _ in segments]


def _match_segment_tokens(
    tokens: Sequence[str],
    pool: deque[dict[str, Any]],
) -> list[_TokenSpan | None]:
    """Match ``tokens`` against the head of ``pool`` in order.

    Pre-conditions:
        ``tokens`` are the whitespace tokens of one segment and ``pool`` holds
        the rows still available to that segment.
    Post-conditions:
        Returns one entry per token: the resolved span of the row whose
        normalised ``word`` matches, or ``None`` when no row matches within the
        bounded lookahead. Matched rows and any skipped stragglers are consumed
        so later tokens cannot reuse them.
    """

    spans: list[_TokenSpan | None] = []
    for token in tokens:
        target = _normalize_token(token)
        match_index: int | None = None
        if target:
            for offset in range(min(_MATCH_LOOKAHEAD, len(pool))):
                candidate = pool[offset].get("word")
                if isinstance(candidate, str) and _normalize_token(candidate) == target:
                    match_index = offset
                    break
        if match_index is None:
            spans.append(None)
            continue
        row: dict[str, Any] | None = None
        for _ in range(match_index + 1):
            row = pool.popleft()
        spans.append(None if row is None else _resolved_span(row))
    return spans


def _fill_gaps(spans: list[_TokenSpan | None], segment: AlignmentSegment) -> list[_TokenSpan]:
    """Interpolate every unresolved span of ``segment`` deterministically.

    Pre-conditions:
        ``spans`` is aligned one-to-one with the segment tokens, in order.
    Post-conditions:
        Returns a span per token; each run of ``None`` is split evenly between
        the previous resolved end (or the segment start) and the next resolved
        start (or the segment end), flagged ``interpolated=True`` with a
        ``score`` of ``0.0``.
    """

    filled: list[_TokenSpan] = []
    index = 0
    total = len(spans)
    while index < total:
        current = spans[index]
        if current is not None:
            filled.append(current)
            index += 1
            continue
        following = index
        while following < total and spans[following] is None:
            following += 1
        anchor = spans[following] if following < total else None
        left = filled[-1].end if filled else segment.start
        right = anchor.start if anchor is not None else segment.end
        count = following - index
        width = right - left
        for step in range(count):
            if width > MIN_GAP_SEC:
                start = left + width * step / (count + 1)
                end = left + width * (step + 1) / (count + 1)
            else:
                start = left + MIN_GAP_SEC * step
                end = start + MIN_GAP_SEC
            filled.append(_TokenSpan(start=start, end=end, score=0.0, interpolated=True))
        index = following
    return filled


def _uniform_grid(spans: Sequence[_TokenSpan], audio_duration_sec: float) -> list[_TokenSpan]:
    """Redistribute ``spans`` evenly over ``[0.0, audio_duration_sec]``.

    Pre-conditions:
        ``spans`` is non-empty and ``audio_duration_sec`` is finite and positive.
    Post-conditions:
        Returns strictly increasing, contiguous intervals covering the whole
        asset while keeping each token's ``score`` and ``interpolated`` flag;
        used only when local nudging cannot free enough room near the tail.
    """

    total = len(spans)
    grid: list[_TokenSpan] = []
    for position, span in enumerate(spans):
        start = audio_duration_sec * position / total
        end = audio_duration_sec * (position + 1) / total
        if end <= start:
            end = min(math.nextafter(start, math.inf), audio_duration_sec)
        grid.append(_TokenSpan(start=start, end=end, score=span.score, interpolated=True))
    return grid


def _enforce_bounds(spans: Sequence[_TokenSpan], audio_duration_sec: float) -> list[_TokenSpan]:
    """Clamp and order ``spans`` inside the asset timeline.

    Pre-conditions:
        ``spans`` is non-empty in transcript order and ``audio_duration_sec`` is
        finite and positive.
    Post-conditions:
        Returns spans satisfying ``0.0 <= prev_end <= start < end <=`` the
        duration by clamping, carrying a monotonic cursor and nudging with the
        ``MIN_GAP_SEC`` minimal gap; a degenerate tail triggers a uniform
        redistribution instead of emitting overlapping words.
    """

    cursor = 0.0
    bounded: list[_TokenSpan] = []
    collapsed = False
    for span in spans:
        start = min(max(span.start, cursor), audio_duration_sec)
        end = min(max(span.end, start), audio_duration_sec)
        if end <= start:
            widened = min(start + MIN_GAP_SEC, audio_duration_sec)
            if widened > start:
                end = widened
            else:
                collapsed = True
        bounded.append(
            _TokenSpan(start=start, end=end, score=span.score, interpolated=span.interpolated)
        )
        cursor = end
    return _uniform_grid(bounded, audio_duration_sec) if collapsed else bounded


def reconcile_lexical_timings(
    segments: Sequence[AlignmentSegment],
    aligned_words: Sequence[dict[str, Any]],
    audio_duration_sec: float,
) -> list[WordTiming]:
    """Reconcile aligned CTC rows with the exact token stream of the script.

    Pre-conditions:
        ``segments`` is a non-empty ordered timeline, ``audio_duration_sec`` is
        finite and positive, and ``aligned_words`` holds optional
        ``word``/``start``/``end``/``score``/``scene_number`` rows.
    Post-conditions:
        Returns one :class:`WordTiming` per whitespace token in segment order,
        with the script text verbatim, sequential ``index`` values and monotonic
        intervals inside ``[0.0, audio_duration_sec]``; tokens lacking valid CTC
        timing are linearly interpolated (``interpolated=True``, ``score=0.0``).
        Raises :class:`AlignerDataError` for an empty timeline, a
        non-positive/non-finite duration or a script without any token.
    """

    if not segments:
        raise AlignerDataError("cannot reconcile lexical timings without alignment segments")
    if not math.isfinite(audio_duration_sec) or audio_duration_sec <= 0.0:
        raise AlignerDataError(
            f"audio_duration_sec must be finite and positive, got {audio_duration_sec!r}"
        )

    token_groups = [segment.text.split() for segment in segments]
    if not any(token_groups):
        raise AlignerDataError("alignment segments contain no lexical token to reconcile")

    pools = _build_pools(segments, aligned_words)
    spans: list[_TokenSpan] = []
    for tokens, segment, pool in zip(token_groups, segments, pools, strict=True):
        spans.extend(_fill_gaps(_match_segment_tokens(tokens, pool), segment))

    slots: list[tuple[int, str]] = [
        (segment.scene_number, token)
        for segment, tokens in zip(segments, token_groups, strict=True)
        for token in tokens
    ]
    return [
        WordTiming(
            index=index,
            scene_number=scene_number,
            word=token,
            start=span.start,
            end=span.end,
            score=span.score,
            interpolated=span.interpolated,
        )
        for index, ((scene_number, token), span) in enumerate(
            zip(slots, _enforce_bounds(spans, audio_duration_sec), strict=True)
        )
    ]
