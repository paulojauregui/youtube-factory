"""Word error rate (WER) scoring for alignment quality gating.

This module normalises reference and hypothesis transcripts, folds spoken
numbers and four-digit spoken years into their digit form, and attributes
Levenshtein edit operations to substitutions, deletions and insertions so a
:class:`~yt_aligner.models.WERReport` can be produced.

Contract for the module:
    Pre-conditions:
        Callers supply plain ``str`` transcripts; no network, filesystem or
        media decoding access is required by this module.
    Post-conditions:
        All public helpers are pure functions of their inputs and raise
        :class:`~yt_aligner.errors.AlignerDataError` for unusable inputs.
"""

from __future__ import annotations

import re
from typing import NamedTuple

from yt_aligner.errors import DEFAULT_WER_THRESHOLD, AlignerDataError
from yt_aligner.models import WERReport

_WER_TOKEN_RE: re.Pattern[str] = re.compile(r"[a-z0-9]+(?:'[a-z0-9]+)*")
_UNIT_WORDS: dict[str, int] = {
    "zero": 0,
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
}
_TEEN_WORDS: dict[str, int] = {
    "ten": 10,
    "eleven": 11,
    "twelve": 12,
    "thirteen": 13,
    "fourteen": 14,
    "fifteen": 15,
    "sixteen": 16,
    "seventeen": 17,
    "eighteen": 18,
    "nineteen": 19,
}
_TENS_WORDS: dict[str, int] = {
    "twenty": 20,
    "thirty": 30,
    "forty": 40,
    "fifty": 50,
    "sixty": 60,
    "seventy": 70,
    "eighty": 80,
    "ninety": 90,
}
_SCALE_WORDS: dict[str, int] = {
    "billion": 1_000_000_000,
    "million": 1_000_000,
    "thousand": 1_000,
}


class _EditOps(NamedTuple):
    """Aggregated Levenshtein edit operations.

    Pre-conditions:
        Instances are produced only by :func:`_levenshtein_ops` from an
        alignment between two token lists.
    Post-conditions:
        ``total == substitutions + deletions + insertions`` and every field is
        a non-negative ``int``.
    """

    total: int
    substitutions: int
    deletions: int
    insertions: int


def _levenshtein_ops(reference: list[str], hypothesis: list[str]) -> _EditOps:
    """Compute edit distance plus a deterministic operation attribution.

    Pre-conditions:
        ``reference`` and ``hypothesis`` are token lists (possibly empty) that
        must not be mutated by this function.
    Post-conditions:
        The returned :class:`_EditOps` reports the optimal Levenshtein cost at
        ``total``, with attribution resolved by the preference order
        substitution, then deletion, then insertion on ties. The operation
        counts sum to ``total``.
    """

    rows = len(reference) + 1
    cols = len(hypothesis) + 1
    cost = [[0] * cols for _ in range(rows)]
    subs = [[0] * cols for _ in range(rows)]
    dels = [[0] * cols for _ in range(rows)]
    inss = [[0] * cols for _ in range(rows)]

    for row in range(rows):
        cost[row][0] = row
        dels[row][0] = row
    for col in range(cols):
        cost[0][col] = col
        inss[0][col] = col

    for row in range(1, rows):
        ref_token = reference[row - 1]
        for col in range(1, cols):
            if ref_token == hypothesis[col - 1]:
                cost[row][col] = cost[row - 1][col - 1]
                subs[row][col] = subs[row - 1][col - 1]
                dels[row][col] = dels[row - 1][col - 1]
                inss[row][col] = inss[row - 1][col - 1]
                continue

            deletion = cost[row - 1][col] + 1
            insertion = cost[row][col - 1] + 1
            substitution = cost[row - 1][col - 1] + 1
            best = min(deletion, insertion, substitution)
            cost[row][col] = best

            if best == substitution:
                subs[row][col] = subs[row - 1][col - 1] + 1
                dels[row][col] = dels[row - 1][col - 1]
                inss[row][col] = inss[row - 1][col - 1]
            elif best == deletion:
                subs[row][col] = subs[row - 1][col]
                dels[row][col] = dels[row - 1][col] + 1
                inss[row][col] = inss[row - 1][col]
            else:
                subs[row][col] = subs[row][col - 1]
                dels[row][col] = dels[row][col - 1]
                inss[row][col] = inss[row][col - 1] + 1

    return _EditOps(
        total=cost[-1][-1],
        substitutions=subs[-1][-1],
        deletions=dels[-1][-1],
        insertions=inss[-1][-1],
    )


def _parse_two_digit_word(tokens: list[str], idx: int) -> tuple[int, int] | None:
    """Parse a zero..ninety word run starting at ``idx``.

    Pre-conditions:
        ``tokens`` is a lower-cased token list and ``idx`` is a candidate start
        position (it may be out of range, which is handled).
    Post-conditions:
        Returns ``(value, next_index)`` with ``0 <= value <= 99`` when a unit,
        teen, or tens (optionally followed by a non-zero unit) word is matched;
        otherwise ``None``. ``next_index`` is always strictly greater than
        ``idx`` on success.
    """

    if idx >= len(tokens):
        return None
    tok = tokens[idx]
    if tok in _UNIT_WORDS:
        return _UNIT_WORDS[tok], idx + 1
    if tok in _TEEN_WORDS:
        return _TEEN_WORDS[tok], idx + 1
    if tok in _TENS_WORDS:
        val = _TENS_WORDS[tok]
        next_idx = idx + 1
        if (
            next_idx < len(tokens)
            and tokens[next_idx] in _UNIT_WORDS
            and _UNIT_WORDS[tokens[next_idx]] > 0
        ):
            val += _UNIT_WORDS[tokens[next_idx]]
            next_idx += 1
        return val, next_idx
    return None


def _parse_under_thousand(tokens: list[str], idx: int) -> tuple[int, int] | None:
    """Parse a cardinal value below one thousand starting at ``idx``.

    Pre-conditions:
        ``tokens`` is a lower-cased token list and ``idx`` is a candidate start
        position.
    Post-conditions:
        Returns ``(value, next_index)`` with ``0 <= value < 1000`` when a
        hundreds run (with optional ``and`` and trailing two-digit tail) is
        matched; otherwise ``None``. On success ``next_index > idx``.
    """

    head = _parse_two_digit_word(tokens, idx)
    if head is None:
        return None
    val, next_idx = head
    if next_idx < len(tokens) and tokens[next_idx] == "hundred" and 1 <= val <= 99:
        val *= 100
        next_idx += 1
        tail_idx = next_idx
        if tail_idx < len(tokens) and tokens[tail_idx] == "and":
            tail_idx += 1
            tail = _parse_two_digit_word(tokens, tail_idx)
            if tail is not None and tail[0] > 0:
                return val + tail[0], tail[1]
            return val, next_idx
        tail = _parse_two_digit_word(tokens, next_idx)
        if tail is not None and tail[0] > 0:
            return val + tail[0], tail[1]
    return val, next_idx


def _parse_cardinal_number(tokens: list[str], idx: int) -> tuple[int, int] | None:
    """Parse a spoken cardinal number (with scales) starting at ``idx``.

    Pre-conditions:
        ``tokens`` is a lower-cased token list and ``idx`` is a candidate start
        position.
    Post-conditions:
        Returns ``(value, next_index)`` where ``value`` is a non-negative
        integer consuming contiguous scale words (thousand, million, billion)
        in strictly decreasing order, or ``None`` when no number is present.
        Successful parses always advance the index.
    """

    chunk = _parse_under_thousand(tokens, idx)
    if chunk is None:
        return None
    val, next_idx = chunk
    if next_idx >= len(tokens) or tokens[next_idx] not in _SCALE_WORDS:
        return val, next_idx

    total = 0
    prev_scale = 10_000_000_000
    cur_val = val
    pos = next_idx
    while pos < len(tokens) and tokens[pos] in _SCALE_WORDS:
        scale = _SCALE_WORDS[tokens[pos]]
        if scale >= prev_scale or cur_val == 0:
            break
        total += cur_val * scale
        prev_scale = scale
        pos += 1
        if pos >= len(tokens):
            return total, pos
        rem_pos = pos
        had_and = False
        if tokens[rem_pos] == "and":
            had_and = True
            rem_pos += 1
        rem = _parse_under_thousand(tokens, rem_pos)
        if rem is None:
            return total, pos
        if had_and and rem[0] >= 100:
            return total, pos
        cur_val, pos = rem
        if pos < len(tokens) and tokens[pos] in _SCALE_WORDS:
            continue
        return total + cur_val, pos
    return total + cur_val, pos


def _parse_spoken_year(tokens: list[str], idx: int) -> tuple[int, int] | None:
    """Parse a four-digit spoken year starting at ``idx``.

    Pre-conditions:
        ``tokens`` is a lower-cased token list and ``idx`` is a candidate start
        position for a century word (teen form other than ``ten``, or
        ``twenty``).
    Post-conditions:
        Returns ``(year, next_index)`` for forms such as ``nineteen eighty
        four`` or ``twenty oh nine``; otherwise ``None``. A run that continues
        into a scale or ``hundred`` word is rejected so cardinals stay
        cardinals, and ``next_index > idx`` on success.
    """

    if idx >= len(tokens):
        return None
    tok = tokens[idx]
    century: int | None = None
    if tok in _TEEN_WORDS and tok != "ten":
        century = _TEEN_WORDS[tok]
    elif tok == "twenty":
        century = 20
    if century is None or idx + 1 >= len(tokens):
        return None
    nxt = tokens[idx + 1]
    if nxt in _SCALE_WORDS or nxt == "hundred":
        return None
    if nxt in {"oh", "o"} and idx + 2 < len(tokens) and tokens[idx + 2] in _UNIT_WORDS:
        unit = _UNIT_WORDS[tokens[idx + 2]]
        if 1 <= unit <= 9:
            return century * 100 + unit, idx + 3
        return None
    tail = _parse_two_digit_word(tokens, idx + 1)
    if tail is None or tail[0] < 10:
        return None
    tail_val, end_idx = tail
    if end_idx < len(tokens) and (
        tokens[end_idx] in _SCALE_WORDS or tokens[end_idx] == "hundred"
    ):
        return None
    return century * 100 + tail_val, end_idx


def _normalize_number_tokens(tokens: list[str]) -> list[str]:
    """Fold spoken numbers and years into digit tokens.

    Pre-conditions:
        ``tokens`` is a lower-cased token list produced by the WER tokenizer;
        it must not be mutated.
    Post-conditions:
        Returns a new list of equal or smaller length in which every matched
        spoken year or cardinal run is replaced by its decimal string, and all
        unmatched tokens are preserved verbatim in their original order.
    """

    out: list[str] = []
    idx = 0
    while idx < len(tokens):
        year = _parse_spoken_year(tokens, idx)
        if year is not None:
            year_val, next_idx = year
            out.append(str(year_val))
            idx = next_idx
            continue
        number = _parse_cardinal_number(tokens, idx)
        if number is not None:
            num_val, next_idx = number
            out.append(str(num_val))
            idx = next_idx
            continue
        out.append(tokens[idx])
        idx += 1
    return out


def normalize_wer_tokens(text: str) -> list[str]:
    """Tokenise ``text`` for WER comparison and normalise numbers.

    Pre-conditions:
        ``text`` is a decoded ``str`` transcript; no encoding assumptions are
        made beyond Unicode case folding via ``str.lower``.
    Post-conditions:
        Returns a lower-cased word token list containing only
        ``[a-z0-9]`` runs with optional embedded apostrophes, with spoken
        numbers and spoken years folded to digit tokens.
    """

    return _normalize_number_tokens(_WER_TOKEN_RE.findall(text.lower()))


def compute_wer(
    reference: str,
    hypothesis: str,
    model: str,
    threshold: float = DEFAULT_WER_THRESHOLD,
) -> WERReport:
    """Score ``hypothesis`` against ``reference`` and build a WER report.

    Pre-conditions:
        ``reference`` and ``hypothesis`` are decoded transcripts, ``model`` is
        the identifier of the transcribing model, and ``threshold >= 0.0``.
        ``reference`` must contain at least one word token.
    Post-conditions:
        Returns a :class:`~yt_aligner.models.WERReport` whose ``wer`` is the
        edit-operation count divided by the reference token count rounded to
        six decimals, ``flagged`` is true exactly when ``wer > threshold``, and
        ``flag_reason`` is a human-readable string if and only if flagged.
        Raises :class:`~yt_aligner.errors.AlignerDataError` when the threshold
        is negative or the reference yields no tokens.
    """

    if threshold < 0.0:
        raise AlignerDataError(f"wer threshold must be >= 0.0, got {threshold}")
    ref_tokens = normalize_wer_tokens(reference)
    hyp_tokens = normalize_wer_tokens(hypothesis)
    if not ref_tokens:
        raise AlignerDataError("reference text contains no word tokens to score against")

    ops = _levenshtein_ops(ref_tokens, hyp_tokens)
    wer = round((ops.substitutions + ops.deletions + ops.insertions) / len(ref_tokens), 6)
    flagged = wer > threshold
    flag_reason = f"WER {wer:.4f} exceeds threshold {threshold:.4f}" if flagged else None

    return WERReport(
        schema_version=1,
        model=model,
        reference_word_count=len(ref_tokens),
        hypothesis_word_count=len(hyp_tokens),
        substitutions=ops.substitutions,
        deletions=ops.deletions,
        insertions=ops.insertions,
        wer=wer,
        threshold=threshold,
        flagged=flagged,
        flag_reason=flag_reason,
        reference_text=reference,
        hypothesis_text=hypothesis,
    )
