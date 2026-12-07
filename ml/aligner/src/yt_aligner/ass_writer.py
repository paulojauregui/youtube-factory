"""Advanced SubStation Alpha subtitle construction helpers.

Value objects for word-level timings and brand styling, pure helpers for colour
conversion, timestamp formatting, text sanitisation and greedy word chunking,
plus the script renderer, 1080x1920 safe-zone validator and file writers.
"""

from __future__ import annotations

import math
import re
from collections.abc import Sequence
from pathlib import Path
from typing import Final

from pydantic import BaseModel, Field

PLAY_RES_X: int = 1080
PLAY_RES_Y: int = 1920
WRAP_STYLE: int = 2
ASS_ALIGNMENT: int = 2
MARGIN_L: int = 180
MARGIN_R: int = 180
MARGIN_V: int = 480
DEFAULT_FONT_SIZE: int = 64
OUTLINE_COLOUR: str = "&H0008080A"
BACK_COLOUR: str = "&H99000000"
OUTLINE_WIDTH: int = 4
SHADOW_DEPTH: int = 2
MAX_LINES_PER_EVENT: int = 2
MAX_CHARS_PER_LINE: int = 16
MAX_WORDS_PER_CHUNK: int = 4

_HEX_COLOUR_RE: Final[re.Pattern[str]] = re.compile(r"^#[0-9A-Fa-f]{6}$")
_REPLACED_BRACES: Final[tuple[str, ...]] = ("{", "}")
_REPLACED_TOKENS: Final[tuple[str, ...]] = ("\\N", "\\n", "\\r", "\\t")
_REPLACED_RAW: Final[tuple[str, ...]] = ("\n", "\r", "\t")


class WordTiming(BaseModel):
    """One transcript word together with its aligned time interval.

    Pre-conditions:
        ``start`` and ``end`` are seconds measured from the beginning of the
        audio asset with ``end >= start``; ``index`` is the zero-based position
        of the word in the transcript and ``scene_number`` identifies the scene
        owning the word.
    Post-conditions:
        The instance stores the supplied values verbatim; ``score`` defaults to
        ``1.0`` and ``interpolated`` defaults to ``False`` when omitted.
    """

    index: int
    scene_number: int
    word: str
    start: float
    end: float
    score: float = Field(default=1.0)
    interpolated: bool = Field(default=False)


class WordTimingsDocument(BaseModel):
    """Serialised word-level timing document for a single audio asset.

    Pre-conditions:
        ``words`` is ordered by ascending ``start`` and ``audio_duration_sec``
        matches the duration of the narrated audio the timings were aligned to.
    Post-conditions:
        ``schema_version``, ``language``, ``audio_duration_sec``, ``model`` and
        ``words`` are exposed unchanged, forming the canonical writer input.
    """

    schema_version: int = Field(default=1)
    language: str
    audio_duration_sec: float
    model: str
    words: list[WordTiming]


class BrandSubtitleStyle(BaseModel):
    """Brand-driven styling applied to a generated subtitle script.

    Pre-conditions:
        ``primary_color`` and ``active_word_color`` are ``#RRGGBB`` strings and
        ``font_size`` is a positive point size.
    Post-conditions:
        Colours stay in hexadecimal form; conversion to ASS ``&H`` notation is
        delegated to :func:`hex_to_ass_bgr`.
    """

    font_family: str
    primary_color: str
    active_word_color: str
    font_size: int = Field(default=DEFAULT_FONT_SIZE)


class SubtitleChunk(BaseModel):
    """A group of words rendered together as one subtitle event.

    Pre-conditions:
        Every index in ``lines`` is a valid position in ``words``, all words
        share one ``scene_number``, and the joined text of each line fits the
        configured per-line character budget.
    Post-conditions:
        ``words`` preserves display order and ``lines`` partitions those words
        into one or more display lines.
    """

    words: list[WordTiming]
    lines: list[list[int]]


def hex_to_ass_bgr(hex_color: str) -> str:
    """Convert a ``#RRGGBB`` colour into ASS blue-green-red notation.

    Pre-conditions:
        ``hex_color`` is a string matching ``^#[0-9A-Fa-f]{6}$``.
    Post-conditions:
        Returns ``&H00BBGGRR`` in upper case; raises :class:`ValueError` when
        ``hex_color`` is malformed.
    """

    if not _HEX_COLOUR_RE.match(hex_color):
        raise ValueError(f"invalid hex colour: {hex_color!r}")
    digits = hex_color[1:].upper()
    red = digits[0:2]
    green = digits[2:4]
    blue = digits[4:6]
    return f"&H00{blue}{green}{red}"


def format_ass_timestamp(seconds: float) -> str:
    """Format a duration in seconds as an ASS ``H:MM:SS.cc`` timestamp.

    Pre-conditions:
        ``seconds`` is a finite, non-negative number of seconds.
    Post-conditions:
        Returns ``H:MM:SS.cc`` derived from the value rounded to the nearest
        centisecond; raises :class:`ValueError` when ``seconds`` is negative,
        NaN or infinite.
    """

    if not math.isfinite(seconds) or seconds < 0.0:
        raise ValueError(f"invalid timestamp seconds: {seconds!r}")
    total_cs = round(seconds * 100)
    centiseconds = total_cs % 100
    total_seconds = total_cs // 100
    secs = total_seconds % 60
    total_minutes = total_seconds // 60
    minutes = total_minutes % 60
    hours = total_minutes // 60
    return f"{hours}:{minutes:02d}:{secs:02d}.{centiseconds:02d}"


def sanitize_ass_text(text: str) -> str:
    """Remove ASS override braces and line/whitespace control tokens.

    Pre-conditions:
        ``text`` is arbitrary display text that may contain ASS tag braces,
        backslash escapes or raw newline characters.
    Post-conditions:
        The result contains no ``{``, ``}``, ``\\N``, ``\\n``, ``\\r`` or
        ``\\t`` sequences and no leading, trailing or repeated whitespace.
    """

    cleaned = text
    for brace in _REPLACED_BRACES:
        cleaned = cleaned.replace(brace, " ")
    for token in _REPLACED_TOKENS:
        cleaned = cleaned.replace(token, " ")
    for raw in _REPLACED_RAW:
        cleaned = cleaned.replace(raw, " ")
    return " ".join(cleaned.split())


def _split_long_token(token: str, max_chars_per_line: int) -> list[str]:
    """Split an oversized token into fragments bounded by a character budget.

    Pre-conditions:
        ``token`` is a non-empty sanitised string longer than
        ``max_chars_per_line`` and ``max_chars_per_line >= 1``.
    Post-conditions:
        Returns the non-empty fragments whose concatenation is ``token``, each
        of length ``<= max_chars_per_line``; a hyphen is retained as the last
        character of a fragment when one falls inside the budget, otherwise a
        hard split is used.
    """

    pieces: list[str] = []
    remaining = token
    while len(remaining) > max_chars_per_line:
        cut = remaining.rfind("-", 0, max_chars_per_line)
        if cut < 0:
            cut = max_chars_per_line
        else:
            cut += 1
        pieces.append(remaining[:cut])
        remaining = remaining[cut:]
    if remaining:
        pieces.append(remaining)
    return pieces


def _subdivide_interval(word: WordTiming, piece_count: int) -> list[tuple[float, float]]:
    """Divide a word's time interval into equally sized sub-intervals.

    Pre-conditions:
        ``piece_count >= 1`` and ``word.end >= word.start``.
    Post-conditions:
        Returns ``piece_count`` adjacent ``(start, end)`` pairs of equal width
        whose union spans ``(word.start, word.end)``.
    """

    if piece_count <= 1:
        return [(word.start, word.end)]
    span = word.end - word.start
    return [
        (word.start + span * i / piece_count, word.start + span * (i + 1) / piece_count)
        for i in range(piece_count)
    ]


def _normalise_tokens(
    words: Sequence[WordTiming],
    max_chars_per_line: int,
) -> list[WordTiming]:
    """Sanitise words and split any token exceeding the line budget.

    Pre-conditions:
        ``words`` is an ordered sequence and ``max_chars_per_line >= 1``.
    Post-conditions:
        Returns sanitised :class:`WordTiming` copies in input order. Tokens
        sanitising to an empty string are dropped; tokens longer than
        ``max_chars_per_line`` become consecutive copies whose lengths are
        ``<= max_chars_per_line`` with proportionally subdivided intervals.
    """

    tokens: list[WordTiming] = []
    for word in words:
        clean = sanitize_ass_text(word.word)
        if not clean:
            continue
        if len(clean) <= max_chars_per_line:
            tokens.append(word.model_copy(update={"word": clean}))
            continue
        pieces = _split_long_token(clean, max_chars_per_line)
        intervals = _subdivide_interval(word, len(pieces))
        for piece, (start, end) in zip(pieces, intervals, strict=True):
            tokens.append(word.model_copy(update={"word": piece, "start": start, "end": end}))
    return tokens


def _build_chunks(
    scene_words: Sequence[WordTiming],
    max_words: int,
    max_lines: int,
    max_chars_per_line: int,
) -> list[SubtitleChunk]:
    """Pack one scene's words into subtitle chunks honouring every limit.

    Pre-conditions:
        All entries of ``scene_words`` share a single ``scene_number`` and
        ``max_words``, ``max_lines`` and ``max_chars_per_line`` are all
        greater than or equal to ``1``.
    Post-conditions:
        Returns non-empty chunks, each holding at most ``max_words`` tokens laid
        out on ``1..max_lines`` lines whose joined text length is
        ``<= max_chars_per_line``. ``lines`` indices are relative to the
        chunk's own ``words`` list and cover every word exactly once.
    """

    tokens = _normalise_tokens(scene_words, max_chars_per_line)
    chunks: list[SubtitleChunk] = []
    chunk_words: list[WordTiming] = []
    lines: list[list[int]] = []
    current: list[int] = []
    current_len = 0

    def close_chunk() -> None:
        nonlocal chunk_words, lines, current, current_len
        if current:
            lines.append(current)
        if chunk_words:
            chunks.append(SubtitleChunk(words=chunk_words, lines=lines))
        chunk_words = []
        lines = []
        current = []
        current_len = 0

    for token in tokens:
        token_len = len(token.word)
        if chunk_words and len(chunk_words) >= max_words:
            close_chunk()
        if current and current_len + 1 + token_len > max_chars_per_line:
            if len(lines) + 1 >= max_lines:
                close_chunk()
            else:
                lines.append(current)
                current = []
                current_len = 0
        current_len = current_len + 1 + token_len if current else token_len
        current.append(len(chunk_words))
        chunk_words.append(token)
    close_chunk()
    return chunks


def chunk_words_for_subtitles(
    words: Sequence[WordTiming],
    max_words: int = MAX_WORDS_PER_CHUNK,
    max_lines: int = MAX_LINES_PER_EVENT,
    max_chars_per_line: int = MAX_CHARS_PER_LINE,
) -> list[SubtitleChunk]:
    """Group words into subtitle chunks respecting scene and size limits.

    Pre-conditions:
        ``words`` is ordered by ascending ``start``; ``max_words >= 1``,
        ``max_lines >= 1`` and ``max_chars_per_line >= 1``.
    Post-conditions:
        Returns chunks whose words all share one ``scene_number``, never
        merging across a scene boundary. Each chunk holds at most
        ``max_words`` tokens on ``1..max_lines`` lines whose joined lengths are
        ``<= max_chars_per_line``. Words sanitising to an empty string are
        dropped and oversized words are split into proportional sub-tokens.
        Raises :class:`ValueError` when any limit is below ``1``.
    """

    if max_words < 1:
        raise ValueError(f"max_words must be >= 1, got {max_words}")
    if max_lines < 1:
        raise ValueError(f"max_lines must be >= 1, got {max_lines}")
    if max_chars_per_line < 1:
        raise ValueError(f"max_chars_per_line must be >= 1, got {max_chars_per_line}")

    chunks: list[SubtitleChunk] = []
    buffer: list[WordTiming] = []
    for word in words:
        if buffer and word.scene_number != buffer[-1].scene_number:
            chunks.extend(_build_chunks(buffer, max_words, max_lines, max_chars_per_line))
            buffer = []
        buffer.append(word)
    if buffer:
        chunks.extend(_build_chunks(buffer, max_words, max_lines, max_chars_per_line))
    return chunks


_SECTION_HEADER_RE: Final[re.Pattern[str]] = re.compile(r"^\[\s*(?P<name>[^\]]+?)\s*\]$")
_OVERRIDE_BLOCK_RE: Final[re.Pattern[str]] = re.compile(r"\{[^}]*\}")
_POS_TAG_RE: Final[re.Pattern[str]] = re.compile(r"\\pos(?![A-Za-z0-9])", re.IGNORECASE)
_MOVE_TAG_RE: Final[re.Pattern[str]] = re.compile(r"\\move(?![A-Za-z0-9])", re.IGNORECASE)
_ALIGN_TAG_RE: Final[re.Pattern[str]] = re.compile(r"\\an([0-9]+)", re.IGNORECASE)

_SCRIPT_INFO_SECTION: Final[str] = "script info"
_STYLES_SECTION: Final[str] = "v4+ styles"
_EVENTS_SECTION: Final[str] = "events"
_DEFAULT_STYLE_FORMAT: Final[tuple[str, ...]] = (
    "name",
    "fontname",
    "fontsize",
    "primarycolour",
    "secondarycolour",
    "outlinecolour",
    "backcolour",
    "bold",
    "italic",
    "underline",
    "strikeout",
    "scalex",
    "scaley",
    "spacing",
    "angle",
    "borderstyle",
    "outline",
    "shadow",
    "alignment",
    "marginl",
    "marginr",
    "marginv",
    "encoding",
)
_DEFAULT_EVENTS_FORMAT: Final[tuple[str, ...]] = (
    "layer",
    "start",
    "end",
    "style",
    "name",
    "marginl",
    "marginr",
    "marginv",
    "effect",
    "text",
)
_MARGIN_FLOORS: Final[tuple[tuple[str, int], ...]] = (
    ("marginl", MARGIN_L),
    ("marginr", MARGIN_R),
    ("marginv", MARGIN_V),
)


def _ass_sections(ass_content: str) -> dict[str, list[str]]:
    """Split an ASS script into lower-cased section names mapped to their lines.

    Pre-conditions:
        ``ass_content`` is the full text of an ASS script whose lines are
        separated by ``\\n``, ``\\r\\n`` or ``\\r``.
    Post-conditions:
        Returns one entry per ``[Section]`` header, matched case-insensitively
        and keyed by the lower-cased header text, holding that section's
        non-empty, non-``;``-comment lines in document order. Lines appearing
        before the first header are ignored.
    """

    normalised = ass_content.replace("\r\n", "\n").replace("\r", "\n")
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for raw_line in normalised.split("\n"):
        line = raw_line.strip()
        if not line or line.startswith(";"):
            continue
        header = _SECTION_HEADER_RE.match(line)
        if header is not None:
            current = header.group("name").lower()
            sections.setdefault(current, [])
            continue
        if current is not None:
            sections[current].append(line)
    return sections


def _ass_field(line: str) -> tuple[str, str] | None:
    """Split an ASS record into its lower-cased key and trimmed value.

    Pre-conditions:
        ``line`` is one already trimmed, non-comment ASS line.
    Post-conditions:
        Returns ``(key, value)`` split on the first ``:``, with ``key`` stripped
        and lower-cased, or ``None`` when the line carries no ``:`` separator.
    """

    key, separator, value = line.partition(":")
    if not separator:
        return None
    return key.strip().lower(), value.strip()


def _ass_format_columns(
    lines: Sequence[str],
    key: str,
    default: Sequence[str],
) -> tuple[str, ...]:
    """Resolve the column names declared by a section's ``Format:`` row.

    Pre-conditions:
        ``lines`` are the content lines of one section, ``key`` is a lower-cased
        record name and ``default`` lists the fallback column names.
    Post-conditions:
        Returns the comma-separated columns of the last usable ``Format:`` row
        as lower-cased, stripped names; returns ``default`` when the section
        declares no ``Format:`` row.
    """

    columns: tuple[str, ...] = ()
    for line in lines:
        parsed = _ass_field(line)
        if parsed is None or parsed[0] != key:
            continue
        found = tuple(part.strip().lower() for part in parsed[1].split(",") if part.strip())
        if found:
            columns = found
    return columns or tuple(default)


def _ass_row_values(raw: str, columns: Sequence[str]) -> dict[str, str]:
    """Map a comma separated ASS record body onto its declared column names.

    Pre-conditions:
        ``raw`` is the value part of a ``Style:`` or ``Dialogue:`` record and
        ``columns`` holds the lower-cased column names for that record.
    Post-conditions:
        Returns a mapping of column name to trimmed value. Only
        ``len(columns) - 1`` commas are consumed so a trailing column such as
        ``Text`` keeps its own commas; columns absent from ``raw`` are omitted.
    """

    parts = raw.split(",", len(columns) - 1)
    values: dict[str, str] = {}
    for position, column in enumerate(columns):
        if position < len(parts):
            values[column] = parts[position].strip()
    return values


def _ass_number(values: dict[str, str], field: str, context: str) -> float:
    """Read ``field`` from ``values`` as a number.

    Pre-conditions:
        ``values`` maps lower-cased column names to raw strings, ``field`` names
        the value to read and ``context`` labels the owning record.
    Post-conditions:
        Returns the field as a ``float``; raises :class:`ValueError` when the
        field is absent or not numeric.
    """

    raw = values.get(field.lower())
    if raw is None:
        raise ValueError(f"{context}: missing {field} field")
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"{context}: {field} must be numeric, got {raw!r}") from exc


def _require_minimum(value: float, *, field: str, minimum: float, context: str) -> None:
    """Assert that ``value`` reaches ``minimum``.

    Pre-conditions:
        ``field`` names the measured value and ``context`` labels its record.
    Post-conditions:
        Returns ``None`` when ``value >= minimum``; otherwise raises
        :class:`ValueError` naming the field, the bound and the offending value.
    """

    if value < minimum:
        raise ValueError(f"{context}: {field} must be >= {minimum:g}, got {value:g}")


def _validate_script_info(lines: Sequence[str]) -> None:
    """Check the ``[Script Info]`` playback resolution.

    Pre-conditions:
        ``lines`` are the content lines of the ``[Script Info]`` section.
    Post-conditions:
        Returns ``None`` when ``PlayResX`` equals ``PLAY_RES_X`` and ``PlayResY``
        equals ``PLAY_RES_Y``; raises :class:`ValueError` when a key is missing,
        non-numeric or mismatched.
    """

    values: dict[str, str] = {}
    for line in lines:
        parsed = _ass_field(line)
        if parsed is not None:
            values.setdefault(parsed[0], parsed[1])
    for field, expected in (("playresx", PLAY_RES_X), ("playresy", PLAY_RES_Y)):
        raw = values.get(field)
        if raw is None:
            raise ValueError(f"[Script Info] missing required key {field!r}")
        try:
            actual = float(raw)
        except ValueError as exc:
            raise ValueError(f"[Script Info] {field} must be numeric, got {raw!r}") from exc
        if actual != float(expected):
            raise ValueError(f"[Script Info] {field} must be {expected}, got {raw!r}")


def _validate_styles(lines: Sequence[str]) -> dict[str, dict[str, str]]:
    """Validate every ``Style:`` row and index the styles by lower-cased name.

    Pre-conditions:
        ``lines`` are the content lines of the ``[V4+ Styles]`` section.
    Post-conditions:
        Returns a mapping of lower-cased style name to its parsed columns after
        proving that at least one style exists and that each style declares a
        ``Name``, a ``Fontsize`` above ``0``, an ``Alignment`` equal to
        ``ASS_ALIGNMENT`` and ``MarginL``/``MarginR``/``MarginV`` reaching
        ``MARGIN_L``/``MARGIN_R``/``MARGIN_V``. Raises :class:`ValueError`
        otherwise.
    """

    columns = _ass_format_columns(lines, "format", _DEFAULT_STYLE_FORMAT)
    styles: dict[str, dict[str, str]] = {}
    for line in lines:
        parsed = _ass_field(line)
        if parsed is None or parsed[0] != "style":
            continue
        values = _ass_row_values(parsed[1], columns)
        name = values.get("name", "")
        if not name:
            raise ValueError("[V4+ Styles] Style row is missing a Name column")
        context = f"Style {name!r}"
        fontsize = _ass_number(values, "Fontsize", context)
        if fontsize <= 0:
            raise ValueError(f"{context}: Fontsize must be > 0, got {fontsize:g}")
        alignment = _ass_number(values, "Alignment", context)
        if alignment != float(ASS_ALIGNMENT):
            raise ValueError(f"{context}: Alignment must be {ASS_ALIGNMENT}, got {alignment:g}")
        for field, floor in _MARGIN_FLOORS:
            margin = _ass_number(values, field, context)
            _require_minimum(margin, field=field, minimum=float(floor), context=context)
        styles[name.lower()] = values
    if not styles:
        raise ValueError("[V4+ Styles] section requires at least one Style row")
    return styles


def _validate_override_block(block: str, context: str) -> None:
    """Reject override blocks that would let text escape the safe zone.

    Pre-conditions:
        ``block`` is one ``{...}`` override block taken from event text and
        ``context`` labels the owning record in messages.
    Post-conditions:
        Returns ``None`` when the block contains no ``\\pos``, no ``\\move`` and
        no ``\\an<d>`` tag whose ``d`` differs from ``ASS_ALIGNMENT``; otherwise
        raises :class:`ValueError`.
    """

    inner = block.strip("{}")
    for pattern, tag in ((_POS_TAG_RE, "\\pos"), (_MOVE_TAG_RE, "\\move")):
        if pattern.search(inner):
            raise ValueError(f"{context}: override tag {tag} is forbidden in the safe zone")
    for match in _ALIGN_TAG_RE.finditer(inner):
        alignment = int(match.group(1))
        if alignment != ASS_ALIGNMENT:
            raise ValueError(
                f"{context}: override tag \\an{alignment} is forbidden;"
                f" only \\an{ASS_ALIGNMENT} is allowed"
            )


def _validate_dialogue(values: dict[str, str], styles: dict[str, dict[str, str]]) -> None:
    """Validate one ``Dialogue:`` record against the declared styles.

    Pre-conditions:
        ``values`` holds the parsed columns of the dialogue under lower-cased
        keys and ``styles`` maps lower-cased style names to their parsed columns.
    Post-conditions:
        Returns ``None`` after proving that the referenced style exists, that the
        effective ``MarginL``/``MarginR``/``MarginV`` (the dialogue override when
        non-zero, otherwise the style value) reach ``MARGIN_L``/``MARGIN_R``/
        ``MARGIN_V``, that every override block is safe, and that the rendered
        text fits ``MAX_LINES_PER_EVENT`` lines of ``MAX_CHARS_PER_LINE``
        characters. Raises :class:`ValueError` otherwise.
    """

    style_name = values.get("style", "")
    style = styles.get(style_name.lower())
    if style is None:
        raise ValueError(f"[Events] Dialogue references undeclared Style {style_name!r}")
    context = f"Dialogue with Style {style_name!r}"
    for field, floor in _MARGIN_FLOORS:
        override = _ass_number(values, field, context) if field in values else 0.0
        if override == 0.0:
            effective = _ass_number(style, field, f"Style {style_name!r}")
        else:
            effective = override
        _require_minimum(effective, field=field, minimum=float(floor), context=context)
    text = values.get("text", "")
    for block in _OVERRIDE_BLOCK_RE.findall(text):
        _validate_override_block(block, context)
    display = _OVERRIDE_BLOCK_RE.sub("", text).replace("\\n", "\\N")
    rendered_lines = display.split("\\N")
    if len(rendered_lines) > MAX_LINES_PER_EVENT:
        raise ValueError(
            f"{context}: text uses {len(rendered_lines)} lines,"
            f" max {MAX_LINES_PER_EVENT} allowed"
        )
    for position, rendered in enumerate(rendered_lines, start=1):
        length = len(rendered.strip())
        if length > MAX_CHARS_PER_LINE:
            raise ValueError(
                f"{context}: line {position} is {length} characters,"
                f" max {MAX_CHARS_PER_LINE} allowed"
            )


def _validate_events(lines: Sequence[str], styles: dict[str, dict[str, str]]) -> None:
    """Validate every ``Dialogue:`` row of the ``[Events]`` section.

    Pre-conditions:
        ``lines`` are the content lines of the ``[Events]`` section and
        ``styles`` maps lower-cased style names to their parsed columns.
    Post-conditions:
        Returns ``None`` when each dialogue passes :func:`_validate_dialogue`;
        raises :class:`ValueError` on the first offending row.
    """

    columns = _ass_format_columns(lines, "format", _DEFAULT_EVENTS_FORMAT)
    for line in lines:
        parsed = _ass_field(line)
        if parsed is None or parsed[0] != "dialogue":
            continue
        _validate_dialogue(_ass_row_values(parsed[1], columns), styles)


def validate_ass_safe_zone(ass_content: str) -> None:
    """Validate an ASS script against the 1080x1920 vertical safe zone.

    Pre-conditions:
        ``ass_content`` is the full text of an ASS script rendered for a
        1080x1920 vertical video, using ``\\n`` or ``\\r\\n`` line breaks.
    Post-conditions:
        Returns ``None`` when every caption stays inside the brand safe zone,
        that is, when ``[Script Info]`` declares ``PlayResX == PLAY_RES_X`` and
        ``PlayResY == PLAY_RES_Y``; the ``[V4+ Styles]`` section declares at
        least one style whose ``Fontsize`` is above ``0``, whose ``Alignment``
        equals ``ASS_ALIGNMENT`` and whose ``MarginL``/``MarginR``/``MarginV``
        reach ``MARGIN_L``/``MARGIN_R``/``MARGIN_V``; and each ``[Events]``
        dialogue references a declared style, keeps its effective (override or
        style) margins above those floors, avoids ``\\pos``, ``\\move`` and
        ``\\an<d>`` with ``d`` unequal to ``ASS_ALIGNMENT`` inside its override
        blocks, and renders, once the override blocks are stripped and ``\\n``
        normalised to ``\\N``, at most ``MAX_LINES_PER_EVENT`` lines of at most
        ``MAX_CHARS_PER_LINE`` characters each. Raises :class:`ValueError` with
        an explanatory message when any check fails.
    """

    sections = _ass_sections(ass_content)
    _validate_script_info(sections.get(_SCRIPT_INFO_SECTION, []))
    styles = _validate_styles(sections.get(_STYLES_SECTION, []))
    _validate_events(sections.get(_EVENTS_SECTION, []), styles)


_STYLE_FORMAT_NAMES: Final[tuple[str, ...]] = (
    "Name",
    "Fontname",
    "Fontsize",
    "PrimaryColour",
    "SecondaryColour",
    "OutlineColour",
    "BackColour",
    "Bold",
    "Italic",
    "Underline",
    "StrikeOut",
    "ScaleX",
    "ScaleY",
    "Spacing",
    "Angle",
    "BorderStyle",
    "Outline",
    "Shadow",
    "Alignment",
    "MarginL",
    "MarginR",
    "MarginV",
    "Encoding",
)
_EVENTS_FORMAT_NAMES: Final[tuple[str, ...]] = (
    "Layer",
    "Start",
    "End",
    "Style",
    "Name",
    "MarginL",
    "MarginR",
    "MarginV",
    "Effect",
    "Text",
)
_STYLE_FORMAT_LINE: Final[str] = "Format: " + ", ".join(_STYLE_FORMAT_NAMES)
_EVENTS_FORMAT_LINE: Final[str] = "Format: " + ", ".join(_EVENTS_FORMAT_NAMES)
_SCRIPT_TYPE: Final[str] = "v4.00+"
_DEFAULT_STYLE_NAME: Final[str] = "Default"
_FONT_FAMILY_UNSAFE_RE: Final[re.Pattern[str]] = re.compile(r"[,\r\n]+")


def _sanitize_font_family(font_family: str) -> str:
    """Collapse a brand font name into one safe ASS ``Fontname`` value.

    Pre-conditions:
        ``font_family`` is a brand font name that is non-empty after stripping
        surrounding whitespace.
    Post-conditions:
        Returns the stripped name with every comma and newline replaced by a
        single space and repeated spaces collapsed, so the value cannot break
        the comma-separated ``Style:`` row or introduce a line break.
    """

    flattened = _FONT_FAMILY_UNSAFE_RE.sub(" ", font_family.strip())
    return " ".join(flattened.split())


def _render_dialogue_text(
    chunk: SubtitleChunk,
    active_index: int,
    primary_bgr: str,
    active_bgr: str,
) -> str:
    """Build the ``Text`` column of one karaoke-highlighted dialogue row.

    Pre-conditions:
        ``active_index`` is a valid position in ``chunk.words`` whose ``lines``
        partition those words into at most ``MAX_LINES_PER_EVENT`` display
        lines that each fit ``MAX_CHARS_PER_LINE`` characters, and both colours
        are ASS ``&H00BBGGRR`` strings.
    Post-conditions:
        Returns the display lines joined with ``\\N``; each line joins its
        words with single spaces and wraps the active word in colour overrides
        switching to ``active_bgr`` and back to ``primary_bgr``.
    """

    rendered_lines: list[str] = []
    for line in chunk.lines:
        rendered_words: list[str] = []
        for index in line:
            text = chunk.words[index].word
            if index == active_index:
                rendered_words.append(f"{{\\c{active_bgr}&}}{text}{{\\c{primary_bgr}&}}")
            else:
                rendered_words.append(text)
        rendered_lines.append(" ".join(rendered_words))
    return "\\N".join(rendered_lines)


def render_ass_subtitles(words: Sequence[WordTiming], style: BrandSubtitleStyle) -> str:
    """Render word timings as a karaoke-highlighted 1080x1920 ASS script.

    Pre-conditions:
        ``words`` is non-empty, ordered by ascending ``start``, and every entry
        has finite ``start``/``end`` with ``0.0 <= start < end``;
        ``style.font_family`` is non-empty after stripping, ``style.font_size``
        is greater than ``0`` and both ``style.primary_color`` and
        ``style.active_word_color`` are ``#RRGGBB`` strings.
    Post-conditions:
        Returns a complete ASS script ending in a newline whose
        ``[Script Info]`` declares the brand playback resolution, wrap style
        and scaled borders, whose ``[V4+ Styles]`` section declares one
        ``Default`` style using the brand font, size and colours at the
        safe-zone margins, and whose ``[Events]`` section holds one
        ``Dialogue:`` row per word of every chunk returned by
        :func:`chunk_words_for_subtitles`. Each row highlights its active word
        with ``{\\c...}`` colour overrides and uses centisecond timestamps
        clamped to be monotonic and at least one centisecond long. The script
        is checked by :func:`validate_ass_safe_zone` before it is returned.
        Raises :class:`ValueError` when a pre-condition fails, when chunking
        yields no subtitle chunks, or when the rendered script breaks the safe
        zone.
    """

    if not words:
        raise ValueError("words must contain at least one timed word")
    for word in words:
        if not math.isfinite(word.start) or not math.isfinite(word.end):
            raise ValueError(f"word {word.word!r} has a non-finite timing")
        if not 0.0 <= word.start < word.end:
            raise ValueError(
                f"word {word.word!r} must satisfy 0.0 <= start < end,"
                f" got start={word.start!r}, end={word.end!r}"
            )
    if not style.font_family.strip():
        raise ValueError("style.font_family must not be empty")
    if style.font_size <= 0:
        raise ValueError(f"style.font_size must be > 0, got {style.font_size}")
    primary_bgr = hex_to_ass_bgr(style.primary_color)
    active_bgr = hex_to_ass_bgr(style.active_word_color)
    font_name = _sanitize_font_family(style.font_family)

    script_info = [
        "[Script Info]",
        f"ScriptType: {_SCRIPT_TYPE}",
        f"PlayResX: {PLAY_RES_X}",
        f"PlayResY: {PLAY_RES_Y}",
        f"WrapStyle: {WRAP_STYLE}",
        "ScaledBorderAndShadow: yes",
    ]
    style_row = (
        f"Style: {_DEFAULT_STYLE_NAME},{font_name},{style.font_size},"
        f"{primary_bgr},{active_bgr},{OUTLINE_COLOUR},{BACK_COLOUR},-1,0,0,0,"
        f"100,100,0,0,1,{OUTLINE_WIDTH},{SHADOW_DEPTH},{ASS_ALIGNMENT},"
        f"{MARGIN_L},{MARGIN_R},{MARGIN_V},1"
    )
    styles = ["[V4+ Styles]", _STYLE_FORMAT_LINE, style_row]

    chunks = chunk_words_for_subtitles(words)
    if not chunks:
        raise ValueError("word chunking produced no subtitle events")

    events: list[str] = ["[Events]", _EVENTS_FORMAT_LINE]
    prev_end_cs = 0
    for chunk in chunks:
        for active_index, word in enumerate(chunk.words):
            start_cs = max(round(word.start * 100), prev_end_cs)
            end_cs = max(round(word.end * 100), start_cs + 1)
            prev_end_cs = end_cs
            dialogue_text = _render_dialogue_text(chunk, active_index, primary_bgr, active_bgr)
            events.append(
                f"Dialogue: 0,{format_ass_timestamp(start_cs / 100.0)},"
                f"{format_ass_timestamp(end_cs / 100.0)},{_DEFAULT_STYLE_NAME},,0,0,0,,"
                f"{dialogue_text}"
            )

    ass_content = "\n".join(
        ["\n".join(script_info), "\n".join(styles), "\n".join(events)]
    ) + "\n"
    validate_ass_safe_zone(ass_content)
    return ass_content


def write_word_timings_json(doc: WordTimingsDocument, output_path: Path) -> bytes:
    """Serialise a word-timing document as pretty-printed UTF-8 JSON bytes.

    Pre-conditions:
        ``doc`` is a valid document and ``output_path`` is a writable file
        location whose parent directories exist or can be created.
    Post-conditions:
        Creates any missing parent directories, writes ``doc`` as
        two-space-indented JSON followed by a single trailing newline encoded
        in UTF-8, and returns exactly the bytes written.
    """

    output_path.parent.mkdir(parents=True, exist_ok=True)
    payload = (doc.model_dump_json(indent=2) + "\n").encode("utf-8")
    output_path.write_bytes(payload)
    return payload


def write_ass_file(ass_content: str, output_path: Path) -> bytes:
    """Write a validated ASS script to disk as UTF-8 bytes.

    Pre-conditions:
        ``ass_content`` is a complete ASS script that passes
        :func:`validate_ass_safe_zone` and ``output_path`` is a writable file
        location whose parent directories exist or can be created.
    Post-conditions:
        Creates any missing parent directories, writes the script encoded in
        UTF-8 with exactly one trailing newline, and returns exactly the bytes
        written. Raises :class:`ValueError` when the script breaks the safe
        zone.
    """

    validate_ass_safe_zone(ass_content)
    normalised = ass_content if ass_content.endswith("\n") else ass_content + "\n"
    payload = normalised.encode("utf-8")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(payload)
    return payload
